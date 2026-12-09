# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · ingestão da InfoDengue (parametrizada por doença)
# MAGIC
# MAGIC Um notebook só para as duas doenças. A **fatia** é o widget `doenca`: dele saem a pasta da landing,
# MAGIC o checkpoint e a tabela Bronze. Ninguém escolhe caminho na mão.
# MAGIC
# MAGIC | Parte | O que faz |
# MAGIC |---|---|
# MAGIC | 0 | parâmetros (widgets) e caminhos derivados |
# MAGIC | 1 | recorte: as 27 capitais |
# MAGIC | 2 | `chamar()`: GET com retry **só** em 429 e 5xx |
# MAGIC | 3 | semanas epidemiológicas esperadas por ano |
# MAGIC | 4 | `extrair()`: baixa, **confere**, e só então grava |
# MAGIC | 5 | loop de extração (doença x ano x capital) |
# MAGIC | 6 | conferência da landing: recebido = esperado |
# MAGIC | 7 | Auto Loader: landing → `dengue.bronze.<doenca>_raw` |
# MAGIC | 8 | conferência: Bronze = landing |
# MAGIC
# MAGIC **API:** `https://info.dengue.mat.br/api/alertcity` (sem chave). Uma chamada devolve, para um município,
# MAGIC uma doença e um intervalo de semanas epidemiológicas (SE), **uma linha por semana**.
# MAGIC A API não informa um total; o esperado é calculado pelo calendário epidemiológico (Parte 3).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Parâmetros
# MAGIC
# MAGIC - `doenca`: a fatia (dengue ou chikungunya). No Job vem como parâmetro **da task**.
# MAGIC   Zika ficou fora do escopo: em 09/12/2026 a API devolveu lista vazia para as 27 capitais
# MAGIC   em 2025 e 2026, e a conferência da Parte 4 barrou os 54 arquivos.
# MAGIC - `anos`: anos epidemiológicos separados por vírgula. No Job é parâmetro **do Job**.
# MAGIC - `extrair`: `sim` baixa da API de novo; `nao` só processa o que já está na landing.
# MAGIC
# MAGIC Todo valor de widget chega como texto.

# COMMAND ----------

import datetime as dt
import json
import os
import time

import requests

dbutils.widgets.dropdown("doenca", "dengue", ["dengue", "chikungunya"])
dbutils.widgets.text("anos", "2025,2026")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

DOENCA = dbutils.widgets.get("doenca")
ANOS = [int(a) for a in dbutils.widgets.get("anos").split(",") if a.strip()]
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

CATALOGO = "dengue"
API = "https://info.dengue.mat.br/api/alertcity"

# Caminhos derivados da fatia
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/infodengue/doenca={DOENCA}"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/infodengue/{DOENCA}"
TABELA = f"{CATALOGO}.bronze.{DOENCA}_raw"

print(f"doenca={DOENCA} anos={ANOS} extrair={EXTRAIR}")
print(f"landing    : {LANDING}")
print(f"checkpoint : {CHECKPOINT}")
print(f"tabela     : {TABELA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Recorte: as 27 capitais
# MAGIC
# MAGIC Geocódigo IBGE de 7 dígitos. A resposta da API **não traz o geocode** em campo próprio,
# MAGIC por isso ele vai no caminho do arquivo (`geocode=.../`) e o Auto Loader o transforma em coluna.

# COMMAND ----------

# fmt: off
CAPITAIS = {
    1100205: "Porto Velho",    1200401: "Rio Branco",     1302603: "Manaus",
    1400100: "Boa Vista",      1501402: "Belém",          1600303: "Macapá",
    1721000: "Palmas",         2111300: "São Luís",       2211001: "Teresina",
    2304400: "Fortaleza",      2408102: "Natal",          2507507: "João Pessoa",
    2611606: "Recife",         2704302: "Maceió",         2800308: "Aracaju",
    2927408: "Salvador",       3106200: "Belo Horizonte", 3205309: "Vitória",
    3304557: "Rio de Janeiro", 3550308: "São Paulo",      4106902: "Curitiba",
    4205407: "Florianópolis",  4314902: "Porto Alegre",   5002704: "Campo Grande",
    5103403: "Cuiabá",         5208707: "Goiânia",        5300108: "Brasília",
}
# fmt: on
assert len(CAPITAIS) == 27

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · `chamar()`: retry só no que é transitório
# MAGIC
# MAGIC - **429** (muitas requisições) e **5xx** (erro do servidor): espera 1, 2, 4, 8 s e tenta de novo.
# MAGIC - **4xx** (pedido errado): falha na hora; tentar de novo não conserta.
# MAGIC - A InfoDengue responde **200 com `{"error_message": ...}`** para doença inválida: também é falha.

# COMMAND ----------


def chamar(params: dict, tentativas: int = 5) -> requests.Response:
    for i in range(tentativas):
        r = requests.get(API, params=params, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            espera = 2**i
            print(f"  HTTP {r.status_code}, nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        r.raise_for_status()  # 4xx: falha imediata
        return r
    raise RuntimeError(f"API indisponível após {tentativas} tentativas: {params}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Quantas semanas esperar?
# MAGIC
# MAGIC Semana epidemiológica (SE) vai de domingo a sábado. A SE 1 é a semana que contém o dia 4 de janeiro
# MAGIC (ou seja, tem ao menos 4 dias no ano novo). Por isso alguns anos têm **53** semanas (2025 tem).
# MAGIC
# MAGIC - **Ano fechado:** esperado = todas as semanas do ano (52 ou 53).
# MAGIC - **Ano corrente:** a InfoDengue publica com atraso de 1 a 3 semanas. O esperado é a sequência
# MAGIC   **contínua** de 1 até a última semana recebida, e essa última semana não pode estar mais de
# MAGIC   `ATRASO_MAX` semanas atrás da semana de hoje.

# COMMAND ----------

ATRASO_MAX = 4


def inicio_ano_epi(ano: int) -> dt.date:
    """Domingo que abre a SE 1 do ano."""
    d4 = dt.date(ano, 1, 4)
    return d4 - dt.timedelta(days=(d4.weekday() + 1) % 7)  # weekday(): seg=0 ... dom=6


def semanas_no_ano(ano: int) -> int:
    return (inicio_ano_epi(ano + 1) - inicio_ano_epi(ano)).days // 7


def semana_epi(dia: dt.date) -> tuple[int, int]:
    ano = dia.year + 1
    while inicio_ano_epi(ano) > dia:
        ano -= 1
    return ano, (dia - inicio_ano_epi(ano)).days // 7 + 1


HOJE = dt.date.today()
ANO_ATUAL, SE_ATUAL = semana_epi(HOJE)
print(f"hoje {HOJE} = SE {SE_ATUAL}/{ANO_ATUAL}")
for a in ANOS:
    print(
        f"{a}: {semanas_no_ano(a)} semanas"
        + (" (ano corrente)" if a == ANO_ATUAL else "")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · `extrair()`: baixa, confere e só então grava
# MAGIC
# MAGIC Conferências **antes** de gravar (se qualquer uma falhar, o arquivo não é escrito):
# MAGIC 1. a resposta é uma lista JSON (não `error_message`);
# MAGIC 2. não há semana repetida;
# MAGIC 3. todas as semanas pertencem ao ano pedido;
# MAGIC 4. recebido = esperado (ano fechado) ou sequência contínua e atual (ano corrente).
# MAGIC
# MAGIC O arquivo é gravado **byte a byte** (`r.content`), sem reserializar. O caminho é determinístico
# MAGIC (`doenca=/ano=/geocode=/alertcity.json`): rodar de novo sobrescreve, nunca duplica.

# COMMAND ----------


def extrair(ano: int, geocode: int) -> dict:
    ultima = semanas_no_ano(ano) if ano < ANO_ATUAL else SE_ATUAL
    params = {
        "geocode": geocode,
        "disease": DOENCA,
        "format": "json",
        "ew_start": 1,
        "ew_end": ultima,
        "ey_start": ano,
        "ey_end": ano,
    }
    r = chamar(params)
    dados = r.json()
    if not isinstance(dados, list):
        raise TypeError(f"resposta não é lista: {str(dados)[:200]}")

    semanas = [linha["SE"] for linha in dados]
    if len(semanas) != len(set(semanas)):
        raise ValueError("semana repetida na resposta")
    if any(se // 100 != ano for se in semanas):
        raise ValueError("semana fora do ano pedido")

    if ano < ANO_ATUAL:
        esperado = semanas_no_ano(ano)
    else:
        maior = max(semanas) % 100 if semanas else 0
        if SE_ATUAL - maior > ATRASO_MAX:
            raise ValueError(f"dado defasado: última SE {maior}, hoje SE {SE_ATUAL}")
        esperado = maior
    numeros = sorted(se % 100 for se in semanas)
    if numeros != list(range(1, esperado + 1)):
        raise ValueError(f"esperado SE 1..{esperado}, recebido {len(semanas)} semanas")

    destino = f"{LANDING}/ano={ano}/geocode={geocode}/alertcity.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(r.content)
    return {"esperado": esperado, "recebido": len(semanas), "bytes": len(r.content)}


# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Loop de extração
# MAGIC
# MAGIC 27 capitais x anos, com pausa de 0,5 s entre chamadas para ser gentil com a API.
# MAGIC Uma capital que falha **não para as outras**, mas a célula termina vermelha no fim.

# COMMAND ----------

conferencia = []
if EXTRAIR:
    inicio = time.time()
    for ano in ANOS:
        for geocode, nome in CAPITAIS.items():
            try:
                res = extrair(ano, geocode)
                conferencia.append(
                    {
                        "ano": ano,
                        "geocode": geocode,
                        "municipio": nome,
                        **res,
                        "status": "ok",
                    }
                )
            except Exception as e:  # noqa: BLE001 - registra e segue para a próxima capital
                conferencia.append(
                    {
                        "ano": ano,
                        "geocode": geocode,
                        "municipio": nome,
                        "esperado": None,
                        "recebido": None,
                        "bytes": None,
                        "status": f"FALHA: {e}",
                    }
                )
            time.sleep(0.5)
    print(f"{len(conferencia)} chamadas em {time.time() - inicio:.0f}s")

    df_conf = spark.createDataFrame(conferencia)
    display(df_conf.orderBy("status", "ano", "geocode"))
    falhas = [c for c in conferencia if c["status"] != "ok"]
    if falhas:
        raise RuntimeError(
            f"{len(falhas)} extrações falharam (arquivos NÃO gravados); primeiras: {falhas[:3]}"
        )
else:
    print("extrair=nao: usando os arquivos que já estão na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferência da landing
# MAGIC
# MAGIC Lê de volta **o que está gravado** e confere, por ano: um arquivo por capital (27) e o total de
# MAGIC semanas igual ao esperado.

# COMMAND ----------

resumo = []
for ano in ANOS:
    pasta = f"{LANDING}/ano={ano}"
    arquivos = linhas = 0
    if os.path.isdir(pasta):
        for sub in sorted(os.listdir(pasta)):
            caminho = f"{pasta}/{sub}/alertcity.json"
            if os.path.isfile(caminho):
                arquivos += 1
                with open(caminho, "rb") as f:
                    linhas += len(json.load(f))
    # ano fechado: esperado exato; ano corrente: depende da última SE publicada
    esperado = len(CAPITAIS) * semanas_no_ano(ano) if ano < ANO_ATUAL else None
    resumo.append(
        {
            "doenca": DOENCA,
            "ano": ano,
            "arquivos": arquivos,
            "linhas_recebidas": linhas,
            "linhas_esperadas": esperado,
        }
    )

display(
    spark.createDataFrame(
        resumo,
        "doenca string, ano int, arquivos int, linhas_recebidas int, linhas_esperadas int",
    )
)
for r in resumo:
    assert r["arquivos"] == len(CAPITAIS), (
        f"{r['ano']}: landing incompleta, {r['arquivos']} de {len(CAPITAIS)} arquivos"
    )
    assert r["linhas_esperadas"] in (None, r["linhas_recebidas"]), (
        f"{r['ano']}: linhas recebidas != esperadas"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Auto Loader: landing → Bronze
# MAGIC
# MAGIC | Opção | Por quê |
# MAGIC |---|---|
# MAGIC | `cloudFiles.format = json` + `multiLine = true` | cada arquivo é **um** array JSON; o Spark abre o array e gera **uma linha por semana** |
# MAGIC | `cloudFiles.inferColumnTypes = true` | números viram número (sem isso tudo chega como texto) |
# MAGIC | `cloudFiles.schemaLocation` | o schema inferido fica guardado no checkpoint da doença |
# MAGIC | `cloudFiles.partitionColumns = ano,geocode` | as pastas `ano=` e `geocode=` viram colunas (o JSON não traz o geocode) |
# MAGIC | `cloudFiles.rescuedDataColumn = dados_resgatados` | campo novo ou com tipo diferente não se perde |
# MAGIC | `cloudFiles.allowOverwrites = true` | a InfoDengue **reestima as semanas recentes** toda semana; quando a extração regrava o mesmo arquivo, a Bronze precisa receber a nova versão |
# MAGIC | `checkpointLocation` | um por doença, nunca compartilhado |
# MAGIC | `trigger(availableNow=True)` | processa o que há de novo e para (modo batch incremental) |
# MAGIC
# MAGIC **Colunas de auditoria** (sem underscore no início): `doenca`, `ingerido_em` e `arquivo_origem`.
# MAGIC
# MAGIC **Grão da Bronze:** uma linha por (arquivo lido, semana). Se um arquivo for regravado, a Bronze guarda
# MAGIC as duas versões: ela é o histórico bruto. Quem escolhe a versão vigente é a Silver (MERGE).

# COMMAND ----------

from pyspark.sql import functions as F

stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/_schema")
    .option("cloudFiles.partitionColumns", "ano,geocode")
    .option("cloudFiles.rescuedDataColumn", "dados_resgatados")
    .option("cloudFiles.allowOverwrites", "true")
    .load(LANDING)
    .withColumn("doenca", F.lit(DOENCA))
    .withColumn("ingerido_em", F.current_timestamp())
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
)

query = (
    stream.writeStream.option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TABELA)
)
query.awaitTermination()

# no serverless, um progresso sem lote novo pode vir com numInputRows nulo
novas = sum(p["numInputRows"] or 0 for p in query.recentProgress)
print(f"{TABELA}: {novas} linhas novas nesta execução")

# COMMENT só quando muda: cada COMMENT gera uma versão Delta, e a 2ª execução não deve gerar nenhuma
COMENTARIO = (
    f"Bronze InfoDengue ({DOENCA}): uma linha por arquivo lido x semana epidemiológica, "
    "como veio da API alertcity. Fonte: InfoDengue (Fiocruz/FGV)."
)
if spark.catalog.getTable(TABELA).description != COMENTARIO:
    spark.sql(f"COMMENT ON TABLE {TABELA} IS '{COMENTARIO}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Conferência: Bronze = landing
# MAGIC
# MAGIC Para cada ano, o número de pares (capital, semana) **distintos** na Bronze tem que ser igual às linhas
# MAGIC contadas nos arquivos da landing (Parte 6). Contamos distintos porque um arquivo regravado entra de novo.

# COMMAND ----------

bronze = (
    spark.table(TABELA)
    .groupBy("ano")
    .agg(
        F.count("*").alias("linhas_bronze"),
        F.countDistinct("geocode", "SE").alias("capital_semana_distintos"),
        F.countDistinct("arquivo_origem").alias("arquivos"),
        F.count("dados_resgatados").alias("com_dados_resgatados"),
    )
)
landing = spark.createDataFrame(
    resumo,
    "doenca string, ano int, arquivos int, linhas_recebidas int, linhas_esperadas int",
).select("ano", F.col("linhas_recebidas").alias("linhas_landing"))

conf_bronze = landing.join(bronze, "ano", "left").orderBy("ano")
display(conf_bronze)

for r in conf_bronze.collect():
    assert r["capital_semana_distintos"] == r["linhas_landing"], (
        f"{r['ano']}: Bronze tem {r['capital_semana_distintos']} pares, landing tem {r['linhas_landing']}"
    )
print("Bronze confere com a landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset (não roda no Job)
# MAGIC
# MAGIC Para recarregar a Bronze do zero, apague **a tabela e o checkpoint juntos**. Só um dos dois deixa o
# MAGIC Auto Loader inconsistente (tabela vazia com checkpoint dizendo que já leu tudo, ou o contrário).
# MAGIC
# MAGIC ```python
# MAGIC spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# MAGIC dbutils.fs.rm(CHECKPOINT, recurse=True)
# MAGIC ```
