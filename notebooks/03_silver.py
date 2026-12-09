# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver · `dengue.silver.casos_semanais`
# MAGIC
# MAGIC Transforma a Bronze de uma doença na Silver com **contrato**: schema explícito, COMMENT em cada coluna,
# MAGIC grão definido, tipos convertidos, escopo decidido com contagens e MERGE por chave com condição de versão.
# MAGIC
# MAGIC | Parte | O que faz |
# MAGIC |---|---|
# MAGIC | 0 | parâmetro `doenca` e nomes derivados |
# MAGIC | 1 | contrato: `CREATE TABLE IF NOT EXISTS` com schema, COMMENT e chave |
# MAGIC | 2 | grão e escopo: o que entra e o que fica de fora, com contagens |
# MAGIC | 3 | tipos: Bronze (texto/JSON) → tipos do contrato |
# MAGIC | 4 | versão: `versao_modelo` + hash das colunas de valor; dedupe da origem |
# MAGIC | 5 | qualidade: regras, violações contadas e decisão (falhar, remover, marcar) |
# MAGIC | 6 | MERGE |
# MAGIC | 7 | conferências: Silver + rejeitadas = Bronze, e 2ª execução com 0 linhas alteradas |
# MAGIC
# MAGIC **Grão:** uma linha por **doença x município (geocode) x semana epidemiológica**.
# MAGIC **Chave:** `(doenca, geocode, semana_epi)`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Parâmetro
# MAGIC
# MAGIC `doenca` é parâmetro **da task** no Job (cada task da Silver processa uma doença).
# MAGIC As duas doenças gravam na **mesma** tabela, então no Job elas rodam uma depois da outra.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.dropdown("doenca", "dengue", ["dengue", "chikungunya"])
DOENCA = dbutils.widgets.get("doenca")

CATALOGO = "dengue"
BRONZE = f"{CATALOGO}.bronze.{DOENCA}_raw"
SILVER = f"{CATALOGO}.silver.casos_semanais"
print(f"{BRONZE} → {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Contrato
# MAGIC
# MAGIC - Schema explícito: a Silver **não** herda o schema inferido da Bronze.
# MAGIC - `PRIMARY KEY` é informativa no Unity Catalog (não bloqueia duplicata); quem garante a unicidade é
# MAGIC   o MERGE + a regra de qualidade da Etapa 5.
# MAGIC - Change Data Feed ligado desde o início: dá para ver o antes/depois de cada atualização.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  doenca             STRING    NOT NULL COMMENT 'Doença: dengue ou chikungunya',
  geocode            INT       NOT NULL COMMENT 'Código IBGE do município (7 dígitos)',
  semana_epi         INT       NOT NULL COMMENT 'Semana epidemiológica no formato AAAASS (ex.: 202553)',
  ano_epi            INT                COMMENT 'Ano epidemiológico (AAAA de semana_epi)',
  semana             INT                COMMENT 'Número da semana no ano epidemiológico (1 a 53)',
  data_inicio_semana DATE               COMMENT 'Domingo que abre a semana epidemiológica',
  municipio          STRING             COMMENT 'Nome do município',
  uf                 STRING             COMMENT 'Sigla da UF, derivada dos 2 primeiros dígitos do geocode',
  populacao          BIGINT             COMMENT 'População estimada usada pela InfoDengue',
  casos              INT                COMMENT 'Casos notificados na semana',
  casos_provaveis    INT                COMMENT 'Casos prováveis (notificados menos descartados)',
  casos_estimados    DOUBLE             COMMENT 'Casos estimados por nowcasting (corrige atraso de notificação)',
  casos_estimados_min DOUBLE            COMMENT 'Limite inferior do intervalo de casos estimados',
  casos_estimados_max DOUBLE            COMMENT 'Limite superior do intervalo de casos estimados',
  incidencia_100k    DOUBLE             COMMENT 'Incidência estimada por 100 mil habitantes',
  rt                 DOUBLE             COMMENT 'Número reprodutivo efetivo estimado (Rt)',
  prob_rt_maior_1    DOUBLE             COMMENT 'Probabilidade de Rt > 1 (transmissão crescendo)',
  nivel_alerta       INT                COMMENT 'Nível de alerta InfoDengue: 1 verde, 2 amarelo, 3 laranja, 4 vermelho',
  nivel_incidencia   INT                COMMENT 'Nível de incidência InfoDengue (0 baixo, 1 médio, 2 alto)',
  receptivo          INT                COMMENT 'Clima receptivo à transmissão (0/1 e variações do modelo)',
  transmissao        INT                COMMENT 'Evidência de transmissão sustentada (0/1)',
  temp_min           DOUBLE             COMMENT 'Temperatura mínima média da semana (°C)',
  temp_med           DOUBLE             COMMENT 'Temperatura média da semana (°C)',
  temp_max           DOUBLE             COMMENT 'Temperatura máxima média da semana (°C)',
  umid_min           DOUBLE             COMMENT 'Umidade relativa mínima média da semana (%)',
  umid_med           DOUBLE             COMMENT 'Umidade relativa média da semana (%)',
  umid_max           DOUBLE             COMMENT 'Umidade relativa máxima média da semana (%)',
  semana_consolidada BOOLEAN            COMMENT 'Regra R5: false enquanto o nowcasting ainda ajusta a semana (intervalo min-max aberto)',
  versao_modelo      DATE               COMMENT 'Data em que a InfoDengue recalculou a linha (versão da fonte)',
  hash_valores       STRING             COMMENT 'sha2-256 das colunas de valor; muda quando a fonte revisa a linha',
  ingerido_em        TIMESTAMP          COMMENT 'Quando a linha entrou na Bronze (auditoria)',
  arquivo_origem     STRING             COMMENT 'Arquivo da landing de onde a linha veio (auditoria)',
  atualizado_em      TIMESTAMP          COMMENT 'Quando o MERGE inseriu ou atualizou a linha na Silver',
  CONSTRAINT casos_semanais_pk PRIMARY KEY (doenca, geocode, semana_epi)
)
COMMENT 'Arboviroses por município e semana epidemiológica (InfoDengue). Grão: doenca x geocode x semana_epi.'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Grão e escopo
# MAGIC
# MAGIC **Entra:** as 27 capitais, todas as semanas que a extração trouxe (anos do parâmetro `anos` da Bronze).
# MAGIC
# MAGIC **Fica de fora (colunas)**, decidido olhando o dado:
# MAGIC
# MAGIC | Coluna Bronze | Motivo |
# MAGIC |---|---|
# MAGIC | `casconf`, `casprov_est`, `casprov_est_min`, `casprov_est_max` | 100% nulas nas capitais |
# MAGIC | `Localidade_id` | sempre 0 (sub-localidade não usada nas capitais) |
# MAGIC | `id` | id interno da InfoDengue; a chave natural já é doenca x geocode x SE |
# MAGIC | `notif_accum_year` | acumulado do ano: derivável de `casos`, e muda a cada semana em todas as linhas |
# MAGIC
# MAGIC A célula abaixo mostra as contagens que sustentam essa decisão.

# COMMAND ----------

bronze = spark.table(BRONZE)

escopo = bronze.agg(
    F.count("*").alias("linhas_bronze"),
    F.countDistinct("geocode", "SE").alias("chaves_distintas"),
    F.countDistinct("geocode").alias("municipios"),
    F.count("casconf").alias("casconf_nao_nulos"),
    F.count("casprov_est").alias("casprov_est_nao_nulos"),
    F.count_if(F.col("Localidade_id") != 0).alias("localidade_diferente_de_0"),
)
display(escopo)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Tipos
# MAGIC
# MAGIC - A InfoDengue manda `pop`, temperaturas, umidades e `versao_modelo` **como texto** → `BIGINT`, `DOUBLE`, `DATE`.
# MAGIC - `data_iniSE` vem em milissegundos desde 1970 (UTC) → `DATE`.
# MAGIC - `SE` (AAAASS) é quebrada em `ano_epi` e `semana`.
# MAGIC - `uf` sai dos 2 primeiros dígitos do geocode (código IBGE da UF).
# MAGIC
# MAGIC `try_cast` não derruba o notebook: um valor que não converte vira nulo (no perfil de 09/12/2026: 0 casos).

# COMMAND ----------

UF = {
    11: "RO", 12: "AC", 13: "AM", 14: "RR", 15: "PA", 16: "AP", 17: "TO",
    21: "MA", 22: "PI", 23: "CE", 24: "RN", 25: "PB", 26: "PE", 27: "AL", 28: "SE", 29: "BA",
    31: "MG", 32: "ES", 33: "RJ", 35: "SP", 41: "PR", 42: "SC", 43: "RS",
    50: "MS", 51: "MT", 52: "GO", 53: "DF",
}  # fmt: skip
mapa_uf = F.create_map(*[F.lit(x) for par in UF.items() for x in par])


def dbl(c: str):
    return F.expr(f"try_cast({c} AS DOUBLE)")


tipada = bronze.select(
    F.lit(DOENCA).alias("doenca"),
    F.col("geocode").cast("int").alias("geocode"),
    F.col("SE").cast("int").alias("semana_epi"),
    (F.col("SE") / 100).cast("int").alias("ano_epi"),
    (F.col("SE") % 100).cast("int").alias("semana"),
    F.to_date(F.timestamp_millis("data_iniSE")).alias("data_inicio_semana"),
    F.col("municipio_nome").alias("municipio"),
    mapa_uf[(F.col("geocode") / 100000).cast("int")].alias("uf"),
    F.expr("try_cast(pop AS BIGINT)").alias("populacao"),
    F.col("casos").cast("int").alias("casos"),
    F.col("casprov").cast("int").alias("casos_provaveis"),
    F.col("casos_est").cast("double").alias("casos_estimados"),
    F.col("casos_est_min").cast("double").alias("casos_estimados_min"),
    F.col("casos_est_max").cast("double").alias("casos_estimados_max"),
    F.col("p_inc100k").cast("double").alias("incidencia_100k"),
    F.col("Rt").cast("double").alias("rt"),
    F.col("p_rt1").cast("double").alias("prob_rt_maior_1"),
    F.col("nivel").cast("int").alias("nivel_alerta"),
    F.col("nivel_inc").cast("int").alias("nivel_incidencia"),
    F.col("receptivo").cast("int").alias("receptivo"),
    F.col("transmissao").cast("int").alias("transmissao"),
    dbl("tempmin").alias("temp_min"),
    dbl("tempmed").alias("temp_med"),
    dbl("tempmax").alias("temp_max"),
    dbl("umidmin").alias("umid_min"),
    dbl("umidmed").alias("umid_med"),
    dbl("umidmax").alias("umid_max"),
    F.expr("try_to_date(versao_modelo)").alias("versao_modelo"),
    F.col("ingerido_em"),
    F.col("arquivo_origem"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Versão e dedupe
# MAGIC
# MAGIC A InfoDengue **não tem um campo "atualizado em" confiável para o valor**. Ela tem `versao_modelo`, a data em
# MAGIC que o modelo recalculou a linha, mas o modelo roda toda semana e muda essa data mesmo quando o número
# MAGIC não mudou. Usar só `versao_modelo` faria o MERGE reescrever linhas iguais a cada semana.
# MAGIC
# MAGIC **Critério de versão:**
# MAGIC 1. `hash_valores` = `sha2-256` das colunas de **valor** (casos, estimativas, Rt, alerta, clima...).
# MAGIC    Se o hash é igual, nada mudou e a linha **não** é tocada.
# MAGIC 2. Se o hash é diferente, só atualiza quando `versao_modelo` da origem é **igual ou mais nova** que a da Silver.
# MAGIC    Isso impede que um arquivo antigo reprocessado desfaça uma revisão mais recente.
# MAGIC
# MAGIC **Dedupe da origem:** com `allowOverwrites` a Bronze pode ter a mesma chave mais de uma vez (arquivo
# MAGIC regravado). Fica a linha de `versao_modelo` mais nova e, no empate, a ingerida por último. Sem isso o MERGE
# MAGIC falha com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`.

# COMMAND ----------

CHAVE = ["doenca", "geocode", "semana_epi"]
AUDITORIA = ["versao_modelo", "ingerido_em", "arquivo_origem"]
VALORES = [c for c in tipada.columns if c not in CHAVE + AUDITORIA]

com_hash = tipada.withColumn(
    "hash_valores",
    F.sha2(
        F.concat_ws(
            "|", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in VALORES]
        ),
        256,
    ),
)

janela = Window.partitionBy(*CHAVE).orderBy(
    F.col("versao_modelo").desc(), F.col("ingerido_em").desc()
)
origem = (
    com_hash.withColumn("ordem", F.row_number().over(janela))
    .filter("ordem = 1")
    .drop("ordem")
    .withColumn("atualizado_em", F.current_timestamp())
)

print(f"colunas de valor no hash ({len(VALORES)}): {VALORES}")
print(f"origem: {bronze.count()} linhas na Bronze → {origem.count()} após dedupe")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Qualidade do dado
# MAGIC
# MAGIC Regras escritas **olhando o dado** (perfil feito em 09/12/2026 sobre as 5.400 linhas). Cada regra conta
# MAGIC as violações e tem uma decisão:
# MAGIC
# MAGIC | # | Regra | Por quê | Decisão |
# MAGIC |---|---|---|---|
# MAGIC | R1 | chave `(doenca, geocode, semana_epi)` não nula e sem duplicata | sem chave única o MERGE corrompe a Silver | **falhar** o Job |
# MAGIC | R2 | semana válida: `semana` entre 1 e 53, `data_inicio_semana` é domingo e **não está no futuro** | erro aqui é bug de conversão (fuso, milissegundos), não dado ruim | **falhar** o Job |
# MAGIC | R3 | valores não negativos: `casos`, `casos_estimados`, `incidencia_100k` ≥ 0 e `populacao` > 0 | contagem negativa não existe; uma linha assim é erro da fonte | **remover**: vai para `casos_semanais_rejeitados` com o motivo |
# MAGIC | R4 | coerência do modelo: `casos_estimados_min ≤ casos_estimados ≤ casos_estimados_max`, `nivel_alerta` de 1 a 4, `prob_rt_maior_1` de 0 a 1 | estimativa fora do próprio intervalo não serve para decidir | **remover** (quarentena) |
# MAGIC | R5 | semana consolidada: `casos_estimados_min = casos_estimados_max` | nas ~10 semanas mais recentes o nowcasting ainda está ajustando: o número **vai mudar** | **marcar** em `semana_consolidada` (a linha entra; a Gold sabe que é provisória) |
# MAGIC
# MAGIC R5 não é erro: é uma característica do dado que quem decide precisa enxergar. No perfil, 267 linhas de
# MAGIC dengue e 198 de chikungunya tinham o intervalo aberto, todas a partir da SE 202638.

# COMMAND ----------

REJEITADAS = f"{CATALOGO}.silver.casos_semanais_rejeitados"

r1_nula = (
    F.col("doenca").isNull() | F.col("geocode").isNull() | F.col("semana_epi").isNull()
)
r2_invalida = (
    ~F.col("semana").between(1, 53)
    | (F.dayofweek("data_inicio_semana") != 1)  # 1 = domingo
    | (F.col("data_inicio_semana") > F.current_date())
)
r3_negativa = (
    (F.col("casos") < 0)
    | (F.col("casos_estimados") < 0)
    | (F.col("incidencia_100k") < 0)
    | (F.col("populacao") <= 0)
)
r4_incoerente = (
    (F.col("casos_estimados") < F.col("casos_estimados_min"))
    | (F.col("casos_estimados") > F.col("casos_estimados_max"))
    | ~F.col("nivel_alerta").between(1, 4)
    | ~F.col("prob_rt_maior_1").between(0, 1)
)
r5_aberta = F.col("casos_estimados_min") != F.col("casos_estimados_max")

violacoes = (
    origem.agg(
        F.count_if(r1_nula).alias("r1_chave_nula"),
        (F.count("*") - F.countDistinct(*CHAVE)).alias("r1_chave_duplicada"),
        F.count_if(r2_invalida).alias("r2_semana_invalida"),
        F.count_if(r3_negativa).alias("r3_valor_negativo"),
        F.count_if(r4_incoerente).alias("r4_modelo_incoerente"),
        F.count_if(r5_aberta).alias("r5_semana_em_consolidacao"),
        F.count("*").alias("linhas_avaliadas"),
    )
    .collect()[0]
    .asDict()
)

display(
    spark.createDataFrame(
        [
            ("R1", "chave nula", violacoes["r1_chave_nula"], "falhar"),
            ("R1", "chave duplicada", violacoes["r1_chave_duplicada"], "falhar"),
            (
                "R2",
                "semana inválida ou no futuro",
                violacoes["r2_semana_invalida"],
                "falhar",
            ),
            ("R3", "valor negativo", violacoes["r3_valor_negativo"], "remover"),
            (
                "R4",
                "estimativa incoerente",
                violacoes["r4_modelo_incoerente"],
                "remover",
            ),
            (
                "R5",
                "semana em consolidação",
                violacoes["r5_semana_em_consolidacao"],
                "marcar",
            ),
        ],
        "regra string, descricao string, violacoes long, decisao string",
    )
)

# Decisão "falhar": para tudo antes de tocar a Silver
if (
    violacoes["r1_chave_nula"]
    or violacoes["r1_chave_duplicada"]
    or violacoes["r2_semana_invalida"]
):
    raise ValueError(f"Regra de qualidade bloqueante violada ({DOENCA}): {violacoes}")

# Decisão "remover": quarentena com o motivo (substitui só as linhas desta doença)
motivo = F.when(r3_negativa, "R3 valor negativo").when(
    r4_incoerente, "R4 estimativa incoerente"
)
rejeitadas = (
    origem.withColumn("motivo", motivo)
    .filter(F.col("motivo").isNotNull())
    .withColumn("rejeitado_em", F.current_timestamp())
)
n_rejeitadas = rejeitadas.count()
existe = spark.catalog.tableExists(REJEITADAS)
if n_rejeitadas or (
    existe and spark.table(REJEITADAS).filter(F.col("doenca") == DOENCA).count()
):
    (
        rejeitadas.write.mode("overwrite")
        .option("replaceWhere", f"doenca = '{DOENCA}'")
        .saveAsTable(REJEITADAS)
    )
print(f"rejeitadas (quarentena): {n_rejeitadas}")

# Decisão "marcar": a linha entra com a flag
origem = origem.filter(motivo.isNull()).withColumn("semana_consolidada", ~r5_aberta)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · MERGE
# MAGIC
# MAGIC O `ON` fixa `t.doenca = '<doenca>'`: cada execução só enxerga as linhas da sua doença.

# COMMAND ----------

origem.createOrReplaceTempView("origem")

resultado = spark.sql(f"""
MERGE INTO {SILVER} AS t
USING origem AS s
ON  t.doenca = '{DOENCA}'
AND t.doenca = s.doenca AND t.geocode = s.geocode AND t.semana_epi = s.semana_epi
WHEN MATCHED AND t.hash_valores <> s.hash_valores AND s.versao_modelo >= t.versao_modelo
  THEN UPDATE SET *
WHEN NOT MATCHED
  THEN INSERT *
""")
metricas = resultado.collect()[0].asDict()
display(resultado)
print(metricas)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Conferências
# MAGIC
# MAGIC 1. **Silver + rejeitadas = Bronze:** linhas da doença na Silver mais as da quarentena = chaves distintas na Bronze.
# MAGIC 2. **Idempotência:** rodando o notebook de novo sem dado novo, o MERGE altera **0** linhas
# MAGIC    (`num_affected_rows = 0`). O histórico abaixo mostra as métricas de cada MERGE.

# COMMAND ----------

silver_doenca = spark.table(SILVER).filter(F.col("doenca") == DOENCA)
conf = {
    "doenca": DOENCA,
    "chaves_bronze": bronze.select("geocode", "SE").distinct().count(),
    "linhas_silver": silver_doenca.count(),
    "rejeitadas": n_rejeitadas,
    "chaves_silver": silver_doenca.select(*CHAVE).distinct().count(),
}
print(conf)
assert conf["linhas_silver"] + conf["rejeitadas"] == conf["chaves_bronze"], (
    "Silver + rejeitadas não confere com a Bronze"
)
assert conf["linhas_silver"] == conf["chaves_silver"], "chave duplicada na Silver"

display(
    spark.sql(f"DESCRIBE HISTORY {SILVER}")
    .filter("operation = 'MERGE'")
    .select(
        "version",
        "timestamp",
        F.col("operationMetrics.numTargetRowsInserted").alias("inseridas"),
        F.col("operationMetrics.numTargetRowsUpdated").alias("atualizadas"),
        F.col("operationMetrics.numTargetRowsDeleted").alias("apagadas"),
    )
    .orderBy(F.col("version").desc())
)
