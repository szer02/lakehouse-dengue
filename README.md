# Lakehouse Dengue 🦟

[![CI](https://github.com/szer02/lakehouse-dengue/actions/workflows/ci.yml/badge.svg)](https://github.com/szer02/lakehouse-dengue/actions/workflows/ci.yml)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![uv](https://img.shields.io/badge/uv-DE5FE9?logo=uv&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-0A9EDC?logo=pytest&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-D7FF64?logo=ruff&logoColor=black)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)
![GitHub Pages](https://img.shields.io/badge/GitHub%20Pages-222222?logo=githubpages&logoColor=white)

Lakehouse no **Databricks Free Edition** sobre dengue e chikungunya nas 27 capitais do Brasil: da API
[InfoDengue](https://info.dengue.mat.br/) até uma página de gráficos, passando por landing, Bronze, Silver e
Gold, com conferência em cada camada.

**Página de gráficos:** [szer02.github.io/lakehouse-dengue](https://szer02.github.io/lakehouse-dengue/)
(GitHub Pages, pasta `docs/` da `main`)

## 🧭 Visão geral do projeto

**Contexto.** Dengue e chikungunya são transmitidas pelo mesmo mosquito e voltam todo ano. A InfoDengue
(Fiocruz e FGV) publica, toda semana e para cada município, os casos notificados, uma estimativa corrigida do
atraso de notificação (nowcasting), o Rt e um nível de alerta. O dado existe, mas chega como uma resposta de
API por município, sem histórico de revisões e com as semanas recentes ainda mudando.

**Problema.** Quem decide precisa de uma resposta curta: *onde está acelerando e onde é preciso agir agora?*
Para isso não basta ler a API. É preciso juntar 27 capitais e duas doenças, guardar cada revisão, tipar e
validar os campos, não contar duas vezes a mesma semana e deixar claro quais números ainda são provisórios.

**Solução.** Um pipeline em camadas, orquestrado por um Job do Databricks declarado em Asset Bundle:

1. a **extração** baixa a resposta da API e só grava o arquivo se ele passar na conferência do calendário
   epidemiológico;
2. a **Bronze** lê os arquivos com Auto Loader, sem alterar nada;
3. a **Silver** aplica contrato de schema, regras de qualidade e MERGE idempotente;
4. a **Gold** responde à pergunta em SQL: tendência, fila de prioridade e resumo anual;
5. uma **página** mostra a resposta para quem não é da área.

```mermaid
flowchart LR
    A["API InfoDengue<br/>alertcity"] -->|"extração conferida"| L[("landing<br/>JSON")]
    L -->|"Auto Loader"| B[("bronze<br/>bruto")]
    B -->|"tipos + qualidade + MERGE"| S[("silver<br/>contrato")]
    S -->|"SQL"| G[("gold<br/>respostas")]
    G -->|"exportar_gold.py"| P["Página<br/>GitHub Pages"]
```

## Objetivo

Primeiro projeto da trilha de **Engenheiro de Dados Pleno** da Pós em Engenharia de Dados e IA (o segundo
vem antes da passagem a sênior).

O projeto mostra, ponta a ponta, o trabalho de um engenheiro de dados num lakehouse:

- extrair de uma API pública **conferindo** o que chegou, sem confiar na resposta;
- ingerir de forma incremental e auditável, guardando todas as versões do dado;
- definir um contrato na Silver: grão, chave, tipos, comentários e regras de qualidade com decisão explícita;
- atualizar com MERGE **idempotente**: rodar de novo não duplica nem desfaz revisão;
- responder uma pergunta de negócio em SQL, conferindo os totais contra a Silver;
- orquestrar tudo num Job versionado e cobrir as funções puras com testes automatizados.

## ❓ A pergunta

> **Cenário:** sou analista da Secretaria de Vigilância em Saúde e acompanho as 27 capitais.
> **Pergunta:** onde a dengue (e a chikungunya) está **acelerando** e onde é preciso **agir agora**?

A resposta sai da Gold `prioridade_semanal`: a fila das capitais na última semana publicada, ordenada pelo nível
de alerta oficial, por estar acelerando e pela incidência. Exemplo da SE 47/2026 (semana de 22/11/2026):

| Doença | Posição | Capital | Ação | Variação 4 semanas | Rt |
|---|---|---|---|---|---|
| dengue | 1 | Goiânia (GO) | laranja: agir agora | +86% | 1,28 |
| dengue | 2 | Belo Horizonte (MG) | laranja: agir agora | +90% | 1,47 |
| dengue | 3 | São Paulo (SP) | laranja: agir agora | +33% | 1,13 |
| chikungunya | 1 | Rio de Janeiro (RJ) | laranja: agir agora | +120% | 1,70 |

Essas semanas ainda estão em consolidação (`semana_consolidada = false`): o nowcasting da InfoDengue pode revisá-las.

## 🛠️ Tecnologias utilizadas

| Tecnologia | Uso |
|---|---|
| **Databricks Free Edition** (serverless) | execução dos notebooks, do Job e do SQL warehouse |
| **Unity Catalog** | catálogo `dengue`, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` |
| **Delta Lake** | tabelas com histórico (`DESCRIBE HISTORY`), MERGE e Change Data Feed |
| **Auto Loader** (`cloudFiles`) | landing → Bronze incremental, com checkpoint por doença |
| **PySpark** e **Spark SQL** | tipos, dedupe com janela, hash sha2, regras de qualidade, MERGE; Gold toda em SQL |
| **Declarative Automation Bundles** (`databricks.yml`) | Job com parâmetros, `depends_on` e `max_concurrent_runs` |
| **Databricks CLI** | `auth`, `bundle validate/deploy/run` |
| **Python 3.12** + `requests` | extração da API com retry e conferência |
| [**uv**](https://docs.astral.sh/uv/) | ambiente virtual, dependências e execução local |
| **pytest** | testes das funções puras de `src/` |
| **Ruff** | lint e formatação |
| **GitHub Actions** | CI: Ruff + pytest a cada push e pull request |
| **Chart.js** + **GitHub Pages** | página de gráficos estática a partir de `docs/` |
| **API InfoDengue** (Fiocruz/FGV) | fonte: casos, nowcasting, Rt, alertas e clima por município |

## 🔌 A API

| | |
|---|---|
| Endpoint | `GET https://info.dengue.mat.br/api/alertcity` |
| Chave | não precisa (nada de segredo no repositório) |
| Parâmetros | `geocode` (IBGE, 7 dígitos), `disease`, `format=json`, `ew_start`/`ew_end` (semana), `ey_start`/`ey_end` (ano) |
| Resposta | lista JSON, **uma linha por semana epidemiológica** de um município e uma doença |
| Campos usados | casos notificados e estimados (nowcasting), incidência, Rt, nível de alerta, clima, população, `versao_modelo` |

**Recorte:** 27 capitais × {dengue, chikungunya} × anos epidemiológicos 2025 e 2026 = 108 chamadas, 5.400 linhas.
**Zika ficou de fora:** em 09/12/2026 a API devolveu lista vazia para todas as capitais, e a conferência da
extração barrou os 54 arquivos.

## 🏗️ Arquitetura em camadas (medallion)

```mermaid
flowchart LR
    API["API InfoDengue<br/>alertcity"] -->|extração conferida| L[("landing<br/>volume")]
    L -->|Auto Loader| B1["bronze.dengue_raw"]
    L -->|Auto Loader| B2["bronze.chikungunya_raw"]
    B1 -->|"tipos + DQ + MERGE"| S["silver.casos_semanais"]
    B2 -->|"tipos + DQ + MERGE"| S
    S --> G1["gold.tendencia_semanal"]
    S --> G2["gold.prioridade_semanal"]
    S --> G3["gold.resumo_anual"]
    G1 --> G2
    G2 --> G4["gold.painel_semanal"]
```

| Camada | Onde | O que tem | Regra central |
|---|---|---|---|
| Landing | `/Volumes/dengue/bronze/landing/infodengue/doenca=<d>/ano=<a>/geocode=<g>/alertcity.json` | a resposta da API, byte a byte | só grava o que passou na conferência |
| Bronze | `dengue.bronze.<doenca>_raw` | o JSON como chegou, mais `doenca`, `ingerido_em`, `arquivo_origem` | nada é corrigido nem descartado |
| Silver | `dengue.silver.casos_semanais` | 33 colunas tipadas e comentadas | uma linha por chave, versão mais nova vence |
| Gold | `dengue.gold.*` | quatro tabelas, uma por pergunta | cada uma confere seus totais contra a Silver |

Catálogo próprio `dengue` com schemas `bronze`, `silver`, `gold` e volumes `bronze.landing` e `bronze.checkpoints`
(criados por `notebooks/00_setup_catalogo.sql`, que também é a primeira task do Job).

### O que é uma linha de cada tabela

| Tabela | Uma linha é | Chave | Linhas (09/12/2026) |
|---|---|---|---|
| `bronze.<doenca>_raw` | uma semana de um arquivo lido | sem chave: guarda todas as revisões | ≥ 2.700 por doença |
| `silver.casos_semanais` | doença × capital × semana epidemiológica | `doenca`, `geocode`, `semana_epi` | 5.400 (2.700 por doença) |
| `silver.casos_semanais_rejeitados` | uma linha barrada pelas regras R3/R4, com o motivo | a mesma da Silver | 0 (só é criada quando há rejeição) |
| `gold.tendencia_semanal` | doença × capital × semana, com as somas de 4 semanas | a mesma da Silver | 5.400 |
| `gold.prioridade_semanal` | a posição de uma capital na fila de uma semana | a mesma da Silver | 5.400 |
| `gold.resumo_anual` | doença × capital × ano epidemiológico | `doenca`, `geocode`, `ano_epi` | 108 |
| `gold.painel_semanal` | doença × semana × região (5 regiões + Brasil) | `doenca`, `semana_epi`, `regiao` | 1.200 |

### Notebooks

| Notebook | Camada | Parâmetros |
|---|---|---|
| `00_setup_catalogo.sql` | catálogo, schemas, volumes | — |
| `bronze_ingestao.py` | extração + Bronze (Auto Loader) | `doenca` (task), `anos` e `extrair` (Job) |
| `03_silver.py` | Silver: contrato, tipos, escopo, qualidade, MERGE | `doenca` (task) |
| `04_gold.sql` | Gold em SQL + conferência | — |

## ⚙️ O Job

O Job `pipeline_arboviroses` está declarado em `databricks.yml`. As duas Bronzes rodam em paralelo; as duas
Silvers, uma depois da outra, porque gravam na mesma tabela.

```mermaid
flowchart LR
    setup["setup<br/>00_setup_catalogo.sql"] --> bd["bronze_dengue<br/>bronze_ingestao.py"]
    setup --> bc["bronze_chikungunya<br/>bronze_ingestao.py"]
    bd --> sd["silver_dengue<br/>03_silver.py"]
    sd --> sc["silver_chikungunya<br/>03_silver.py"]
    bc --> sc
    sc --> gold["gold<br/>04_gold.sql"]
```

- Parâmetros **do Job**: `anos` (padrão `2025,2026`) e `extrair` (padrão `nao`).
- Parâmetro **da task**: `doenca`. Não é parâmetro do Job: o do Job sobrepõe o da task, e as duas Bronzes
  carregariam a mesma doença.
- `max_concurrent_runs: 1`, serverless, sem cluster declarado.

## 📁 Estrutura do projeto

```
lakehouse-dengue/
├── .github/workflows/
│   └── ci.yml                  # CI: Ruff (lint e formatação) + pytest a cada push e PR
├── notebooks/
│   ├── 00_setup_catalogo.sql   # catálogo, schemas e volumes (IF NOT EXISTS)
│   ├── bronze_ingestao.py      # extração conferida + Auto Loader para a Bronze
│   ├── 03_silver.py            # contrato, tipos, escopo, qualidade e MERGE
│   └── 04_gold.sql             # tendência, prioridade, resumo anual + conferência
├── src/
│   ├── __init__.py
│   └── infodengue_utils.py     # funções puras: calendário, parâmetros, conferência, caminhos
├── tests/
│   └── test_infodengue_utils.py  # testes pytest das funções de src/
├── scripts/
│   └── exportar_gold.py        # exporta um recorte das Golds para docs/data (só leitura)
├── docs/
│   ├── index.html              # página de gráficos (GitHub Pages)
│   └── data/gold.json          # recorte agregado das Golds usado pela página
├── databricks.yml              # Asset Bundle: Job, tasks, parâmetros e depends_on
├── pyproject.toml              # dependências (uv), configuração do pytest e do Ruff
├── uv.lock                     # versões travadas das dependências
├── .python-version             # Python 3.12 (usado pelo uv e pelo CI)
├── .gitignore                  # .venv, .tools, .databricks, caches e credenciais
├── LICENSE                     # uso dos dados e créditos da InfoDengue
└── README.md
```

O notebook `bronze_ingestao.py` importa as funções de `src/` (o bundle sobe a pasta junto). Assim, a mesma
regra que roda no Job é a que os testes conferem.

## ▶️ Como usar

Pré-requisitos: workspace Databricks (Free Edition serve), o
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/) ≥ 0.218 e o
[uv](https://docs.astral.sh/uv/getting-started/installation/) para a parte local.

```bash
# 1. Autenticar (o token fica no cache do CLI, fora do repositório)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com

# 2. Validar e publicar o bundle (cria o Job "[dev <usuário>] pipeline_arboviroses")
databricks bundle validate
databricks bundle deploy

# 3. Primeira execução: baixa da API (extrair=sim)
databricks bundle run pipeline_arboviroses --params extrair=sim

# Execuções seguintes: só reprocessa a landing (padrão extrair=nao)
databricks bundle run pipeline_arboviroses
```

Para recarregar a Bronze do zero, apague **a tabela e o checkpoint juntos** (código no fim de
`bronze_ingestao.py`).

### O que esperar

| Etapa | Saída |
|---|---|
| extração (`extrair=sim`) | 108 arquivos; por doença, 2025: 27 × 53 = 1.431 semanas; 2026: 27 × 47 = 1.269 |
| Bronze | 2.700 pares (capital, semana) distintos por doença |
| Silver | 2.700 linhas por doença; 0 rejeitadas |
| Gold | totais iguais aos da Silver: dengue 1.028.532 casos, chikungunya 56.303 |
| `uv run pytest` | 39 testes passando |

Rodar o Job de novo sem dado novo não muda nada: a Bronze lê 0 linhas e o MERGE da Silver altera 0 linhas.

## 🧩 Decisões

### Extração (landing)
- **Pasta por fatia:** `doenca=/ano=/geocode=`. O geocode vai no caminho porque **a resposta da API não traz o
  geocode**; o Auto Loader o transforma em coluna (`partitionColumns`).
- **Conferida contra a API:** a API não informa um total, então o esperado vem do calendário epidemiológico.
  Ano fechado: exatamente as semanas 1 a 52/53 (2025 tem **53**). Ano corrente: sequência contínua de 1 até a
  última semana publicada, com no máximo 4 semanas de atraso. Também barra semana repetida, semana de outro ano e
  `{"error_message": ...}` com HTTP 200.
- **Só grava o que passou:** se a conferência falha, o arquivo não é escrito; uma capital com falha não para as
  outras, mas a task termina vermelha.
- **Retry só no transitório:** 429 e 5xx com espera 1, 2, 4, 8 s; 4xx falha na hora.
- **Caminho determinístico:** rodar de novo sobrescreve, nunca duplica arquivo.

### Bronze
- **Um notebook só, parametrizado:** o widget `doenca` define landing, checkpoint
  (`/Volumes/dengue/bronze/checkpoints/infodengue/<doenca>`) e tabela. Ninguém escolhe caminho na mão.
- **Auto Loader** com `availableNow`, `inferColumnTypes`, `schemaLocation` no checkpoint e coluna de dados
  resgatados `dados_resgatados`.
- **Colunas de auditoria sem underscore:** `doenca`, `ingerido_em`, `arquivo_origem`.
- **`allowOverwrites = true`** (diferente da aula): a InfoDengue **reestima as semanas recentes toda semana** e a
  extração regrava o mesmo arquivo. Sem essa opção a revisão nunca chegaria à Bronze. A Bronze guarda todas as
  versões (é o histórico bruto); quem escolhe a vigente é a Silver.

### Silver
- **Grão:** uma linha por **doença × município × semana epidemiológica**.
- **Chave:** `(doenca, geocode, semana_epi)`, declarada como `PRIMARY KEY` informativa.
- **Tipos:** a API manda `pop`, temperaturas, umidades e `versao_modelo` como texto; `data_iniSE` em milissegundos.
  Tudo convertido (`BIGINT`, `DOUBLE`, `DATE`); `uf` derivada do geocode.
- **Escopo (com contagens no notebook):** ficam de fora `casconf` e `casprov_est*` (100% nulas), `Localidade_id`
  (sempre 0), `id` (interno) e `notif_accum_year` (acumulado derivável que muda toda semana).
- **Versão:** a InfoDengue não tem um "atualizado em" confiável para o *valor*. Tem `versao_modelo`, a data em que o
  modelo recalculou a linha, mas o modelo roda toda semana e muda essa data mesmo quando o número não muda.
  Critério adotado:
  1. `hash_valores` = **sha2-256 das colunas de valor**; hash igual → linha não é tocada;
  2. hash diferente → atualiza só se `versao_modelo` da origem é **igual ou mais nova** (um arquivo antigo
     reprocessado não desfaz uma revisão).

  ```sql
  WHEN MATCHED AND t.hash_valores <> s.hash_valores AND s.versao_modelo >= t.versao_modelo THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
  ```
- **Dedupe da origem:** fica a linha de `versao_modelo` mais nova (empate: a ingerida por último), senão o MERGE
  falha com várias linhas de origem para a mesma chave.
- **Uma doença por vez:** as duas tasks gravam na mesma tabela; no Job a chikungunya espera a dengue.

### Qualidade do dado (Silver)

Regras escritas a partir do perfil das 5.400 linhas. Violações contadas a cada execução:

| # | Regra | Decisão | Violações (09/12/2026) |
|---|---|---|---|
| R1 | chave não nula e sem duplicata | **falhar** o Job | 0 |
| R2 | semana 1–53, começa no domingo, não está no futuro | **falhar** (seria bug de conversão) | 0 |
| R3 | `casos`, `casos_estimados`, `incidencia_100k` ≥ 0 e `populacao` > 0 | **remover** para `silver.casos_semanais_rejeitados` com o motivo | 0 |
| R4 | estimativa dentro do próprio intervalo, alerta 1–4, probabilidade 0–1 | **remover** (quarentena) | 0 |
| R5 | semana consolidada (`casos_estimados_min = casos_estimados_max`) | **marcar** em `semana_consolidada` | dengue 267, chikungunya 198 (todas a partir da SE 38/2026) |

R5 não é erro: é o nowcasting ainda ajustando as semanas recentes. A linha entra, e a Gold mostra que o número é provisório.

### Gold

Todas em SQL, `CREATE OR REPLACE` (pequenas e derivadas; a versão anterior fica no histórico Delta), com COMMENT.
Doenças nunca são somadas entre si.

| Tabela | Pergunta | Como |
|---|---|---|
| `tendencia_semanal` | está acelerando? | soma das últimas 4 semanas × 4 anteriores; **acelerando** = +20% e Rt > 1 |
| `prioridade_semanal` | quem vem primeiro? | ranking semanal por nível de alerta, aceleração e incidência; colunas `acao`, `grupo_acao` e `regiao` |
| `resumo_anual` | quanto acumulou? | casos, incidência acumulada, semanas em alerta, semana de pico |
| `painel_semanal` | quantas e quais capitais em cada grupo? | por região e Brasil: contagem e nomes em `agir agora`, `atenção` e `monitorar` |

`grupo_acao` junta alerta e aceleração numa decisão só, e os três grupos não se sobrepõem:
**agir agora** (alerta laranja ou vermelho), **atenção** (acelerando, com alerta verde ou amarelo) e
**monitorar** (nenhum dos dois).

Para semanas recentes usa `casos_estimados` (nowcasting): `casos` ainda está incompleto pelo atraso de notificação.

## ✅ Conferências

| Onde | Conferência | Resultado (09/12/2026) |
|---|---|---|
| Landing × API | semanas recebidas = esperadas pelo calendário | 108 arquivos; 2025: 27 × 53 = 1.431 linhas por doença; 2026: 27 × 47 = 1.269 |
| Bronze × landing | pares (capital, semana) distintos = linhas da landing | 2.700 por doença |
| Silver × Bronze | linhas da Silver + rejeitadas = chaves distintas da Bronze | 2.700 + 0 = 2.700 por doença |
| Gold × Silver | linhas e soma de `casos` iguais em cada Gold (`assert_true`) | dengue 1.028.532 casos; chikungunya 56.303 |
| Painel × fila | Brasil = 27 capitais; os três grupos somam o total e batem com as regiões e com a `prioridade_semanal` (`assert_true`) | todas as semanas conferidas |

**Idempotência:**
- Bronze: 2ª execução sem arquivo novo → **0 linhas** e nenhuma versão Delta nova.
- Silver: `DESCRIBE HISTORY dengue.silver.casos_semanais` → versões 1 e 2 com 2.700 inseridas; versões 3 e 4
  (2ª passada) com **0 inseridas, 0 atualizadas**. No Job com `extrair=sim` (dado baixado de novo da API) o MERGE
  também alterou 0 linhas, porque nenhum valor mudou.

## 📊 Página de gráficos

`docs/index.html` responde à pergunta para quem não é da área: uma frase com a resposta, a fila de prioridade
clicável, o detalhe de cada capital (semanas provisórias tracejadas), quem está crescendo mais e o peso
acumulado no ano. Tem filtro por doença e região, tema claro/escuro e um glossário "Como ler esta página".

**Nada é calculado na tela:** contagens, grupos de ação e listas de capitais vêm prontos da Gold
(`prioridade_semanal` e `painel_semanal`). A página só lê, filtra, ordena e formata. Número novo na tela exige
uma coluna nova na Gold.

Os números vêm de `docs/data/gold.json`, um recorte agregado exportado das tabelas Gold (só leitura no workspace):

```bash
# com o Databricks CLI no PATH (ele fornece a autenticação)
uv run python scripts/exportar_gold.py

# ver localmente (o navegador não lê JSON por file://)
uv run python -m http.server 8000 --directory docs   # abrir http://localhost:8000
```

## 🧪 Testes

```bash
uv sync                      # instala o ambiente (uma vez)
uv run pytest                # 39 testes
uv run ruff check .          # lint
uv run ruff format --check . # formatação
```

As regras que não dependem do Spark ficam em `src/infodengue_utils.py` e são importadas pelo notebook da
Bronze. Os testes em `tests/` conferem essas funções:

| Grupo | O que prova |
|---|---|
| Calendário | o ano epidemiológico começa no domingo da semana de 4 de janeiro; 2025 tem 53 semanas, 2026 tem 52 |
| Extração | ano fechado pede o ano inteiro, ano corrente pede até a semana atual; doença fora do escopo é recusada; retry só em 429 e 5xx |
| Conferência | resposta completa passa; semana faltando, repetida, de outro ano, buraco no ano corrente, atraso acima de 4 semanas, lista vazia e erro com HTTP 200 falham |
| Caminhos | o caminho da landing é determinístico e cada doença tem checkpoint e tabela próprios |

Os testes usam respostas **inventadas** (poucas semanas montadas no próprio teste), nunca a API nem o
workspace: rodam em qualquer máquina, sem rede e sem credencial.

**CI:** o workflow `.github/workflows/ci.yml` roda Ruff e pytest no GitHub Actions a cada push em `main` e
`develop` e a cada pull request para `main`. Ele instala só os grupos `lint` e `test` do `pyproject.toml` (sem
`databricks-connect`) e não usa nenhum segredo.

O que os testes **não** cobrem: o Spark. Bronze, Silver e Gold são conferidas dentro dos próprios notebooks, a
cada execução do Job (ver [Conferências](#-conferências)).

## 🚧 Limitações e próximos passos

- **Bronze cresce com `extrair=sim`:** cada rebaixamento regrava os 108 arquivos e o Auto Loader os lê de novo.
  É o comportamento escolhido (histórico de revisões); a Silver deduplica. Uma melhoria seria baixar só as
  semanas recentes do ano corrente.
- **Clima de fonte externa:** cruzar com a [Open-Meteo](https://open-meteo.com/) (chuva acumulada) para antecipar a
  aceleração. A InfoDengue já traz temperatura e umidade, mas não precipitação.
- **Agendamento semanal:** a InfoDengue publica uma vez por semana; um `schedule` semanal com `extrair=sim`
  manteria a Gold atualizada.
- **Mais municípios:** o recorte de capitais cabe na cota do Free Edition; regiões metropolitanas seriam o próximo passo.

## 📜 Dados, créditos e uso

Os dados são do **[InfoDengue](https://info.dengue.mat.br)**, mantido pelo Programa de Computação Científica da
**Fiocruz** (PROCC) e pela Escola de Matemática Aplicada da **FGV** (EMAp), com apoio do Ministério da Saúde.
Toda a autoria dos dados, modelos e estimativas é deles; este projeto não é afiliado nem endossado por essas
instituições.

- Os dados são **consultados na API** a cada execução e **não são redistribuídos** neste repositório. A única
  exceção é o recorte agregado `docs/data/gold.json`, que alimenta a página de gráficos, sempre com crédito.
- Uso exclusivamente acadêmico, sem fins comerciais. Os números do README refletem a data da consulta e não
  substituem os boletins oficiais.
- Termos de uso, créditos completos e como citar: ver [LICENSE](LICENSE).

Citação indicada pelo InfoDengue:
Codeço C, Coelho F, Cruz O, Oliveira S, Castro T, Bastos L. *Infodengue: A nowcasting system for the surveillance
of arboviruses in Brazil*. Revue d'Épidémiologie et de Santé Publique, 2018;66(Suppl 5):S386.
[doi:10.1016/j.respe.2018.05.408](https://doi.org/10.1016/j.respe.2018.05.408)
