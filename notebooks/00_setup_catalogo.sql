-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Setup do catálogo `dengue`
-- MAGIC
-- MAGIC Cria a estrutura do lakehouse no Unity Catalog. Roda **uma vez** (é idempotente: `IF NOT EXISTS`).
-- MAGIC
-- MAGIC | Objeto | Para quê |
-- MAGIC |---|---|
-- MAGIC | catálogo `dengue` | isola o projeto do catálogo `workspace` |
-- MAGIC | schema `bronze` | dado bruto, como veio da API |
-- MAGIC | schema `silver` | dado limpo, com contrato (schema, grão, chave) |
-- MAGIC | schema `gold` | tabelas que respondem à pergunta de negócio |
-- MAGIC | volume `bronze.landing` | arquivos JSON baixados da InfoDengue |
-- MAGIC | volume `bronze.checkpoints` | checkpoints do Auto Loader (um por fonte) |
-- MAGIC
-- MAGIC Caminhos resultantes: `/Volumes/dengue/bronze/landing` e `/Volumes/dengue/bronze/checkpoints`.
-- MAGIC
-- MAGIC > Se o `CREATE CATALOG` for negado no Free Edition, troque `dengue` por `workspace` em todos os notebooks.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS dengue
COMMENT 'Lakehouse de vigilância de arboviroses (InfoDengue) – 1º projeto do nível pleno da pós em Engenharia de Dados e IA';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS dengue.bronze COMMENT 'Dado bruto da API InfoDengue, uma linha por resposta';
CREATE SCHEMA IF NOT EXISTS dengue.silver COMMENT 'Dado tratado: grão geocode x semana epidemiológica x doença';
CREATE SCHEMA IF NOT EXISTS dengue.gold   COMMENT 'Tabelas de decisão: onde a doença acelera e onde agir';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS dengue.bronze.landing     COMMENT 'Arquivos JSON da InfoDengue, em pastas doenca=/ano=';
CREATE VOLUME IF NOT EXISTS dengue.bronze.checkpoints COMMENT 'Checkpoints do Auto Loader, um por fonte';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Conferência
-- MAGIC Deve listar `bronze`, `silver`, `gold` (além de `default` e `information_schema`) e os dois volumes.

-- COMMAND ----------

SHOW SCHEMAS IN dengue;

-- COMMAND ----------

SHOW VOLUMES IN dengue.bronze;
