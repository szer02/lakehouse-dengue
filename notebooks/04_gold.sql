-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold · onde a arbovirose está acelerando e onde agir agora
-- MAGIC
-- MAGIC Cada tabela responde **uma** pergunta do analista de vigilância. Todas leem `dengue.silver.casos_semanais`,
-- MAGIC são `CREATE OR REPLACE` (pequenas e derivadas; a versão anterior fica no histórico Delta) e terminam
-- MAGIC conferidas contra a Silver.
-- MAGIC
-- MAGIC | Parte | Tabela | Pergunta |
-- MAGIC |---|---|---|
-- MAGIC | 1 | `gold.tendencia_semanal` | a doença está **acelerando** em qual capital? |
-- MAGIC | 2 | `gold.prioridade_semanal` | em cada semana, qual capital vem **primeiro** na fila de ação? |
-- MAGIC | 3 | `gold.resumo_anual` | quanto cada capital acumulou no ano, e por quantas semanas ficou em alerta? |
-- MAGIC | 4 | `gold.painel_semanal` | quantas e quais capitais estão em cada grupo de ação, por região? |
-- MAGIC | 5 | — | **onde agir agora**: a última semana publicada |
-- MAGIC | 6 | — | conferência: soma de casos em cada Gold = Silver, e grupos do painel = fila |
-- MAGIC
-- MAGIC **Regras de leitura:**
-- MAGIC - Doenças **nunca** são somadas entre si: cada Gold tem `doenca` na chave.
-- MAGIC - Para as semanas recentes usamos `casos_estimados` (nowcasting), porque `casos` ainda está incompleto pelo
-- MAGIC   atraso de notificação. A coluna `semana_consolidada` (regra R5) avisa quando o número é provisório.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Tendência semana contra semana
-- MAGIC
-- MAGIC Por doença e capital, compara cada semana com:
-- MAGIC - a **semana anterior** (`variacao_semanal_pct`);
-- MAGIC - a **soma das últimas 4 semanas** contra as **4 anteriores** (`variacao_4s_pct`), que suaviza o ruído
-- MAGIC   de uma semana isolada.
-- MAGIC
-- MAGIC **Acelerando** = as últimas 4 semanas cresceram mais de 20% sobre as 4 anteriores **e** Rt > 1
-- MAGIC (cada caso gera mais de um caso novo). A janela usa `semana_epi` em ordem, então atravessa a virada
-- MAGIC de ano (202553 → 202601) sem quebrar.

-- COMMAND ----------

CREATE OR REPLACE TABLE dengue.gold.tendencia_semanal
COMMENT 'Tendência semana contra semana por doença e capital (InfoDengue). Acelerando = soma das últimas 4 semanas > 1,2 x as 4 anteriores e Rt > 1. Usa casos_estimados (nowcasting).'
AS
WITH base AS (
  SELECT
    doenca, geocode, municipio, uf, semana_epi, data_inicio_semana,
    casos, casos_estimados, rt, nivel_alerta, semana_consolidada,
    LAG(casos_estimados) OVER (PARTITION BY doenca, geocode ORDER BY semana_epi) AS estimados_semana_anterior,
    SUM(casos_estimados) OVER (PARTITION BY doenca, geocode ORDER BY semana_epi ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS estimados_4s,
    SUM(casos_estimados) OVER (PARTITION BY doenca, geocode ORDER BY semana_epi ROWS BETWEEN 7 PRECEDING AND 4 PRECEDING) AS estimados_4s_anteriores,
    COUNT(*)             OVER (PARTITION BY doenca, geocode ORDER BY semana_epi ROWS BETWEEN 7 PRECEDING AND CURRENT ROW) AS semanas_na_janela
  FROM dengue.silver.casos_semanais
)
SELECT
  *,
  round(100 * (casos_estimados - estimados_semana_anterior) / nullif(estimados_semana_anterior, 0), 1) AS variacao_semanal_pct,
  round(100 * (estimados_4s - estimados_4s_anteriores) / nullif(estimados_4s_anteriores, 0), 1)       AS variacao_4s_pct,
  coalesce(
    semanas_na_janela = 8 AND estimados_4s > 1.2 * estimados_4s_anteriores AND rt > 1,
    false
  ) AS acelerando
FROM base;

-- COMMAND ----------

ALTER TABLE dengue.gold.tendencia_semanal ALTER COLUMN variacao_semanal_pct COMMENT 'Variação % de casos_estimados sobre a semana anterior (nulo se a anterior é 0)';
ALTER TABLE dengue.gold.tendencia_semanal ALTER COLUMN variacao_4s_pct COMMENT 'Variação % da soma das últimas 4 semanas sobre as 4 anteriores';
ALTER TABLE dengue.gold.tendencia_semanal ALTER COLUMN acelerando COMMENT 'true se variacao_4s_pct > 20% e Rt > 1 (exige 8 semanas de histórico)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Fila de prioridade por semana
-- MAGIC
-- MAGIC Em cada semana e doença, as 27 capitais são ordenadas por:
-- MAGIC 1. `nivel_alerta` (4 vermelho → 1 verde): o alerta oficial da InfoDengue vem primeiro;
-- MAGIC 2. `acelerando` (da Parte 1): entre capitais do mesmo nível, quem está crescendo vem antes;
-- MAGIC 3. `incidencia_100k`: desempate pelo tamanho do problema relativo à população.
-- MAGIC
-- MAGIC `acao` traduz o nível em linguagem de gestor. `grupo_acao` junta alerta e aceleração numa decisão só,
-- MAGIC usada pelo painel (a página não decide nada, só exibe):
-- MAGIC - `agir agora`: alerta laranja ou vermelho;
-- MAGIC - `atenção`: alerta verde ou amarelo, mas com os casos acelerando;
-- MAGIC - `monitorar`: sem alerta alto e sem aceleração.

-- COMMAND ----------

CREATE OR REPLACE TABLE dengue.gold.prioridade_semanal
COMMENT 'Ranking semanal das 27 capitais por doença: nível de alerta, aceleração e incidência. posicao = 1 é a capital mais prioritária da semana.'
AS
SELECT
  s.doenca, s.semana_epi, s.data_inicio_semana,
  RANK() OVER (
    PARTITION BY s.doenca, s.semana_epi
    ORDER BY s.nivel_alerta DESC, t.acelerando DESC, s.incidencia_100k DESC
  ) AS posicao,
  s.geocode, s.municipio, s.uf,
  CASE left(CAST(s.geocode AS STRING), 1)
    WHEN '1' THEN 'Norte' WHEN '2' THEN 'Nordeste' WHEN '3' THEN 'Sudeste'
    WHEN '4' THEN 'Sul'   WHEN '5' THEN 'Centro-Oeste'
  END AS regiao,
  s.nivel_alerta,
  CASE s.nivel_alerta
    WHEN 4 THEN 'vermelho: resposta imediata'
    WHEN 3 THEN 'laranja: agir agora'
    WHEN 2 THEN 'amarelo: reforçar vigilância'
    ELSE        'verde: monitorar'
  END AS acao,
  CASE
    WHEN s.nivel_alerta >= 3 THEN 'agir agora'
    WHEN t.acelerando        THEN 'atenção'
    ELSE                          'monitorar'
  END AS grupo_acao,
  t.acelerando, t.variacao_4s_pct,
  s.casos, s.casos_estimados, s.incidencia_100k, s.rt, s.prob_rt_maior_1,
  s.semana_consolidada
FROM dengue.silver.casos_semanais s
JOIN dengue.gold.tendencia_semanal t USING (doenca, geocode, semana_epi);

-- COMMAND ----------

ALTER TABLE dengue.gold.prioridade_semanal ALTER COLUMN posicao COMMENT 'Posição na fila da semana (1 = agir primeiro); empates recebem a mesma posição';
ALTER TABLE dengue.gold.prioridade_semanal ALTER COLUMN acao COMMENT 'Ação sugerida a partir do nível de alerta InfoDengue';
ALTER TABLE dengue.gold.prioridade_semanal ALTER COLUMN regiao COMMENT 'Grande região do IBGE, pelo 1º dígito do geocode';
ALTER TABLE dengue.gold.prioridade_semanal ALTER COLUMN grupo_acao COMMENT 'agir agora (alerta laranja/vermelho), atenção (acelerando sem alerta alto) ou monitorar';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Resumo anual por capital
-- MAGIC
-- MAGIC Por doença, capital e ano epidemiológico. `incidencia_acumulada_100k` usa `casos` notificados (o total
-- MAGIC oficial do ano). Para 2026 o ano ainda está em curso: `semanas_publicadas` mostra até onde vai.

-- COMMAND ----------

CREATE OR REPLACE TABLE dengue.gold.resumo_anual
COMMENT 'Acumulado anual por doença e capital: casos notificados, incidência acumulada por 100 mil e semanas em alerta laranja ou vermelho.'
AS
SELECT
  doenca, ano_epi, geocode, municipio, uf,
  max(populacao)                                    AS populacao,
  count(*)                                          AS semanas_publicadas,
  sum(casos)                                        AS casos,
  round(sum(casos_estimados))                       AS casos_estimados,
  round(1e5 * sum(casos) / max(populacao), 1)       AS incidencia_acumulada_100k,
  count_if(nivel_alerta >= 3)                       AS semanas_em_alerta,
  max_by(semana_epi, casos_estimados)               AS semana_pico,
  max(casos_estimados)                              AS casos_estimados_no_pico
FROM dengue.silver.casos_semanais
GROUP BY ALL;

-- COMMAND ----------

ALTER TABLE dengue.gold.resumo_anual ALTER COLUMN semanas_em_alerta COMMENT 'Semanas do ano com nivel_alerta 3 (laranja) ou 4 (vermelho)';
ALTER TABLE dengue.gold.resumo_anual ALTER COLUMN semana_pico COMMENT 'Semana epidemiológica com mais casos estimados no ano';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Painel da semana por região
-- MAGIC
-- MAGIC Os números que a página mostra nos cards saem **prontos** daqui: por doença, semana e região
-- MAGIC (mais a linha `Brasil`, com as 27 capitais), quantas capitais estão em cada `grupo_acao` e quais são,
-- MAGIC na ordem da fila. Os três grupos não se sobrepõem: somados, dão o total de capitais.

-- COMMAND ----------

CREATE OR REPLACE TABLE dengue.gold.painel_semanal
COMMENT 'Resumo semanal por doença e região (e Brasil): quantas e quais capitais estão em cada grupo de ação. Fonte dos cards da página.'
AS
WITH fila AS (
  SELECT doenca, semana_epi, data_inicio_semana, regiao, posicao, municipio, grupo_acao, acelerando, nivel_alerta
  FROM dengue.gold.prioridade_semanal
  UNION ALL
  SELECT doenca, semana_epi, data_inicio_semana, 'Brasil', posicao, municipio, grupo_acao, acelerando, nivel_alerta
  FROM dengue.gold.prioridade_semanal
)
SELECT
  doenca, semana_epi, data_inicio_semana, regiao,
  count(*)                               AS capitais,
  count_if(grupo_acao = 'agir agora')    AS n_agir_agora,
  count_if(grupo_acao = 'atenção')       AS n_atencao,
  count_if(grupo_acao = 'monitorar')     AS n_monitorar,
  count_if(acelerando)                   AS n_acelerando,
  count_if(nivel_alerta >= 3)            AS n_alerta_alto,
  transform(array_sort(collect_list(named_struct('p', posicao, 'm', municipio)) FILTER (WHERE grupo_acao = 'agir agora')), x -> x.m) AS capitais_agir_agora,
  transform(array_sort(collect_list(named_struct('p', posicao, 'm', municipio)) FILTER (WHERE grupo_acao = 'atenção')), x -> x.m)    AS capitais_atencao
FROM fila
GROUP BY ALL;

-- COMMAND ----------

ALTER TABLE dengue.gold.painel_semanal ALTER COLUMN regiao COMMENT 'Grande região do IBGE, ou Brasil para as 27 capitais';
ALTER TABLE dengue.gold.painel_semanal ALTER COLUMN n_agir_agora COMMENT 'Capitais em alerta laranja ou vermelho';
ALTER TABLE dengue.gold.painel_semanal ALTER COLUMN n_atencao COMMENT 'Capitais acelerando sem alerta alto';
ALTER TABLE dengue.gold.painel_semanal ALTER COLUMN n_monitorar COMMENT 'Capitais sem alerta alto e sem aceleração';
ALTER TABLE dengue.gold.painel_semanal ALTER COLUMN capitais_agir_agora COMMENT 'Nomes das capitais em agir agora, na ordem da fila';
ALTER TABLE dengue.gold.painel_semanal ALTER COLUMN capitais_atencao COMMENT 'Nomes das capitais em atenção, na ordem da fila';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5 · Onde agir agora
-- MAGIC
-- MAGIC A resposta à pergunta de negócio: a fila da **última semana publicada**, só com quem pede ação
-- MAGIC (`grupo_acao` agir agora ou atenção).

-- COMMAND ----------

SELECT doenca, semana_epi, posicao, municipio, uf, grupo_acao, acao, acelerando, variacao_4s_pct,
       round(casos_estimados) AS casos_estimados, round(incidencia_100k, 1) AS incidencia_100k,
       round(rt, 2) AS rt, semana_consolidada
FROM dengue.gold.prioridade_semanal
WHERE semana_epi = (SELECT max(semana_epi) FROM dengue.gold.prioridade_semanal)
  AND grupo_acao <> 'monitorar'
ORDER BY doenca, posicao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6 · Conferência contra a Silver
-- MAGIC
-- MAGIC Por doença: linhas e soma de `casos` da Silver têm que bater com cada Gold
-- MAGIC (tendência e prioridade têm o mesmo grão da Silver; o resumo anual soma por ano).
-- MAGIC Se qualquer coluna divergir, `assert_true` derruba o notebook e o Job fica vermelho.

-- COMMAND ----------

WITH silver AS (
  SELECT doenca, count(*) AS linhas, sum(casos) AS casos FROM dengue.silver.casos_semanais GROUP BY doenca
),
tendencia AS (
  SELECT doenca, count(*) AS linhas, sum(casos) AS casos FROM dengue.gold.tendencia_semanal GROUP BY doenca
),
prioridade AS (
  SELECT doenca, count(*) AS linhas, sum(casos) AS casos FROM dengue.gold.prioridade_semanal GROUP BY doenca
),
anual AS (
  SELECT doenca, sum(semanas_publicadas) AS linhas, sum(casos) AS casos FROM dengue.gold.resumo_anual GROUP BY doenca
)
SELECT
  s.doenca,
  s.linhas AS linhas_silver, t.linhas AS linhas_tendencia, p.linhas AS linhas_prioridade, a.linhas AS semanas_resumo_anual,
  s.casos  AS casos_silver,  t.casos  AS casos_tendencia,  p.casos  AS casos_prioridade,  a.casos  AS casos_resumo_anual,
  assert_true(
    s.linhas = t.linhas AND s.linhas = p.linhas AND s.linhas = a.linhas
    AND s.casos = t.casos AND s.casos = p.casos AND s.casos = a.casos,
    'Gold não confere com a Silver'
  ) AS conferido
FROM silver s
JOIN tendencia t USING (doenca)
JOIN prioridade p USING (doenca)
JOIN anual a USING (doenca)
ORDER BY s.doenca;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Painel × fila: em cada doença e semana, a linha `Brasil` tem as 27 capitais, os três grupos somam o total,
-- MAGIC e cada grupo do Brasil é igual à soma das regiões e à contagem direta na `prioridade_semanal`.

-- COMMAND ----------

WITH brasil AS (
  SELECT * FROM dengue.gold.painel_semanal WHERE regiao = 'Brasil'
),
regioes AS (
  SELECT doenca, semana_epi, sum(capitais) AS capitais, sum(n_agir_agora) AS n_agir_agora,
         sum(n_atencao) AS n_atencao, sum(n_monitorar) AS n_monitorar
  FROM dengue.gold.painel_semanal WHERE regiao <> 'Brasil' GROUP BY ALL
),
fila AS (
  SELECT doenca, semana_epi, count(*) AS capitais, count_if(grupo_acao = 'agir agora') AS n_agir_agora,
         count_if(grupo_acao = 'atenção') AS n_atencao, count_if(grupo_acao = 'monitorar') AS n_monitorar
  FROM dengue.gold.prioridade_semanal GROUP BY ALL
)
SELECT
  b.doenca,
  count(*) AS semanas,
  assert_true(
    bool_and(
      b.capitais = 27
      AND b.n_agir_agora + b.n_atencao + b.n_monitorar = b.capitais
      AND size(b.capitais_agir_agora) = b.n_agir_agora AND size(b.capitais_atencao) = b.n_atencao
      AND b.capitais = r.capitais AND b.capitais = f.capitais
      AND b.n_agir_agora = r.n_agir_agora AND b.n_agir_agora = f.n_agir_agora
      AND b.n_atencao = r.n_atencao AND b.n_atencao = f.n_atencao
      AND b.n_monitorar = r.n_monitorar AND b.n_monitorar = f.n_monitorar
    ),
    'painel_semanal não confere com a prioridade_semanal'
  ) AS conferido
FROM brasil b
JOIN regioes r USING (doenca, semana_epi)
JOIN fila f USING (doenca, semana_epi)
GROUP BY b.doenca
ORDER BY b.doenca;
