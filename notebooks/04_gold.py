# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: uma tabela por pergunta
# MAGIC
# MAGIC | Tabela | Pergunta | Fonte | Grão |
# MAGIC |---|---|---|---|
# MAGIC | `gold.chuva_mensal_projetada` | Quantos mm teremos? | projeção | município × ano × mês |
# MAGIC | `gold.plantio_mensal_projetado` | Vai chover o suficiente para plantio? | projeção | município × ano × mês |
# MAGIC | `gold.condicoes_proximos_dias` | O clima está bom para colheita? (e chuva para plantar nos próximos dias) | previsão | município × dia |
# MAGIC | `gold.previsao_amanha` | Qual a temperatura fará amanhã? | previsão | município |
# MAGIC
# MAGIC Toda Gold é `CREATE OR REPLACE`: é pequena e derivada; recalcular inteira é mais simples e mais seguro do
# MAGIC que mantê-la incremental. Cada uma termina com uma conferência da soma contra a Silver, e uma
# MAGIC diferença faz o Job falhar.
# MAGIC
# MAGIC **Critérios agronômicos** (aprovados no desenho; ver README):
# MAGIC
# MAGIC * **Dia apto para plantio:** chuva acumulada nos 10 dias que terminam no dia ≥ **50 mm**.
# MAGIC * **Dia bom para colheita:** chuva do dia < **1 mm**, probabilidade de chuva < **40 %**,
# MAGIC   umidade relativa ≤ **70 %** e chuva do dia anterior < **5 mm**.
# MAGIC
# MAGIC Linhas marcadas pelas regras de qualidade (`dq_alertas`) entram na Gold: são plausíveis, só incomuns.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima_agro")
CATALOGO = dbutils.widgets.get("catalogo")

PLANTIO_MM_10D       = 50
COLHEITA_CHUVA_MM    = 1
COLHEITA_PROB_PCT    = 40
COLHEITA_UMIDADE_PCT = 70
COLHEITA_CHUVA_ANT   = 5

S, G = f"{CATALOGO}.silver", f"{CATALOGO}.gold"


import re


def criar_gold(ddl):
    """CREATE OR REPLACE TABLE <t> (<col> COMMENT '...', ...) COMMENT '...' AS SELECT ...

    O CTAS do Databricks não aceita a lista de colunas com COMMENT. Então: o texto fica legível como um
    contrato, a função tira a lista, roda o CTAS com o COMMENT da tabela e grava o COMMENT de cada coluna
    com ALTER COLUMN. Coluna da lista que não existir no SELECT faz o ALTER falhar: é a guarda do contrato.
    """
    m = re.match(r"\s*CREATE OR REPLACE TABLE (\S+) \((.*?)\n\)\s*\n(COMMENT .*)", ddl, re.S)
    tabela, lista, resto = m.group(1), m.group(2), m.group(3)
    spark.sql(f"CREATE OR REPLACE TABLE {tabela} {resto}")
    colunas = re.findall(r"^\s*(\w+)\s+COMMENT\s+'([^']*)'", lista, re.M)
    for col, comentario in colunas:
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {col} COMMENT '{comentario}'")
    reais = spark.table(tabela).columns
    assert [c for c, _ in colunas] == reais, f"contrato {tabela}: {[c for c, _ in colunas]} ≠ {reais}"
    print(f"{tabela}: {spark.table(tabela).count():,} linhas, {len(reais)} colunas comentadas".replace(",", "."))


def conferir(nome, sql):
    """Roda uma consulta que devolve colunas na_silver e na_gold e falha se forem diferentes."""
    linhas = spark.sql(sql).collect()
    for r in linhas:
        d = r.asDict()
        ok = abs((d["na_silver"] or 0) - (d["na_gold"] or 0)) < 1e-6
        print(f"{'✓' if ok else '✗'} {nome}: {d}")
        if not ok:
            raise Exception(f"conferência {nome} não bate: {d}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Quantos mm teremos? `chuva_mensal_projetada`
# MAGIC
# MAGIC Primeiro soma a chuva do mês por modelo; depois resume entre modelos (média, menor e maior). A faixa
# MAGIC entre modelos é a incerteza da projeção: o analista não deve ler só a média.

# COMMAND ----------

criar_gold(f"""
CREATE OR REPLACE TABLE {G}.chuva_mensal_projetada (
  cod_ibge                COMMENT 'Município (IBGE)',
  uf                      COMMENT 'UF',
  municipio               COMMENT 'Nome do município',
  ano                     COMMENT 'Ano',
  mes                     COMMENT 'Mês (1 a 12)',
  chuva_mm_media          COMMENT 'Chuva do mês, média entre os modelos, em mm. Resposta principal',
  chuva_mm_menor_modelo   COMMENT 'Chuva do mês no modelo mais seco, em mm',
  chuva_mm_maior_modelo   COMMENT 'Chuva do mês no modelo mais chuvoso, em mm',
  modelos                 COMMENT 'Quantos modelos entraram na conta',
  chuva_mm_soma_modelos   COMMENT 'Soma da chuva de todos os modelos no mês. Serve à conferência contra a Silver',
  dias_modelo             COMMENT 'Linhas da Silver (dias × modelos) agregadas. Serve à conferência'
)
COMMENT 'Quantos mm teremos? Chuva mensal projetada (CMIP6) por município, com a faixa entre modelos. Fonte: silver.projecao_diaria'
AS
WITH por_modelo AS (
  SELECT cod_ibge, modelo, year(data) AS ano, month(data) AS mes,
         sum(chuva_mm) AS chuva_mm, count(*) AS dias
  FROM {S}.projecao_diaria
  GROUP BY ALL
)
SELECT p.cod_ibge, m.uf, m.municipio, p.ano, p.mes,
       round(avg(p.chuva_mm), 1) AS chuva_mm_media,
       round(min(p.chuva_mm), 1) AS chuva_mm_menor_modelo,
       round(max(p.chuva_mm), 1) AS chuva_mm_maior_modelo,
       count(*)                  AS modelos,
       sum(p.chuva_mm)           AS chuva_mm_soma_modelos,
       sum(p.dias)               AS dias_modelo
FROM por_modelo p JOIN {S}.municipios m USING (cod_ibge)
GROUP BY ALL
ORDER BY uf, ano, mes
""")

conferir("chuva_mensal_projetada", f"""
SELECT 'linhas' AS medida, (SELECT count(*) FROM {S}.projecao_diaria) AS na_silver,
       (SELECT sum(dias_modelo) FROM {G}.chuva_mensal_projetada) AS na_gold
UNION ALL
SELECT 'chuva_mm', (SELECT round(sum(chuva_mm), 3) FROM {S}.projecao_diaria),
       (SELECT round(sum(chuva_mm_soma_modelos), 3) FROM {G}.chuva_mensal_projetada)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Vai chover o suficiente para plantio? `plantio_mensal_projetado`
# MAGIC
# MAGIC Por modelo, a chuva acumulada nos 10 dias que terminam em cada dia (só conta quando há os 10 dias).
# MAGIC Dia apto: acumulado ≥ 50 mm. Por mês: quantos dias aptos cada modelo projeta. A resposta
# MAGIC `vai_chover_o_suficiente` é **sim** quando a maioria dos modelos projeta pelo menos 1 dia apto no mês.
# MAGIC
# MAGIC A janela de plantio muda por cultura e região; por isso a tabela traz todos os meses e o analista
# MAGIC filtra a janela que interessa.

# COMMAND ----------

criar_gold(f"""
CREATE OR REPLACE TABLE {G}.plantio_mensal_projetado (
  cod_ibge                   COMMENT 'Município (IBGE)',
  uf                         COMMENT 'UF',
  municipio                  COMMENT 'Nome do município',
  ano                        COMMENT 'Ano',
  mes                        COMMENT 'Mês (1 a 12)',
  dias_aptos_media           COMMENT 'Dias aptos para plantio no mês (acumulado 10 dias >= {PLANTIO_MM_10D} mm), média entre modelos',
  dias_aptos_menor_modelo    COMMENT 'Dias aptos no modelo mais pessimista',
  dias_aptos_maior_modelo    COMMENT 'Dias aptos no modelo mais otimista',
  modelos_com_dia_apto       COMMENT 'Quantos modelos projetam pelo menos 1 dia apto no mês',
  modelos                    COMMENT 'Quantos modelos entraram na conta',
  vai_chover_o_suficiente    COMMENT 'Resposta: TRUE quando a maioria dos modelos projeta pelo menos 1 dia apto no mês',
  chuva_10d_max_mm_media     COMMENT 'Maior acumulado de 10 dias do mês, média entre modelos, em mm',
  dias_modelo                COMMENT 'Linhas da Silver (dias × modelos) agregadas. Serve à conferência'
)
COMMENT 'Vai chover o suficiente para plantio? Dias aptos por mês (chuva de 10 dias >= {PLANTIO_MM_10D} mm), projeção CMIP6. Fonte: silver.projecao_diaria'
AS
WITH acumulado AS (
  SELECT cod_ibge, modelo, data,
         sum(chuva_mm) OVER w   AS chuva_10d,
         count(*)      OVER w   AS dias_na_janela
  FROM {S}.projecao_diaria
  WINDOW w AS (PARTITION BY cod_ibge, modelo ORDER BY data ROWS BETWEEN 9 PRECEDING AND CURRENT ROW)
),
por_modelo AS (
  SELECT cod_ibge, modelo, year(data) AS ano, month(data) AS mes,
         count_if(dias_na_janela = 10 AND chuva_10d >= {PLANTIO_MM_10D}) AS dias_aptos,
         max(CASE WHEN dias_na_janela = 10 THEN chuva_10d END)           AS chuva_10d_max,
         count(*) AS dias
  FROM acumulado
  GROUP BY ALL
)
SELECT p.cod_ibge, m.uf, m.municipio, p.ano, p.mes,
       round(avg(p.dias_aptos), 1)            AS dias_aptos_media,
       min(p.dias_aptos)                      AS dias_aptos_menor_modelo,
       max(p.dias_aptos)                      AS dias_aptos_maior_modelo,
       count_if(p.dias_aptos > 0)             AS modelos_com_dia_apto,
       count(*)                               AS modelos,
       count_if(p.dias_aptos > 0) * 2 > count(*) AS vai_chover_o_suficiente,
       round(avg(p.chuva_10d_max), 1)         AS chuva_10d_max_mm_media,
       sum(p.dias)                            AS dias_modelo
FROM por_modelo p JOIN {S}.municipios m USING (cod_ibge)
GROUP BY ALL
ORDER BY uf, ano, mes
""")

conferir("plantio_mensal_projetado", f"""
SELECT 'linhas' AS medida, (SELECT count(*) FROM {S}.projecao_diaria) AS na_silver,
       (SELECT sum(dias_modelo) FROM {G}.plantio_mensal_projetado) AS na_gold
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · O clima está bom para colheita? `condicoes_proximos_dias`
# MAGIC
# MAGIC Da previsão mais recente, de hoje em diante. A chuva do dia anterior e o acumulado de 10 dias olham
# MAGIC também para os dias que já passaram, que continuam na Silver com a última previsão feita para eles.
# MAGIC Quando falta o dia anterior na Silver (a primeira extração), `bom_para_colheita` fica nulo:
# MAGIC sem o dado, a tabela não afirma nem nega.

# COMMAND ----------

criar_gold(f"""
CREATE OR REPLACE TABLE {G}.condicoes_proximos_dias (
  cod_ibge                COMMENT 'Município (IBGE)',
  uf                      COMMENT 'UF',
  municipio               COMMENT 'Nome do município',
  data                    COMMENT 'Dia previsto (America/Sao_Paulo), de hoje em diante',
  antecedencia_dias       COMMENT 'Dias entre a extração da previsão e o dia previsto',
  temp_max_c              COMMENT 'Temperatura máxima, °C',
  temp_min_c              COMMENT 'Temperatura mínima, °C',
  chuva_mm                COMMENT 'Chuva prevista no dia, mm',
  prob_chuva_pct          COMMENT 'Probabilidade máxima de chuva, %',
  umidade_media_pct       COMMENT 'Umidade relativa média, %',
  chuva_dia_anterior_mm   COMMENT 'Chuva (prevista ou da última previsão) no dia anterior, mm. Nulo se o dia anterior não está na Silver',
  bom_para_colheita       COMMENT 'Resposta: chuva < {COLHEITA_CHUVA_MM} mm, prob. < {COLHEITA_PROB_PCT} %, umidade <= {COLHEITA_UMIDADE_PCT} % e chuva do dia anterior < {COLHEITA_CHUVA_ANT} mm. Nulo se faltar dado',
  chuva_10d_mm            COMMENT 'Chuva acumulada nos 10 dias que terminam no dia, mm (só quando os 10 dias têm chuva na Silver)',
  apto_plantio            COMMENT 'chuva_10d_mm >= {PLANTIO_MM_10D}. Nulo se algum dos 10 dias não tem chuva na Silver',
  dq_alertas              COMMENT 'Alertas de qualidade herdados da Silver'
)
COMMENT 'O clima está bom para colheita? Condições previstas por município e dia, de hoje em diante. Fonte: silver.previsao_diaria'
AS
WITH base AS (
  SELECT p.*,
         lag(chuva_mm) OVER (PARTITION BY cod_ibge ORDER BY data)                      AS chuva_ant,
         lag(data)     OVER (PARTITION BY cod_ibge ORDER BY data)                      AS data_ant,
         sum(chuva_mm) OVER (PARTITION BY cod_ibge ORDER BY data
                             RANGE BETWEEN INTERVAL 9 DAYS PRECEDING AND CURRENT ROW)  AS chuva_10d,
         -- count(chuva_mm), não count(*): o último dia da previsão vem com chuva nula, e contá-lo
         -- faria o acumulado de 9 dias passar por um de 10.
         count(chuva_mm) OVER (PARTITION BY cod_ibge ORDER BY data
                             RANGE BETWEEN INTERVAL 9 DAYS PRECEDING AND CURRENT ROW)  AS dias_10d
  FROM {S}.previsao_diaria p
),
hoje AS (SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo')) AS d)
SELECT b.cod_ibge, m.uf, m.municipio, b.data, b.antecedencia_dias,
       b.temp_max_c, b.temp_min_c, b.chuva_mm, b.prob_chuva_pct, b.umidade_media_pct,
       CASE WHEN b.data_ant = date_sub(b.data, 1) THEN b.chuva_ant END AS chuva_dia_anterior_mm,
       CASE WHEN b.data_ant = date_sub(b.data, 1) THEN
              b.chuva_mm < {COLHEITA_CHUVA_MM} AND b.prob_chuva_pct < {COLHEITA_PROB_PCT}
              AND b.umidade_media_pct <= {COLHEITA_UMIDADE_PCT} AND b.chuva_ant < {COLHEITA_CHUVA_ANT}
       END AS bom_para_colheita,
       CASE WHEN b.dias_10d = 10 THEN round(b.chuva_10d, 1) END            AS chuva_10d_mm,
       CASE WHEN b.dias_10d = 10 THEN b.chuva_10d >= {PLANTIO_MM_10D} END  AS apto_plantio,
       b.dq_alertas
FROM base b JOIN {S}.municipios m USING (cod_ibge) CROSS JOIN hoje
WHERE b.data >= hoje.d
ORDER BY uf, data
""")

conferir("condicoes_proximos_dias", f"""
WITH hoje AS (SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo')) AS d)
SELECT 'linhas' AS medida,
       (SELECT count(*) FROM {S}.previsao_diaria, hoje WHERE data >= hoje.d) AS na_silver,
       (SELECT count(*) FROM {G}.condicoes_proximos_dias) AS na_gold
UNION ALL
SELECT 'chuva_mm',
       (SELECT round(sum(chuva_mm), 3) FROM {S}.previsao_diaria, hoje WHERE data >= hoje.d),
       (SELECT round(sum(chuva_mm), 3) FROM {G}.condicoes_proximos_dias)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Qual a temperatura fará amanhã? `previsao_amanha`

# COMMAND ----------

criar_gold(f"""
CREATE OR REPLACE TABLE {G}.previsao_amanha (
  cod_ibge           COMMENT 'Município (IBGE)',
  uf                 COMMENT 'UF',
  municipio          COMMENT 'Nome do município',
  data               COMMENT 'Amanhã, no fuso America/Sao_Paulo, na hora em que a Gold foi gerada',
  temp_min_c         COMMENT 'Temperatura mínima prevista, °C',
  temp_max_c         COMMENT 'Temperatura máxima prevista, °C',
  chuva_mm           COMMENT 'Chuva prevista, mm',
  prob_chuva_pct     COMMENT 'Probabilidade máxima de chuva, %',
  umidade_media_pct  COMMENT 'Umidade relativa média, %',
  vento_max_kmh      COMMENT 'Vento máximo, km/h',
  previsao_feita_em  COMMENT 'Quando a previsão usada foi extraída (UTC)',
  dq_alertas         COMMENT 'Alertas de qualidade herdados da Silver'
)
COMMENT 'Qual a temperatura fará amanhã? 1 linha por município, previsão mais recente para amanhã. Fonte: silver.previsao_diaria'
AS
SELECT p.cod_ibge, m.uf, m.municipio, p.data, p.temp_min_c, p.temp_max_c, p.chuva_mm,
       p.prob_chuva_pct, p.umidade_media_pct, p.vento_max_kmh, p.extraido_em AS previsao_feita_em, p.dq_alertas
FROM {S}.previsao_diaria p JOIN {S}.municipios m USING (cod_ibge)
WHERE p.data = date_add(to_date(from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo')), 1)
ORDER BY uf
""")

conferir("previsao_amanha", f"""
WITH amanha AS (SELECT date_add(to_date(from_utc_timestamp(current_timestamp(), 'America/Sao_Paulo')), 1) AS d)
SELECT 'linhas' AS medida,
       (SELECT count(*) FROM {S}.previsao_diaria, amanha WHERE data = amanha.d) AS na_silver,
       (SELECT count(*) FROM {G}.previsao_amanha) AS na_gold
UNION ALL
SELECT 'temp_max_c',
       (SELECT round(sum(temp_max_c), 3) FROM {S}.previsao_diaria, amanha WHERE data = amanha.d),
       (SELECT round(sum(temp_max_c), 3) FROM {G}.previsao_amanha)
""")

# COMMAND ----------

display(spark.table(f"{G}.previsao_amanha"))
