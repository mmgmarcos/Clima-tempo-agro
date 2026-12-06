# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: previsão do tempo diária
# MAGIC
# MAGIC **Entrada:** `bronze.previsao_<uf>_raw` (1 linha = 1 município num dia de extração, 16 dias de previsão em arrays).
# MAGIC
# MAGIC **Saída:** `silver.previsao_diaria`.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Grão** | 1 linha por município e dia previsto, na previsão mais recente |
# MAGIC | **Chave** | `(cod_ibge, data)` |
# MAGIC | **Versão** | `extraido_em`: quando o arquivo foi gravado na landing. A previsão de um dia é revista a cada extração; a mais nova vence |
# MAGIC | **MERGE** | insere chave nova; atualiza só se `s.extraido_em > t.extraido_em`; não apaga |
# MAGIC
# MAGIC Dias que já passaram ficam na Silver com a última previsão feita para eles (antecedência 0 ou 1 dia),
# MAGIC o que permite somar a chuva dos últimos dias nas regras de plantio.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "clima_agro")
dbutils.widgets.text("ufs", "MT")

CATALOGO = dbutils.widgets.get("catalogo")
UFS      = sorted({u.strip().upper() for u in dbutils.widgets.get("ufs").split(",") if u.strip()})
SILVER   = f"{CATALOGO}.silver.previsao_diaria"

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  cod_ibge              INT        NOT NULL COMMENT 'Município (IBGE). Liga com silver.municipios',
  uf                    STRING     NOT NULL COMMENT 'Sigla da UF: a fatia de onde a linha veio',
  data                  DATE       NOT NULL COMMENT 'Dia previsto, no fuso America/Sao_Paulo',
  temp_max_c            DOUBLE              COMMENT 'Temperatura máxima a 2 m, em °C',
  temp_min_c            DOUBLE              COMMENT 'Temperatura mínima a 2 m, em °C',
  chuva_mm              DOUBLE              COMMENT 'Precipitação prevista no dia, em mm. Nunca negativa (regra R3)',
  prob_chuva_pct        DOUBLE              COMMENT 'Probabilidade máxima de chuva no dia, em %',
  umidade_media_pct     DOUBLE              COMMENT 'Umidade relativa média do ar a 2 m, em %',
  vento_max_kmh         DOUBLE              COMMENT 'Velocidade máxima do vento a 10 m, em km/h',
  data_extracao         DATE       NOT NULL COMMENT 'Dia (America/Sao_Paulo) em que a previsão foi extraída: pasta extraido_em= da landing',
  antecedencia_dias     INT        NOT NULL COMMENT 'data - data_extracao: 0 = previsão feita no próprio dia',
  dq_alertas            ARRAY<STRING>       COMMENT 'Regras de qualidade que marcaram a linha (vazio = nenhuma). Ver notebook',
  extraido_em           TIMESTAMP  NOT NULL COMMENT 'Quando o arquivo foi gravado na landing (UTC). É a versão do MERGE',
  _arquivo_origem       STRING     NOT NULL COMMENT 'Arquivo da landing de onde a versão atual veio',
  _atualizado_na_silver TIMESTAMP  NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT previsao_diaria_pk PRIMARY KEY (cod_ibge, data)
)
COMMENT 'Previsão do tempo diária (Open-Meteo Forecast API): 1 linha por município e dia, na previsão mais recente'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
COLUNAS = spark.table(SILVER).columns

# COMMAND ----------

tabelas = [f"{CATALOGO}.bronze.previsao_{uf.lower()}_raw" for uf in UFS]
faltam  = [t for t in tabelas if not spark.catalog.tableExists(t)]
assert not faltam, f"Bronze ausente para: {faltam}"

bronze = None
for t in tabelas:
    df = spark.table(t).select("uf", F.col("extraido_em").cast("string").alias("pasta_extracao"),
                               "daily", "_source_file", "_file_modification_time")
    bronze = df if bronze is None else bronze.unionByName(df)

eventos = (bronze.select("*", F.posexplode("daily.time").alias("i", "dia"))
    .select(
        F.regexp_extract("_source_file", r"cod_ibge=(\d+)\.json", 1).cast("int").alias("cod_ibge"),
        "uf",
        F.to_date("dia").alias("data"),
        F.col("daily.temperature_2m_max")[F.col("i")].cast("double").alias("temp_max_c"),
        F.col("daily.temperature_2m_min")[F.col("i")].cast("double").alias("temp_min_c"),
        F.col("daily.precipitation_sum")[F.col("i")].cast("double").alias("chuva_mm"),
        F.col("daily.precipitation_probability_max")[F.col("i")].cast("double").alias("prob_chuva_pct"),
        F.col("daily.relative_humidity_2m_mean")[F.col("i")].cast("double").alias("umidade_media_pct"),
        F.col("daily.wind_speed_10m_max")[F.col("i")].cast("double").alias("vento_max_kmh"),
        F.to_date("pasta_extracao").alias("data_extracao"),
        F.col("_file_modification_time").alias("extraido_em"),
        F.col("_source_file").alias("_arquivo_origem"),
    )
    .withColumn("antecedencia_dias", F.datediff("data", "data_extracao")))

linhas_bronze = bronze.count()
dias_bronze   = bronze.agg(F.sum(F.size("daily.time"))).first()[0]
linhas_grao   = eventos.count()
print(f"Bronze: {linhas_bronze} linhas (arquivos), {dias_bronze:,} dias".replace(",", "."))
print(f"No grão (antes de deduplicar): {linhas_grao:,}".replace(",", "."))
assert linhas_grao == dias_bronze

# COMMAND ----------

# MAGIC %md
# MAGIC ## Olhar o dado antes de escrever as regras

# COMMAND ----------

display(eventos.agg(
    F.count("*").alias("linhas"),
    F.count_if(F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull() | F.col("chuva_mm").isNull()
               | F.col("prob_chuva_pct").isNull() | F.col("umidade_media_pct").isNull()).alias("com_nulo"),
    F.min("temp_min_c"), F.max("temp_max_c"),
    F.count_if(F.col("temp_max_c") < F.col("temp_min_c")).alias("max_menor_que_min"),
    F.min("chuva_mm"), F.max("chuva_mm"),
    F.min("prob_chuva_pct"), F.max("prob_chuva_pct"),
    F.min("umidade_media_pct"), F.max("umidade_media_pct"),
    F.min("vento_max_kmh"), F.max("vento_max_kmh"),
    F.min("antecedencia_dias"), F.max("antecedencia_dias"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escopo
# MAGIC
# MAGIC Entra: todo dia previsto dos municípios de `silver.municipios`. Nada é filtrado por valor aqui.

# COMMAND ----------

municipios = spark.table(f"{CATALOGO}.silver.municipios").select("cod_ibge")
no_escopo  = eventos.join(municipios, "cod_ibge", "left_semi")
print(f"no grão:   {linhas_grao:>7,}".replace(",", "."))
print(f"no escopo: {no_escopo.count():>7,}  (fora da dimensão: {linhas_grao - no_escopo.count()})".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regras de qualidade
# MAGIC
# MAGIC | # | Regra | Por quê | Decisão |
# MAGIC |---|---|---|---|
# MAGIC | R1 | Chave `(cod_ibge, data)` sem nulo e sem repetição, na Silver final | Sem isso o MERGE e a Gold mentem | **Falha o Job** |
# MAGIC | R2 | `data >= data_extracao` (antecedência ≥ 0) | Previsão para um dia anterior à extração é impossível: o arquivo está errado | **Sai da Silver** (contada) |
# MAGIC | R3 | `chuva_mm >= 0` | Chuva negativa não existe | **Sai da Silver** (contada) |
# MAGIC | R4 | `temp_max_c >= temp_min_c` | Máxima menor que mínima indica dado trocado | **Marca** `temp_invertida` |
# MAGIC | R5 | Probabilidade e umidade entre 0 e 100 % | São percentuais | **Marca** `percentual_invalido` |
# MAGIC | R6 | Nenhuma medida usada pela Gold nula | Medida nula não entra nas regras de colheita | **Marca** `medida_nula` |

# COMMAND ----------

regras_sai = {
    "R2_antecedencia_negativa": F.col("antecedencia_dias") < 0,
    "R3_chuva_negativa":        F.col("chuva_mm") < 0,
}
regras_marca = {
    "temp_invertida":      F.col("temp_max_c") < F.col("temp_min_c"),
    "percentual_invalido": (~F.col("prob_chuva_pct").between(0, 100)) | (~F.col("umidade_media_pct").between(0, 100)),
    "medida_nula":         F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull() | F.col("chuva_mm").isNull()
                           | F.col("prob_chuva_pct").isNull() | F.col("umidade_media_pct").isNull(),
}

contagens = no_escopo.agg(
    *[F.count_if(F.coalesce(c, F.lit(False))).alias(f"sai_{n}") for n, c in regras_sai.items()],
    *[F.count_if(F.coalesce(c, F.lit(False))).alias(f"marca_{n}") for n, c in regras_marca.items()],
).first().asDict()
for k, v in contagens.items():
    print(f"  {k:<32} {v:>6,}".replace(",", "."))

sai = F.lit(False)
for c in regras_sai.values():
    sai = sai | F.coalesce(c, F.lit(False))

origem = (no_escopo.where(~sai)
          .withColumn("dq_alertas", F.filter(
              F.array(*[F.when(F.coalesce(c, F.lit(False)), F.lit(n)) for n, c in regras_marca.items()]),
              lambda x: x.isNotNull()))
          .withColumn("_atualizado_na_silver", F.current_timestamp()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Uma linha por chave (a previsão mais nova), depois o MERGE

# COMMAND ----------

mais_nova = Window.partitionBy("cod_ibge", "data") \
                  .orderBy(F.col("extraido_em").desc(), F.col("_arquivo_origem").desc())
origem = (origem.withColumn("_ordem", F.row_number().over(mais_nova))
                .where("_ordem = 1").drop("_ordem")
                .select(*COLUNAS))
print(f"origem do MERGE (1 por chave): {origem.count():,}".replace(",", "."))


def merge(df):
    df.createOrReplaceTempView("origem")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.cod_ibge = s.cod_ibge AND t.data = s.data
        WHEN MATCHED AND s.extraido_em > t.extraido_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first().asDict()


m1 = merge(origem)
print(f"1º MERGE: {m1}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prova da idempotência: o 2º MERGE mexe em 0 linhas

# COMMAND ----------

m2 = merge(origem)
print(f"2º MERGE: {m2}")
assert m2["num_affected_rows"] == 0, f"o 2º MERGE mexeu em {m2['num_affected_rows']} linhas"

# COMMAND ----------

s = spark.table(SILVER).where(F.col("uf").isin(UFS))
r1 = s.agg(
    F.count("*").alias("linhas"),
    F.count_if(F.col("cod_ibge").isNull() | F.col("data").isNull()).alias("chave_nula"),
    (F.count("*") - F.countDistinct("cod_ibge", "data")).alias("chave_repetida"),
    F.count_if(F.size("dq_alertas") > 0).alias("linhas_marcadas"),
).first()
print(f"Silver ({','.join(UFS)}): {r1.linhas:,} linhas · marcadas {r1.linhas_marcadas:,}".replace(",", "."))
if r1.chave_nula or r1.chave_repetida:
    raise Exception(f"R1: chave nula={r1.chave_nula}, repetida={r1.chave_repetida}")
print("R1: chave sem nulo e sem repetição")
