# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: landing → tabela, uma fatia por execução
# MAGIC
# MAGIC Um notebook só para todas as fatias. A fatia é `(serie, uf)` e chega por widget. A pasta da landing,
# MAGIC o checkpoint e a tabela **saem do parâmetro**:
# MAGIC
# MAGIC | serie | uf | landing | tabela |
# MAGIC |---|---|---|---|
# MAGIC | projecao | MT | `landing/projecao/uf=MT/` | `bronze.projecao_mt_raw` |
# MAGIC | previsao | MT | `landing/previsao/uf=MT/` | `bronze.previsao_mt_raw` |
# MAGIC
# MAGIC **Grão da Bronze:** 1 linha = 1 arquivo = 1 resposta da API para 1 município. As séries diárias continuam
# MAGIC como vieram (arrays dentro de `daily`); quem abre os arrays é a Silver.
# MAGIC
# MAGIC **Idempotência:** Auto Loader com checkpoint por fatia. A segunda execução sobre a mesma landing grava 0 linhas.

# COMMAND ----------

import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "clima_agro")
dbutils.widgets.dropdown("serie", "projecao", ["projecao", "previsao"])
dbutils.widgets.text("uf", "MT")

CATALOGO = dbutils.widgets.get("catalogo")
SERIE    = dbutils.widgets.get("serie")
UF       = dbutils.widgets.get("uf").strip().upper()
assert SERIE in ("projecao", "previsao"), f"série desconhecida: {SERIE}"
assert re.fullmatch(r"[A-Z]{2}", UF), f"UF inválida: {UF}"

LANDING   = f"/Volumes/{CATALOGO}/bronze/landing/{SERIE}/uf={UF}/"
CKPT      = f"/Volumes/{CATALOGO}/bronze/checkpoints/{SERIE}/uf={UF}"
TABELA    = f"{CATALOGO}.bronze.{SERIE}_{UF.lower()}_raw"
PARTICAO  = "periodo" if SERIE == "projecao" else "extraido_em"

print(f"landing: {LANDING}\ncheckpoint: {CKPT}\ntabela: {TABELA}")

# COMMAND ----------

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

consulta = (
    spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")                        # 1 arquivo = 1 objeto JSON
        .option("cloudFiles.inferColumnTypes", "true")      # array continua array, número continua número
        .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
        .option("cloudFiles.partitionColumns", PARTICAO)    # pasta periodo=... / extraido_em=... vira coluna
        .load(LANDING)
        .withColumn("uf", F.lit(UF))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modification_time", F.col("_metadata.file_modification_time"))
    .writeStream
        .option("checkpointLocation", CKPT)
        .trigger(availableNow=True)                         # processa o que há e para
        .toTable(TABELA)
)
consulta.awaitTermination()

spark.sql(f"COMMENT ON TABLE {TABELA} IS 'Bronze {SERIE}/{UF}: 1 linha por resposta da Open-Meteo (1 município, 1 arquivo da landing). Espelho fiel.'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Placar e conferência
# MAGIC
# MAGIC * linhas nesta execução (2ª execução: 0)
# MAGIC * cada linha precisa ter o mesmo número de dias em `daily.time` que o arquivo tinha na landing
# MAGIC   (a extração já conferiu contra a API; aqui conferimos que nada se perdeu na carga)

# COMMAND ----------

t = spark.table(TABELA)
r = t.agg(F.count("*").alias("linhas"), F.sum(F.size("daily.time")).alias("dias")).first()
arquivos_na_landing = len([f for pasta in dbutils.fs.ls(LANDING) if pasta.isDir()
                           for f in dbutils.fs.ls(pasta.path) if f.name.endswith(".json")])

print(TABELA)
print(f"  nesta execução:      {r.linhas - antes} linhas")
print(f"  total na tabela:     {r.linhas} linhas")
print(f"  arquivos na landing: {arquivos_na_landing}")
print(f"  dias (daily.time):   {r.dias:,}".replace(",", "."))

assert r.linhas == arquivos_na_landing, \
    f"a Bronze tem {r.linhas} linhas e a landing {arquivos_na_landing} arquivos"
dup = t.groupBy("_source_file").count().where("count > 1").count()
assert dup == 0, f"{dup} arquivo(s) carregado(s) mais de uma vez"

# COMMAND ----------

display(t.select(PARTICAO, "uf", F.regexp_extract("_source_file", r"cod_ibge=(\d+)", 1).alias("cod_ibge"),
                 F.size("daily.time").alias("dias"), "latitude", "longitude", "_ingested_at")
         .orderBy(PARTICAO, "cod_ibge"))

# COMMAND ----------

# Recomeço (não rodar sem necessidade):
# spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# dbutils.fs.rm(CKPT, recurse=True)
