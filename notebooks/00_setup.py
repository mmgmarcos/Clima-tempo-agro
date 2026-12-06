# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup: catálogo, schemas, volumes e a dimensão de municípios
# MAGIC
# MAGIC Tudo aqui é idempotente (`IF NOT EXISTS` e `MERGE`): rodar de novo não muda nada.
# MAGIC
# MAGIC | Objeto | Para quê |
# MAGIC |---|---|
# MAGIC | `<catalogo>` | Catálogo próprio do projeto no Unity Catalog |
# MAGIC | `bronze`, `silver`, `gold` | As três camadas |
# MAGIC | `bronze.landing` (volume) | Arquivos da API, como vieram |
# MAGIC | `bronze.checkpoints` (volume) | Estado do Auto Loader, um por fatia |
# MAGIC | `silver.municipios` | Os 27 municípios-polo (1 por UF), lidos de `config/municipios.csv` |

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima_agro")
CATALOGO = dbutils.widgets.get("catalogo")
assert CATALOGO.replace("_", "").isalnum(), f"nome de catálogo inválido: {CATALOGO}"
print(f"catálogo: {CATALOGO}")

# COMMAND ----------

# CREATE CATALOG roda sozinho, antes do resto (lição da aula 1).
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO} COMMENT 'Lakehouse de clima para o agro: Open-Meteo da API à Gold'")

for schema, comentario in [
    ("bronze", "Espelho fiel das respostas da API, uma tabela por série e UF"),
    ("silver", "Dado tipado, com grão definido, MERGE por chave e regras de qualidade"),
    ("gold",   "Uma tabela por pergunta de negócio do agro"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing COMMENT 'Respostas da API gravadas byte a byte'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints COMMENT 'Checkpoints do Auto Loader'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensão de municípios
# MAGIC
# MAGIC Chave: `cod_ibge` (código oficial do IBGE, estável). As coordenadas são do centro urbano;
# MAGIC a API devolve o ponto da grade do modelo mais próximo, que a Silver guarda à parte.

# COMMAND ----------

import os
import pandas as pd

CSV = os.path.abspath(os.path.join(os.getcwd(), "..", "config", "municipios.csv"))
pdf = pd.read_csv(CSV, dtype={"uf": str, "cod_ibge": "int32", "municipio": str})
assert pdf["cod_ibge"].is_unique, "cod_ibge repetido no CSV"
assert pdf["uf"].is_unique, "o desenho prevê 1 município-polo por UF"
print(f"{len(pdf)} municípios em {CSV}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.silver.municipios (
  cod_ibge  INT    NOT NULL COMMENT 'Código do município no IBGE. Chave',
  uf        STRING NOT NULL COMMENT 'Sigla da UF. É a fatia da Bronze',
  municipio STRING NOT NULL COMMENT 'Nome oficial no IBGE',
  latitude  DOUBLE NOT NULL COMMENT 'Latitude do centro urbano, em graus decimais',
  longitude DOUBLE NOT NULL COMMENT 'Longitude do centro urbano, em graus decimais',
  CONSTRAINT municipios_pk PRIMARY KEY (cod_ibge)
) COMMENT 'Municípios-polo agrícolas, 1 por UF. Fonte: config/municipios.csv no repositório'
""")

spark.createDataFrame(pdf).createOrReplaceTempView("municipios_csv")
r = spark.sql(f"""
MERGE INTO {CATALOGO}.silver.municipios AS t
USING (SELECT CAST(cod_ibge AS INT) cod_ibge, uf, municipio,
              CAST(latitude AS DOUBLE) latitude, CAST(longitude AS DOUBLE) longitude
       FROM municipios_csv) AS s
ON t.cod_ibge = s.cod_ibge
WHEN MATCHED AND (t.uf <> s.uf OR t.municipio <> s.municipio
                  OR t.latitude <> s.latitude OR t.longitude <> s.longitude) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").first()
print(f"municípios: inseridos={r.num_inserted_rows}  atualizados={r.num_updated_rows}")
