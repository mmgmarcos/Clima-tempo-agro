# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: projeção climática diária
# MAGIC
# MAGIC **Entrada:** `bronze.projecao_<uf>_raw` das UFs do parâmetro `ufs` (1 linha = 1 município, séries em arrays).
# MAGIC
# MAGIC **Saída:** `silver.projecao_diaria`.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Grão** | 1 linha por município, modelo climático e dia |
# MAGIC | **Chave** | `(cod_ibge, modelo, data)` |
# MAGIC | **Versão** | `extraido_em`: quando o arquivo foi gravado na landing. A API não tem campo de atualização; o arquivo mais novo vence |
# MAGIC | **MERGE** | insere chave nova; atualiza só se `s.extraido_em > t.extraido_em`; não apaga |
# MAGIC
# MAGIC Os modelos **não** são escritos à mão aqui: saem dos nomes das séries que vieram na Bronze
# MAGIC (`temperature_2m_max_<MODELO>`). Se a extração mudar de modelos, a Silver acompanha.

# COMMAND ----------

import re
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "clima_agro")
dbutils.widgets.text("ufs", "MT")
dbutils.widgets.text("inicio_projecao", "2026-01-01")
dbutils.widgets.text("fim_projecao", "2030-12-31")

CATALOGO = dbutils.widgets.get("catalogo")
UFS      = sorted({u.strip().upper() for u in dbutils.widgets.get("ufs").split(",") if u.strip()})
INICIO   = date.fromisoformat(dbutils.widgets.get("inicio_projecao"))
FIM      = date.fromisoformat(dbutils.widgets.get("fim_projecao"))
SILVER   = f"{CATALOGO}.silver.projecao_diaria"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contrato da tabela

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  cod_ibge              INT        NOT NULL COMMENT 'Município (IBGE). Liga com silver.municipios',
  uf                    STRING     NOT NULL COMMENT 'Sigla da UF: a fatia de onde a linha veio',
  modelo                STRING     NOT NULL COMMENT 'Modelo climático CMIP6 (HighResMIP) que gerou a projeção',
  data                  DATE       NOT NULL COMMENT 'Dia projetado, no fuso America/Sao_Paulo',
  temp_max_c            DOUBLE              COMMENT 'Temperatura máxima a 2 m, em °C',
  temp_min_c            DOUBLE              COMMENT 'Temperatura mínima a 2 m, em °C',
  chuva_mm              DOUBLE              COMMENT 'Precipitação do dia, em mm. Nunca negativa (regra R3)',
  latitude_grade        DOUBLE              COMMENT 'Latitude do ponto de grade do modelo usado pela API (≠ centro urbano)',
  longitude_grade       DOUBLE              COMMENT 'Longitude do ponto de grade do modelo usado pela API',
  elevacao_m            DOUBLE              COMMENT 'Elevação usada pela API para o ponto, em metros',
  dq_alertas            ARRAY<STRING>       COMMENT 'Regras de qualidade que marcaram a linha (vazio = nenhuma). Ver notebook',
  extraido_em           TIMESTAMP  NOT NULL COMMENT 'Quando o arquivo foi gravado na landing (UTC). É a versão do MERGE',
  _arquivo_origem       STRING     NOT NULL COMMENT 'Arquivo da landing de onde a versão atual veio',
  _atualizado_na_silver TIMESTAMP  NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT projecao_diaria_pk PRIMARY KEY (cod_ibge, modelo, data)
)
COMMENT 'Projeção climática diária (Open-Meteo Climate API, CMIP6): 1 linha por município, modelo e dia, na versão mais nova'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
COLUNAS = spark.table(SILVER).columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## Da Bronze ao grão
# MAGIC
# MAGIC Uma linha da Bronze tem `daily.time` (N dias) e uma série por variável e modelo. Para cada modelo, o
# MAGIC `posexplode` de `daily.time` dá o dia e a posição; a posição pega o valor de cada série. Resultado:
# MAGIC N dias × modelos linhas por município.

# COMMAND ----------

tabelas = [f"{CATALOGO}.bronze.projecao_{uf.lower()}_raw" for uf in UFS]
faltam  = [t for t in tabelas if not spark.catalog.tableExists(t)]
assert not faltam, f"Bronze ausente para: {faltam}"

bronze = None
for t in tabelas:
    df = spark.table(t).select("uf", "latitude", "longitude", "elevation", "daily",
                               "_source_file", "_file_modification_time")
    bronze = df if bronze is None else bronze.unionByName(df)

campos  = [f.name for f in bronze.schema["daily"].dataType.fields]
MODELOS = sorted(c[len("temperature_2m_max_"):] for c in campos if c.startswith("temperature_2m_max_"))
print(f"modelos na Bronze: {MODELOS}")

partes = []
for m in MODELOS:
    partes.append(
        bronze.select("*", F.posexplode("daily.time").alias("i", "dia"))
              .select(
                  F.regexp_extract("_source_file", r"cod_ibge=(\d+)\.json", 1).cast("int").alias("cod_ibge"),
                  "uf",
                  F.lit(m).alias("modelo"),
                  F.to_date("dia").alias("data"),
                  F.col(f"daily.temperature_2m_max_{m}")[F.col("i")].cast("double").alias("temp_max_c"),
                  F.col(f"daily.temperature_2m_min_{m}")[F.col("i")].cast("double").alias("temp_min_c"),
                  F.col(f"daily.precipitation_sum_{m}")[F.col("i")].cast("double").alias("chuva_mm"),
                  F.col("latitude").cast("double").alias("latitude_grade"),
                  F.col("longitude").cast("double").alias("longitude_grade"),
                  F.col("elevation").cast("double").alias("elevacao_m"),
                  F.col("_file_modification_time").alias("extraido_em"),
                  F.col("_source_file").alias("_arquivo_origem"),
              )
    )
eventos = partes[0]
for p in partes[1:]:
    eventos = eventos.unionByName(p)

linhas_bronze = bronze.count()
linhas_grao   = eventos.count()
dias_bronze   = bronze.agg(F.sum(F.size("daily.time"))).first()[0]
print(f"Bronze: {linhas_bronze} linhas (arquivos), {dias_bronze:,} dias".replace(",", "."))
print(f"No grão: {linhas_grao:,} linhas = {dias_bronze:,} dias × {len(MODELOS)} modelos".replace(",", "."))
assert linhas_grao == dias_bronze * len(MODELOS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Olhar o dado antes de escrever as regras
# MAGIC
# MAGIC As regras abaixo saíram deste perfil, não de palpite.

# COMMAND ----------

display(eventos.groupBy("modelo").agg(
    F.count("*").alias("linhas"),
    F.count_if(F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull() | F.col("chuva_mm").isNull()).alias("com_nulo"),
    F.min("temp_min_c").alias("temp_min_menor"), F.max("temp_max_c").alias("temp_max_maior"),
    F.count_if(F.col("temp_max_c") < F.col("temp_min_c")).alias("max_menor_que_min"),
    F.min("chuva_mm").alias("chuva_menor"), F.expr("percentile(chuva_mm, 0.99)").alias("chuva_p99"),
    F.max("chuva_mm").alias("chuva_maior"),
    F.min("data").alias("primeiro_dia"), F.max("data").alias("ultimo_dia"),
).orderBy("modelo"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escopo
# MAGIC
# MAGIC Entra na Silver: todo dia entre `inicio_projecao` e `fim_projecao`, dos municípios de `silver.municipios`,
# MAGIC de todos os modelos que vieram. Nada é filtrado por valor aqui; valor estranho é assunto das regras de
# MAGIC qualidade. As contagens de cada corte são impressas abaixo.

# COMMAND ----------

municipios = spark.table(f"{CATALOGO}.silver.municipios").select("cod_ibge")
no_periodo = eventos.where(F.col("data").between(F.lit(INICIO), F.lit(FIM)))
no_escopo  = no_periodo.join(municipios, "cod_ibge", "left_semi")
fora_periodo   = linhas_grao - no_periodo.count()
fora_municipio = no_periodo.count() - no_escopo.count()
print(f"no grão:                    {linhas_grao:>9,}".replace(",", "."))
print(f"  fora do período:          {fora_periodo:>9,}".replace(",", "."))
print(f"  município fora da dimensão:{fora_municipio:>8,}".replace(",", "."))
print(f"no escopo:                  {no_escopo.count():>9,}".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regras de qualidade
# MAGIC
# MAGIC | # | Regra | Por quê | Decisão |
# MAGIC |---|---|---|---|
# MAGIC | R1 | Chave `(cod_ibge, modelo, data)` sem nulo e sem repetição, na Silver final | Sem isso o MERGE e a Gold mentem | **Falha o Job** |
# MAGIC | R2 | Série completa: cada município × modelo tem exatamente os dias do período | Uma série furada distorce acumulados de chuva | **Falha o Job** |
# MAGIC | R3 | `chuva_mm >= 0` | Chuva negativa não existe; não há o que corrigir | **Sai da Silver** (contada) |
# MAGIC | R4 | `temp_max_c >= temp_min_c` | Os modelos calculam máx. e mín. separadamente; pode inverter por arredondamento | **Marca** `temp_invertida` |
# MAGIC | R5 | Temperaturas entre -10 °C e 50 °C, chuva até 300 mm/dia | Faixa plausível para o Brasil; fora disso é suspeito, mas pode ser evento extremo real | **Marca** `fora_da_faixa` |
# MAGIC | R6 | Nenhuma medida nula | Medida nula não entra em soma nem média | **Marca** `medida_nula` |

# COMMAND ----------

regras_marca = {
    "temp_invertida": F.col("temp_max_c") < F.col("temp_min_c"),
    "fora_da_faixa":  (~F.col("temp_max_c").between(-10, 50)) | (~F.col("temp_min_c").between(-10, 50))
                      | (F.col("chuva_mm") > 300),
    "medida_nula":    F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull() | F.col("chuva_mm").isNull(),
}
regra_sai = F.col("chuva_mm") < 0

contagens = no_escopo.agg(
    F.count_if(regra_sai).alias("R3_chuva_negativa_sai"),
    *[F.count_if(F.coalesce(c, F.lit(False))).alias(f"marca_{n}") for n, c in regras_marca.items()],
).first().asDict()
for k, v in contagens.items():
    print(f"  {k:<26} {v:>8,}".replace(",", "."))

origem = (no_escopo.where(~regra_sai | F.col("chuva_mm").isNull())
          .withColumn("dq_alertas", F.filter(
              F.array(*[F.when(F.coalesce(c, F.lit(False)), F.lit(n)) for n, c in regras_marca.items()]),
              lambda x: x.isNotNull()))
          .withColumn("_atualizado_na_silver", F.current_timestamp()))

# R2: série completa por município × modelo
esperado = (FIM - INICIO).days + 1
furos = (no_escopo.groupBy("cod_ibge", "modelo").agg(F.countDistinct("data").alias("dias"))
         .where(F.col("dias") != esperado))
n_furos = furos.count()
if n_furos:
    display(furos)
    raise Exception(f"R2: {n_furos} série(s) município×modelo sem os {esperado} dias do período")
print(f"R2: todas as séries com {esperado} dias")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Uma linha por chave, depois o MERGE
# MAGIC
# MAGIC Se a mesma chave vier de dois arquivos (uma reextração), fica a versão mais nova. Sem isso o MERGE falharia
# MAGIC com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`.

# COMMAND ----------

mais_nova = Window.partitionBy("cod_ibge", "modelo", "data") \
                  .orderBy(F.col("extraido_em").desc(), F.col("_arquivo_origem").desc())
origem = (origem.withColumn("_ordem", F.row_number().over(mais_nova))
                .where("_ordem = 1").drop("_ordem")
                .select(*COLUNAS))


def merge(df):
    df.createOrReplaceTempView("origem")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.cod_ibge = s.cod_ibge AND t.modelo = s.modelo AND t.data = s.data
        WHEN MATCHED AND s.extraido_em > t.extraido_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first().asDict()


m1 = merge(origem)
print(f"1º MERGE: {m1}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prova da idempotência: o 2º MERGE, com a mesma origem, mexe em 0 linhas
# MAGIC
# MAGIC Depois do 1º MERGE, toda chave da origem existe na Silver com o mesmo `extraido_em`. Logo não há
# MAGIC `NOT MATCHED` (insert) e `s.extraido_em > t.extraido_em` é falso (update). Não há cláusula de delete.

# COMMAND ----------

m2 = merge(origem)
print(f"2º MERGE: {m2}")
assert m2["num_affected_rows"] == 0, f"o 2º MERGE mexeu em {m2['num_affected_rows']} linhas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## R1 na Silver final

# COMMAND ----------

s = spark.table(SILVER).where(F.col("uf").isin(UFS))
r1 = s.agg(
    F.count("*").alias("linhas"),
    F.count_if(F.col("cod_ibge").isNull() | F.col("modelo").isNull() | F.col("data").isNull()).alias("chave_nula"),
    (F.count("*") - F.countDistinct("cod_ibge", "modelo", "data")).alias("chave_repetida"),
    F.count_if(F.size("dq_alertas") > 0).alias("linhas_marcadas"),
).first()
print(f"Silver ({','.join(UFS)}): {r1.linhas:,} linhas · marcadas {r1.linhas_marcadas:,}".replace(",", "."))
if r1.chave_nula or r1.chave_repetida:
    raise Exception(f"R1: chave nula={r1.chave_nula}, repetida={r1.chave_repetida}")
print("R1: chave sem nulo e sem repetição")
