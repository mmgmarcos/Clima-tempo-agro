# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração: Open-Meteo → landing
# MAGIC
# MAGIC Duas séries, uma API cada, as duas sem chave:
# MAGIC
# MAGIC | Série | API | O que traz | Responde |
# MAGIC |---|---|---|---|
# MAGIC | `projecao` | `climate-api.open-meteo.com/v1/climate` | Projeção climática diária (CMIP6), 3 modelos, `inicio_projecao` a `fim_projecao` | Vai chover o suficiente para plantio? Quantos mm teremos? |
# MAGIC | `previsao` | `api.open-meteo.com/v1/forecast` | Previsão do tempo diária, 16 dias | O clima está bom para colheita? Qual a temperatura de amanhã? |
# MAGIC
# MAGIC **Landing** (um arquivo por município, gravado byte a byte, como veio):
# MAGIC
# MAGIC ```
# MAGIC /Volumes/<catalogo>/bronze/landing/projecao/uf=MT/periodo=2026-2030/cod_ibge=5107925.json
# MAGIC /Volumes/<catalogo>/bronze/landing/previsao/uf=MT/extraido_em=2026-12-06/cod_ibge=5107925.json
# MAGIC ```
# MAGIC
# MAGIC * **Projeção**: os modelos não mudam depois de publicados. Se o arquivo do período já existe e passa
# MAGIC   na conferência, não é pedido de novo. Isso poupa a cota da API, que é pesada para séries longas.
# MAGIC * **Previsão**: muda todo dia. Uma pasta por dia de extração; rodar de novo no mesmo dia sobrescreve
# MAGIC   o arquivo do dia, sem duplicar.
# MAGIC
# MAGIC **Conferência contra a API.** O Open-Meteo não informa um total como o `/count` do USGS. A conferência é
# MAGIC a contagem do que veio contra o que foi pedido: cada série diária precisa ter exatamente o número de dias
# MAGIC da janela pedida, e cada modelo pedido precisa estar na resposta. Arquivo que não confere não é gravado.

# COMMAND ----------

import json
import os
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests

dbutils.widgets.text("catalogo", "clima_agro")
dbutils.widgets.text("ufs", "MT")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])
dbutils.widgets.text("inicio_projecao", "2026-01-01")
dbutils.widgets.text("fim_projecao", "2030-12-31")

CATALOGO = dbutils.widgets.get("catalogo")
UFS      = sorted({u.strip().upper() for u in dbutils.widgets.get("ufs").split(",") if u.strip()})
EXTRAIR  = dbutils.widgets.get("extrair") == "sim"
INICIO   = date.fromisoformat(dbutils.widgets.get("inicio_projecao"))
FIM      = date.fromisoformat(dbutils.widgets.get("fim_projecao"))
assert INICIO <= FIM, "inicio_projecao depois de fim_projecao"

LANDING  = f"/Volumes/{CATALOGO}/bronze/landing"
FUSO     = "America/Sao_Paulo"
HOJE     = datetime.now(ZoneInfo(FUSO)).date()
PERIODO  = f"{INICIO.year}-{FIM.year}" if (INICIO.month, INICIO.day, FIM.month, FIM.day) == (1, 1, 12, 31) \
           else f"{INICIO.isoformat()}_{FIM.isoformat()}"

# 3 modelos: a cota gratuita do Open-Meteo não comporta os 7 (ver README, "Decisões").
MODELOS        = ["EC_Earth3P_HR", "MPI_ESM1_2_XR", "MRI_AGCM3_2_S"]
VARS_PROJECAO  = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"]
VARS_PREVISAO  = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum",
                  "precipitation_probability_max", "relative_humidity_2m_mean", "wind_speed_10m_max"]
DIAS_PREVISAO  = 16

API = {"projecao": "https://climate-api.open-meteo.com/v1/climate",
       "previsao": "https://api.open-meteo.com/v1/forecast"}

print(f"catálogo={CATALOGO}  ufs={','.join(UFS)}  extrair={EXTRAIR}  período={PERIODO}  hoje={HOJE}")

# COMMAND ----------

municipios = (spark.table(f"{CATALOGO}.silver.municipios")
                   .where(f"uf IN ({','.join(repr(u) for u in UFS)})")
                   .orderBy("uf", "cod_ibge").collect())
faltando = set(UFS) - {m.uf for m in municipios}
assert not faltando, f"UF sem município em silver.municipios: {sorted(faltando)}"
print(f"{len(municipios)} municípios")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chamada com nova tentativa
# MAGIC
# MAGIC Mesma regra da aula: 429 e 5xx tentam de novo com espera de 1, 2, 4, 8 e 16 segundos; outros 4xx falham
# MAGIC na hora. Duas exceções, lidas na mensagem do 429:
# MAGIC
# MAGIC * cota **por minuto** (`Minutely`): espera 60 s e tenta de novo. A projeção de 5 anos pesa ~130 chamadas na
# MAGIC   cota do Open-Meteo, então 4 ou 5 municípios seguidos já estouram as 600 por minuto (visto na 1ª execução);
# MAGIC * cota **horária ou diária**: esperar segundos não adianta, e o notebook falha na hora com a mensagem da API.

# COMMAND ----------

class CotaEsgotada(Exception):
    pass


def chamar(serie, params, tentativas=5):
    for i in range(tentativas):
        r = requests.get(API[serie], params=params, timeout=120)
        if r.status_code == 429:
            motivo = r.json().get("reason", "") if r.headers.get("content-type", "").startswith("application/json") else r.text
            if "Hourly" in motivo or "Daily" in motivo:
                raise CotaEsgotada(motivo)
            if "Minutely" in motivo:
                # Cada chamada de projeção pesa ~130 na cota (600 por minuto): esperar o minuto virar.
                print(f"  limite por minuto em {serie}, nova tentativa em 60s")
                time.sleep(60)
                continue
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {r.status_code} em {serie}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        r.raise_for_status()
        return r
    r.raise_for_status()

# COMMAND ----------

def params_de(serie, m):
    base = {"latitude": m.latitude, "longitude": m.longitude, "timezone": FUSO}
    if serie == "projecao":
        return {**base, "start_date": INICIO.isoformat(), "end_date": FIM.isoformat(),
                "models": ",".join(MODELOS), "daily": ",".join(VARS_PROJECAO)}
    return {**base, "forecast_days": DIAS_PREVISAO, "daily": ",".join(VARS_PREVISAO)}


def series_esperadas(serie):
    if serie == "projecao":
        return [f"{v}_{mod}" for mod in MODELOS for v in VARS_PROJECAO]
    return VARS_PREVISAO


def dias_esperados(serie):
    return (FIM - INICIO).days + 1 if serie == "projecao" else DIAS_PREVISAO


def conferir(serie, corpo):
    """Contagem do que veio contra o que foi pedido. Devolve o nº de dias ou levanta erro."""
    daily = corpo["daily"]
    esperado = dias_esperados(serie)
    recebidos = len(daily["time"])
    if recebidos != esperado:
        raise ValueError(f"pedi {esperado} dias, vieram {recebidos}")
    faltam = [s for s in series_esperadas(serie) if s not in daily]
    if faltam:
        raise ValueError(f"séries ausentes na resposta: {faltam}")
    tortas = {s: len(daily[s]) for s in series_esperadas(serie) if len(daily[s]) != esperado}
    if tortas:
        raise ValueError(f"séries com tamanho diferente de {esperado}: {tortas}")
    if serie == "previsao" and daily["time"][0] != HOJE.isoformat():
        raise ValueError(f"a previsão começa em {daily['time'][0]}, e hoje é {HOJE}")
    return recebidos


def destino(serie, m):
    pasta = f"periodo={PERIODO}" if serie == "projecao" else f"extraido_em={HOJE.isoformat()}"
    return f"{LANDING}/{serie}/uf={m.uf}/{pasta}/cod_ibge={m.cod_ibge}.json"

# COMMAND ----------

def extrair(serie, m):
    """Devolve (situação, dias). Situação: gravado | já existia."""
    caminho = destino(serie, m)
    if serie == "projecao" and os.path.exists(caminho):
        with open(caminho, "rb") as f:
            return "já existia", conferir(serie, json.loads(f.read()))

    resposta = chamar(serie, params_de(serie, m))
    dias = conferir(serie, resposta.json())          # confere ANTES de gravar
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    with open(caminho, "wb") as f:
        f.write(resposta.content)                    # byte a byte, como veio
    return "gravado", dias

# COMMAND ----------

falhas, placar = [], []
if EXTRAIR:
    print(f"{'série':<9} {'UF':<3} {'cod_ibge':<8} {'situação':<11} {'dias':>5}")
    for serie in ("projecao", "previsao"):
        for m in municipios:
            try:
                situacao, dias = extrair(serie, m)
                placar.append((serie, m.uf, dias))
                print(f"✓ {serie:<8} {m.uf:<3} {m.cod_ibge:<8} {situacao:<11} {dias:>5}")
            except CotaEsgotada as erro:
                falhas.append((serie, m.uf, f"cota da API: {erro}"))
                print(f"✗ {serie:<8} {m.uf:<3} cota da API esgotada: {erro}")
                break                                # não adianta insistir nesta série
            except Exception as erro:
                falhas.append((serie, m.uf, str(erro)))
                print(f"✗ {serie:<8} {m.uf:<3} {m.cod_ibge:<8} {erro}")
            time.sleep(0.5)                          # API pública e compartilhada
else:
    print("extrair=nao: nenhuma chamada à API; a Bronze lê o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência da landing
# MAGIC
# MAGIC Esperado: 1 arquivo de projeção por município no período, e 1 de previsão por município no dia
# MAGIC (quando `extrair=sim`). Cada arquivo é relido e conferido de novo.

# COMMAND ----------

def arquivos(serie, uf, pasta):
    caminho = f"{LANDING}/{serie}/uf={uf}/{pasta}"
    return [f for f in os.listdir(caminho) if f.endswith(".json")] if os.path.isdir(caminho) else []


linhas = []
for uf in UFS:
    esperados = sum(1 for m in municipios if m.uf == uf)
    proj = arquivos("projecao", uf, f"periodo={PERIODO}")
    prev = arquivos("previsao", uf, f"extraido_em={HOJE.isoformat()}")
    linhas.append((uf, esperados, len(proj), len(prev)))

print(f"{'UF':<3} {'municípios':>10} {'projeção':>9} {'previsão hoje':>14}")
for uf, e, p, v in linhas:
    print(f"{uf:<3} {e:>10} {p:>9} {v:>14}")
tot = [sum(x[i] for x in linhas) for i in (1, 2, 3)]
print(f"{'tot':<3} {tot[0]:>10} {tot[1]:>9} {tot[2]:>14}")
dias_total = sum(d for _, _, d in placar)
print(f"dias recebidos/conferidos nesta execução: {dias_total:,}".replace(",", "."))

if tot[1] != tot[0]:
    falhas.append(("projecao", "*", f"landing tem {tot[1]} arquivos de projeção, esperados {tot[0]}"))
if EXTRAIR and tot[2] != tot[0]:
    falhas.append(("previsao", "*", f"landing tem {tot[2]} arquivos de previsão de hoje, esperados {tot[0]}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fatias para a Bronze
# MAGIC
# MAGIC A lista `(série, UF)` vira task value. O Job lê com `{{tasks.extract.values.fatias}}` e roda o mesmo
# MAGIC notebook `02_bronze` uma vez por fatia (for each). Ninguém escolhe tabela ou pasta à mão.

# COMMAND ----------

fatias = [{"serie": s, "uf": uf} for s in ("projecao", "previsao") for uf in UFS]
dbutils.jobs.taskValues.set(key="fatias", value=fatias)
print(json.dumps(fatias))

if falhas:
    raise Exception(f"{len(falhas)} falha(s) na extração: {falhas}")
