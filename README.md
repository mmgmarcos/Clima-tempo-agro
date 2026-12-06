# Clima-tempo-agro

Lakehouse de clima para o agro no **Databricks Free Edition**: dados da API **Open-Meteo**, da landing à Gold,
nas camadas bronze, silver e gold. O pipeline é um Job parametrizável descrito num `databricks.yml`.

## As perguntas

| Pergunta | Tabela Gold | Fonte |
|---|---|---|
| Vai chover o suficiente para plantio? | `gold.plantio_mensal_projetado` (meses) e `gold.condicoes_proximos_dias.apto_plantio` (próximos dias) | projeção climática e previsão |
| Quantos milímetros de chuva teremos? | `gold.chuva_mensal_projetada` | projeção climática |
| O clima está bom para colheita? | `gold.condicoes_proximos_dias.bom_para_colheita` | previsão do tempo |
| Qual a temperatura fará amanhã? | `gold.previsao_amanha` | previsão do tempo |

## A API

As duas APIs do Open-Meteo dispensam chave e devolvem JSON.

| Série | Endpoint | O que traz |
|---|---|---|
| `projecao` | `https://climate-api.open-meteo.com/v1/climate` | Projeção climática diária (CMIP6 HighResMIP): temperaturas máxima e mínima e chuva, de 3 modelos, de 2026 a 2030 |
| `previsao` | `https://api.open-meteo.com/v1/forecast` | Previsão do tempo diária para 16 dias: temperaturas, chuva, probabilidade de chuva, umidade e vento |

**Por que duas.** A projeção climática mostra o clima esperado de cada mês, mas não é previsão do tempo.
Ela não serve para responder qual será a temperatura de amanhã. Para isso usamos a Forecast API.

**Volume.** São 27 municípios × 1.826 dias × 3 modelos = 147.906 linhas de projeção, mais 432 linhas de
previsão por dia de extração. Isso cabe com folga na cota do Free Edition.

**Antes do Open-Meteo.** Testamos primeiro a API da Agrolink e a ClimAPI da Embrapa. As duas exigem credencial
contratada, e não conseguimos uma credencial válida.

## O desenho

```
Open-Meteo ──► landing (volume) ──► bronze (1 tabela por série×UF) ──► silver ──► gold
              arquivo como veio     Auto Loader, 1 linha/arquivo      MERGE      CREATE OR REPLACE
```

| Camada | Objeto | Grão | Chave | Notebook |
|---|---|---|---|---|
| — | catálogo `clima_agro`, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` | — | — | `00_setup` |
| dimensão | `silver.municipios` | 1 município-polo por UF (27) | `cod_ibge` | `00_setup` |
| landing | `/Volumes/clima_agro/bronze/landing/{serie}/uf={UF}/...` | 1 arquivo por município (e por dia, na previsão) | caminho | `01_extract` |
| bronze | `bronze.{serie}_{uf}_raw` (54 tabelas) | 1 linha = 1 arquivo = 1 resposta da API | `_source_file` | `02_bronze` |
| silver | `silver.projecao_diaria` | município × modelo × dia | `(cod_ibge, modelo, data)` | `03_silver_projecao` |
| silver | `silver.previsao_diaria` | município × dia, na previsão mais recente | `(cod_ibge, data)` | `03_silver_previsao` |
| gold | `chuva_mensal_projetada`, `plantio_mensal_projetado` | município × ano × mês | — | `04_gold` |
| gold | `condicoes_proximos_dias` | município × dia, de hoje em diante | — | `04_gold` |
| gold | `previsao_amanha` | município | — | `04_gold` |

### Landing

```
landing/projecao/uf=MT/periodo=2026-2030/cod_ibge=5107925.json
landing/previsao/uf=MT/extraido_em=2026-12-06/cod_ibge=5107925.json
```

* Cada arquivo é a resposta da API **gravada byte a byte**, como veio.
* **A conferência é feita contra a API.** O Open-Meteo não informa um total, como o `/count` do USGS. Por isso
  conferimos a contagem do que veio contra o que foi pedido: cada série diária precisa ter exatamente os dias
  da janela, todas as séries pedidas precisam estar presentes e a previsão precisa começar hoje. Um arquivo
  que não confere não é gravado.
* **Idempotência.** A projeção não muda depois de publicada: se o arquivo do período já existe e passa na
  conferência, não é pedido de novo. A previsão tem uma pasta por dia, e rodar de novo no mesmo dia sobrescreve
  o arquivo do dia.

### Bronze parametrizada

Um único notebook, `02_bronze`, recebe a fatia `(serie, uf)` por widget. A pasta da landing, o checkpoint e a
tabela saem do parâmetro. Ninguém escolhe a tabela à mão. O Auto Loader tem um checkpoint por fatia, então a
segunda execução grava 0 linhas.

## Decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| **Fatia** | `(serie, UF)` | É o jeito natural de fatiar a pergunta (onde?). Cabe crescer: mais municípios por UF entram na mesma fatia. |
| **Municípios** | 27 municípios-polo agrícolas, 1 por UF (`config/municipios.csv`, com o código do IBGE conferido na API do IBGE) | O país inteiro (5.570 municípios) estoura a cota da API e o "milhares, não milhões" do Free Edition. |
| **Grão da Silver** | projeção: município × modelo × dia; previsão: município × dia | É o menor nível que a API entrega. A Gold agrega a partir dele. |
| **Chave** | `(cod_ibge, modelo, data)` e `(cod_ibge, data)` | O código do IBGE é estável e oficial. As coordenadas não servem de chave, porque a API devolve o ponto da grade mais próximo. |
| **Versão** | `extraido_em` = horário em que o arquivo foi gravado na landing (`_metadata.file_modification_time`) | A API **não tem campo de última atualização**. Na previsão, a de um mesmo dia é revisada a cada extração, e a mais nova vence. Na projeção, a versão só muda se o arquivo for extraído de novo. |
| **MERGE** | `WHEN MATCHED AND s.extraido_em > t.extraido_em THEN UPDATE`, `WHEN NOT MATCHED THEN INSERT`, sem delete | O 2º MERGE com a mesma origem mexe em 0 linhas. O notebook prova isso com um `assert`. |
| **Escopo** | Entram todos os dias do período, dos municípios da dimensão e de todos os modelos. Nada é filtrado por valor. | Valor estranho é assunto das regras de qualidade, não do escopo. |
| **Modelos** | 3: `EC_Earth3P_HR`, `MPI_ESM1_2_XR`, `MRI_AGCM3_2_S` | Com 7 modelos, a extração pesaria cerca de 7.400 chamadas na cota gratuita do Open-Meteo (limite de 5.000 por hora). Com 3, cerca de 3.500. A Gold mostra a média e a faixa entre os modelos. |
| **Período** | 2026 a 2030 | Horizonte de planejamento de safra. |
| **Gold recalculada** | `CREATE OR REPLACE` | A Gold é pequena e derivada. Recalcular tudo é mais simples e mais seguro. |

## Qualidade na Silver

As regras saíram do perfil da Bronze, não de palpite. Contagens da primeira carga:

**`silver.projecao_diaria`** (147.906 linhas)

| # | Regra | Linhas que violam | Decisão |
|---|---|---|---|
| R1 | Chave sem nulo e sem repetição | 0 | Falha o Job |
| R2 | Série completa: 1.826 dias por município e modelo | 0 | Falha o Job |
| R3 | `chuva_mm >= 0` | 0 | Sai da Silver |
| R4 | `temp_max_c >= temp_min_c` | 83 (12 UFs; diferença média de 0,57 °C) | Marca `temp_invertida` |
| R5 | Temperatura entre −10 °C e 50 °C; chuva até 300 mm/dia | 2 (395 mm no PR e 323 mm em AL, ambas do modelo MRI) | Marca `fora_da_faixa` |
| R6 | Nenhuma medida nula | 0 | Marca `medida_nula` |

**Dado bom que parecia ruim.** Há 37 dias com mínima abaixo de 0 °C (SC, RS e PR, a menor de −4,6 °C). É geada
no Sul. Uma regra "temperatura ≥ 0" seria palpite e marcaria dado correto.

**`silver.previsao_diaria`** (432 linhas na primeira carga)

| # | Regra | Linhas que violam | Decisão |
|---|---|---|---|
| R1 | Chave sem nulo e sem repetição | 0 | Falha o Job |
| R2 | `data >= data_extracao` | 0 | Sai da Silver |
| R3 | `chuva_mm >= 0` | 0 | Sai da Silver |
| R4 | `temp_max_c >= temp_min_c` | 0 | Marca `temp_invertida` |
| R5 | Probabilidade e umidade entre 0 e 100 % | 0 | Marca `percentual_invalido` |
| R6 | Nenhuma medida usada pela Gold nula | 0 | Marca `medida_nula` |

Linhas marcadas entram na Gold, com os alertas visíveis em `dq_alertas`.

## Critérios agronômicos (Gold)

* **Dia apto para plantio:** chuva acumulada nos 10 dias que terminam no dia ≥ **50 mm**. No mês, a resposta
  `vai_chover_o_suficiente` é verdadeira quando a maioria dos modelos projeta pelo menos 1 dia apto.
* **Dia bom para colheita:** chuva do dia < **1 mm**, probabilidade de chuva < **40 %**, umidade relativa ≤ **70 %**
  e chuva do dia anterior < **5 mm**. Quando falta o dia anterior, o valor fica nulo: a tabela não afirma nem nega.

Cada tabela Gold termina com uma conferência da soma contra a Silver (linhas, mm de chuva ou temperatura). Uma
diferença faz o Job falhar.

## O Job

`databricks.yml` → Job `pipeline_clima_agro`:

```
setup ─► extract ─► bronze (for each: 54 fatias, 4 por vez) ─┬─► silver_projecao ─┬─► gold
                                                             └─► silver_previsao ─┘
```

| Parâmetro | Nível | Padrão | Para quê |
|---|---|---|---|
| `catalogo` | Job | `clima_agro` | Catálogo de destino |
| `ufs` | Job | as 27 UFs | Quais UFs entram |
| `extrair` | Job | `sim` | `nao` recarrega a partir da landing, sem chamar a API |
| `inicio_projecao` / `fim_projecao` | Job | `2026-01-01` / `2030-12-31` | Janela da projeção |
| `serie`, `uf` | task (`bronze_fatia`) | vêm da `extract` | A fatia da Bronze |

`serie` e `uf` não ficam no nível do Job porque mudam de uma fatia para outra, e um parâmetro do Job
sobrescreveria o da task. O `max_concurrent_runs: 1` evita dois MERGE simultâneos na mesma Silver.

### Targets e agendamento

| Target | Job | Agendamento | Para quê |
|---|---|---|---|
| `dev` (padrão) | `[dev <usuário>] pipeline_clima_agro` | pausado (o `mode: development` pausa) | Testar mudanças |
| `prod` | `pipeline_clima_agro` | **todo dia às 06h (America/Sao_Paulo)** | Abastecer os analistas com a previsão do dia |

Os dois Jobs gravam no mesmo catálogo. Por isso só o `prod` fica agendado: o `max_concurrent_runs: 1` vale
para cada Job, e não impede que dois Jobs diferentes rodem ao mesmo tempo. Na execução diária, a projeção não é
pedida de novo, porque o arquivo do período já está na landing. A cota da API é gasta só com a previsão.

### Como rodar

```bash
databricks bundle validate -p <perfil>                 # target dev
databricks bundle deploy   -p <perfil>
databricks bundle run pipeline_clima_agro -p <perfil>
databricks bundle run pipeline_clima_agro -p <perfil> --params ufs=MT,GO,PR,extrair=nao

databricks bundle deploy -t prod -p <perfil>           # Job agendado às 06h
```

## Estrutura

```
databricks.yml
config/municipios.csv
notebooks/00_setup.py
notebooks/01_extract.py
notebooks/02_bronze.py
notebooks/03_silver_projecao.py
notebooks/03_silver_previsao.py
notebooks/04_gold.py
```

## Limitações

* Projeção climática não é previsão: os números mensais mostram tendência e faixa, não o tempo de um dia.
* O ponto de grade dos modelos climáticos tem dezenas de quilômetros: representa a região, não a fazenda.
* Os critérios de plantio e colheita são genéricos. Eles mudam por cultura e por região, e o analista filtra a
  janela que interessa.
* As duas APIs do Open-Meteo são gratuitas para uso não comercial.
