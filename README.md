# Constrained-Off Eólico — Casa dos Ventos

> Pipeline ELT + modelo dimensional + validações de qualidade + API REST sobre os dados de **constrained-off** das 47 SPEs eólicas da Casa dos Ventos publicados pelo ONS.

**Stack:** Python 3.12 · DuckDB · FastAPI · Uvicorn · PyArrow · python-dotenv
**Período processado:** outubro/2025 → março/2026 (6 meses, ~10,5 milhões de linhas brutas → 364.942 linhas no fato)
**Tempo de execução:** ~123 s (1ª vez, com download) · ~30 s (rerun com cache hit)

---

## Sumário

1. [Visão geral](#1-visão-geral)
2. [Arquitetura](#2-arquitetura)
3. [Pré-requisitos e instalação](#3-pré-requisitos-e-instalação)
4. [Como executar](#4-como-executar)
5. [Variáveis de ambiente](#5-variáveis-de-ambiente)
6. [Estrutura do repositório](#6-estrutura-do-repositório)
7. [Decisões técnicas](#7-decisões-técnicas)
8. [Premissas](#8-premissas)
9. [Limitações conscientes](#9-limitações-conscientes)
10. [Evolução para produção em nuvem](#10-evolução-para-produção-em-nuvem)
11. [Resultados da execução de referência](#11-resultados-da-execução-de-referência)

---

## 1. Visão geral

O ONS (Operador Nacional do Sistema Elétrico) publica mensalmente, em CSVs no S3 público, os dados de **constrained-off (COFF)** dos parques eólicos brasileiros — eventos em que a geração é restringida pelo operador do sistema por motivos elétricos, energéticos ou de confiabilidade. O escopo deste projeto é **as 47 SPEs em 7 projetos da Casa dos Ventos**, listadas em `spes_casa_dos_ventos.csv`.

A solução entrega o pipeline completo:

| Etapa | Entregável | Onde está |
|---|---|---|
| **1. Coleta e tratamento** | Download automatizado, filtro pelas SPEs CDV via núcleo do CEG, join SPE↔conjunto, export Parquet | `src/extract.py`, `src/load.py`, `src/transform.py` |
| **2. Modelagem dimensional** | Star schema: 5 dimensões (`dim_tempo`, `dim_projeto`, `dim_conjunto`, `dim_spe` com SCD Tipo 2 preparado, `dim_restricao`) + `fato_coff` | `src/models.py` |
| **3. Pipeline robusto** | Validação de config, 3 guards de pré-condição, retry com backoff, reprocessamento parcial, logging consistente, doc de orquestração em produção | `src/pipeline.py`, `src/extract.py`, `docs/orquestracao.md` |
| **4. Validação de qualidade** | 26 checks em 4 grupos (schema, regras de negócio, completude/continuidade, integridade referencial) com severity `warning`/`error` | `src/validate.py` |
| **5. API REST** | FastAPI com 4 endpoints (`/health`, `/projects`, `/generation/{id}`, `/restrictions/summary`) + Swagger nativo | `src/api.py` |

O paradigma é **ELT**: dados brutos vão primeiro para o DuckDB e todas as transformações acontecem em SQL dentro do banco. Pipeline e API são **processos independentes** — o pipeline gera o destino, a API consome read-only.

---

## 2. Arquitetura

### 2.1 Diagrama de fluxo

```mermaid
flowchart TB
    subgraph SRC["Fontes externas"]
        ONSU["ONS S3 público<br/>RESTRICAO_COFF_EOLICA_*.csv<br/>(granularidade conjunto)"]
        ONSD["ONS S3 público<br/>RESTRICAO_COFF_EOLICA_DETAIL_*.csv<br/>(granularidade SPE)"]
        SPES["spes_casa_dos_ventos.csv<br/>47 SPEs / 7 projetos"]
    end

    subgraph PIPE["Pipeline ELT — python -m src.pipeline"]
        direction TB
        EXT["extract<br/>retry + cache + atomicidade"]
        LOAD["load<br/>DELETE+INSERT por mês"]
        G1{"guard_raw<br/>todos os meses presentes?"}
        TR["transform<br/>SQL: stg_* + fct_coff_spe"]
        G2{"guard_staging<br/>fct_coff_spe populada?"}
        MODEL["model<br/>star schema 5 dims + fato"]
        G3{"guard_modelo<br/>FKs íntegras?"}
        VAL["validate<br/>26 checks em 4 grupos"]
        EXP["export Parquet<br/>fct + dimensional"]
    end

    subgraph STORE["Storage local"]
        DB[("DuckDB<br/>data/coff_cdv.duckdb")]
        PQ["data/processed/<br/>fct_coff_spe/projeto=*/ano_mes=*/<br/>dimensional/dim_*.parquet + fato_coff/projeto=*/"]
        QR["quality_report.json<br/>(versão + config + guards + validate + métricas)"]
    end

    subgraph API["API REST — uvicorn src.api:app"]
        H["/health"]
        P["/projects"]
        G["/generation/{project_id}"]
        R["/restrictions/summary"]
    end

    ONSU -->|HTTP retry 3×<br/>backoff 2^n| EXT
    ONSD -->|HTTP retry 3×<br/>backoff 2^n| EXT
    EXT --> LOAD
    LOAD --> G1
    G1 -->|ok| TR
    SPES -.->|ref_spes_cdv| TR
    TR --> G2
    G2 -->|ok| MODEL
    MODEL --> G3
    G3 -->|ok| VAL
    VAL -->|sem error| EXP

    LOAD --> DB
    TR --> DB
    MODEL --> DB
    VAL --> DB
    EXP --> PQ
    PIPE --> QR

    DB -->|read-only<br/>1 conexão por request| H
    DB -->|read-only| P
    DB -->|read-only| G
    DB -->|read-only| R

    H -->|JSON| CL["Clientes HTTP<br/>curl, Swagger,<br/>BI tools"]
    P -->|JSON| CL
    G -->|JSON| CL
    R -->|JSON| CL
```

### 2.2 Camadas dentro do DuckDB

```
┌─────────────────────────────────────────────────────────────────┐
│  raw      │ raw_usi (1.342.704)        raw_detail (9.165.312)  │
│           │ ↑ espelho fiel dos CSVs do ONS, sem transformação   │
├───────────┼─────────────────────────────────────────────────────┤
│  ref      │ ref_spes_cdv (47)                                   │
│           │ ↑ de-para SPE↔projeto↔CEG vindo do CSV da CDV       │
├───────────┼─────────────────────────────────────────────────────┤
│  staging  │ stg_detail_cdv (364.942)   stg_usi_cdv (61.152)    │
│           │ ↑ filtro CDV + dedup + join key normalizada         │
│           │   fct_coff_spe (364.942)                            │
│           │ ↑ LEFT JOIN das duas staging                        │
├───────────┼─────────────────────────────────────────────────────┤
│  dimensão │ dim_tempo (8.736)   dim_projeto (7)                 │
│           │ dim_conjunto (7)    dim_spe (47, SCD2)              │
│           │ dim_restricao (41, sk=0 = "sem restrição")          │
├───────────┼─────────────────────────────────────────────────────┤
│  fato     │ fato_coff (364.942) — PK (sk_tempo, sk_spe)         │
│           │ ↑ FKs para todas as dims (6 checks de integridade)  │
└─────────────────────────────────────────────────────────────────┘
```

A granularidade da fato é **(SPE, semi-hora)**: 1 linha por SPE por timestamp de 30 minutos. A janela default (out/2025–mar/2026) tem 8.736 semi-horas; com 46 SPEs ativas (47 cadastradas, 1 sem dados — RAF11), o teto teórico é ~402k linhas. Os 364.942 reais refletem o comissionamento progressivo do TGR e buracos pontuais nos arquivos do ONS.

---

## 3. Pré-requisitos e instalação

### 3.1 Pré-requisitos

- **Python 3.12** (testado nessa versão; Python 3.10+ provavelmente funciona pela tipagem moderna usada — `list[T]`, `T | None`, `Annotated`)
- **~3 GB de espaço em disco** para os CSVs brutos + DuckDB + Parquets
- Conexão com a internet na primeira execução (downloads do ONS S3)

### 3.2 Instalação

```bash
# 1. Clonar o repositório
git clone <url-do-repo>
cd "Projeto 2"

# 2. Criar ambiente virtual
python -m venv .venv
# Linux/Mac:
source .venv/bin/activate
# Windows:
.venv\Scripts\activate

# 3. Instalar dependências
pip install -r requirements.txt

# 4. Configurar variáveis de ambiente
cp .env.example .env
# (editar .env se quiser mudar START_MONTH, END_MONTH, paths, etc.)
```

> **Nota sobre `.env.example`:** os valores `START_MONTH=2025-10` / `END_MONTH=2026-03`
> reproduzem o período do enunciado. Para rodar o caso de referência, basta
> `cp .env.example .env` sem editar — o pipeline já está pronto para os 6 meses
> solicitados. Para outras janelas, ajuste as duas variáveis (formato `YYYY-MM`).

---

## 4. Como executar

### 4.1 Pipeline ELT

Executa as 5 etapas em sequência (extract → load → transform → model → validate → export) com guards entre elas:

```bash
python -m src.pipeline
```

Saídas geradas:
- `data/coff_cdv.duckdb` — banco com toda a camada raw, staging, dimensional e fato
- `data/processed/fct_coff_spe/projeto=*/ano_mes=*/*.parquet` — fato auxiliar particionada
- `data/processed/dimensional/` — modelo dimensional em Parquet (5 dims + fato_coff/projeto=*/)
- `data/processed/quality_report.json` — relatório completo de cada run
- `logs/pipeline_YYYY-MM-DD.log` — log estruturado da execução

#### Modos especiais (via variável de ambiente)

```bash
# Reprocessar apenas um mês (ex: errata publicada pelo ONS)
REPROCESS_MONTH=2026-02 python -m src.pipeline

# Forçar re-download mesmo com cache hit
FORCE_DOWNLOAD=true python -m src.pipeline

# Combinar ambos (cenário típico de errata republicada)
REPROCESS_MONTH=2026-02 FORCE_DOWNLOAD=true python -m src.pipeline

# Log mais verboso para debug
LOG_LEVEL=DEBUG python -m src.pipeline
```

### 4.2 API REST

Em **outro terminal**, com o pipeline já tendo rodado pelo menos uma vez:

```bash
uvicorn src.api:app --reload --host 0.0.0.0 --port 8000
```

Endpoints disponíveis:

| Endpoint | Descrição |
|---|---|
| `GET /health` | Liveness + readiness do banco |
| `GET /projects` | Os 7 projetos da CDV com metadados |
| `GET /generation/{project_id}` | Geração mensal/diária por projeto, com filtros de período |
| `GET /restrictions/summary` | Resumo de COFF por razão, com filtros opcionais |

Documentação interativa: <http://localhost:8000/docs> (Swagger UI) ou <http://localhost:8000/redoc>.

Exemplos com `curl`:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/projects
curl "http://localhost:8000/generation/RVD?start_date=2026-01-01&end_date=2026-01-31&granularity=daily"
curl "http://localhost:8000/restrictions/summary?project_id=BBC&start_date=2026-02-01&end_date=2026-02-28"
```

---

## 5. Variáveis de ambiente

Todas configuradas no `.env` (template em `.env.example`).

### 5.1 Obrigatórias / com default sensato

| Variável | Default | O que faz |
|---|---|---|
| `START_MONTH` | `2025-10` | Início da janela (formato `YYYY-MM`) |
| `END_MONTH` | `2026-03` | Fim da janela (inclusivo) |
| `RAW_DIR` | `data/raw` | Onde os CSVs do ONS são salvos |
| `PROCESSED_DIR` | `data/processed` | Onde os Parquets e o quality_report saem |
| `DB_PATH` | `data/coff_cdv.duckdb` | Caminho do DuckDB |
| `LOG_DIR` | `logs` | Onde o log do pipeline é gravado |
| `LOG_LEVEL` | `INFO` | `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL` |
| `SPES_CSV` | `spes_casa_dos_ventos.csv` | CSV com as 47 SPEs (não muda) |

### 5.2 DuckDB tuning

| Variável | Default | O que faz |
|---|---|---|
| `DUCKDB_MEMORY_LIMIT` | `2GB` | Força spill em disco quando window functions estouram a RAM |
| `DUCKDB_THREADS` | `2` | Threads do DuckDB |

### 5.3 Validação de qualidade

| Variável | Default | O que faz |
|---|---|---|
| `COMPLETUDE_THRESHOLD` | `95` | % mínimo de timestamps por projeto. Abaixo, WARNING. Abaixo de threshold-10, ERROR (TGR é exceção documentada — comissionamento progressivo) |
| `FRESHNESS_MES` | `=END_MONTH` | Mês mais recente esperado em `fato_coff` |

### 5.4 Modos opcionais

| Variável | Default | O que faz |
|---|---|---|
| `REPROCESS_MONTH` | (vazio) | Se setado, extract+load processam só esse mês |
| `FORCE_DOWNLOAD` | `false` | Se `true`, ignora cache local e re-baixa |

### 5.5 API REST (não afetam o pipeline)

| Variável | Default | O que faz |
|---|---|---|
| `API_HOST` | `0.0.0.0` | Host do Uvicorn |
| `API_PORT` | `8000` | Porta do Uvicorn |

---

## 6. Estrutura do repositório

```
Projeto 2/
├── src/
│   ├── __init__.py
│   ├── _db.py             ← helper centralizado para conectar ao DuckDB
│   ├── extract.py         ← download dos CSVs do ONS (retry + cache + atomicidade)
│   ├── load.py            ← CSV → DuckDB raw (DELETE+INSERT idempotente por mês)
│   ├── transform.py       ← SQL puro: stg_detail_cdv, stg_usi_cdv, fct_coff_spe
│   ├── models.py          ← star schema: 5 dims + fato_coff (com 6 checks de FK)
│   ├── validate.py        ← 26 checks em 4 grupos (schema/negócio/completude/FK)
│   ├── pipeline.py        ← orquestrador (com guards e validate intercalados)
│   └── api.py             ← FastAPI (4 endpoints, read-only)
├── data/                  ← gitignorado
│   ├── raw/
│   │   ├── usi/RESTRICAO_COFF_EOLICA_YYYY_MM.csv
│   │   └── detail/RESTRICAO_COFF_EOLICA_DETAIL_YYYY_MM.csv
│   ├── processed/
│   │   ├── fct_coff_spe/projeto=*/ano_mes=*/*.parquet
│   │   ├── dimensional/dim_*.parquet + fato_coff/projeto=*/
│   │   └── quality_report.json
│   └── coff_cdv.duckdb
├── docs/
│   └── orquestracao.md        ← proposta de produção em GCP (Cloud Scheduler + Cloud Run + GCS + BigQuery)
├── logs/                  ← gitignorado: pipeline_YYYY-MM-DD.log
├── spes_casa_dos_ventos.csv   ← de-para SPE↔projeto↔CEG↔nome_legível (47 linhas)
├── .env / .env.example
├── .gitignore
├── README.md              ← este documento
└── requirements.txt
```

---

## 7. Decisões técnicas

Resumo condensado dos principais "X em vez de Y" tomados ao longo do projeto.

| Tema | Escolha | Alternativa rejeitada | Motivo principal |
|---|---|---|---|
| **Banco analítico local** | DuckDB | SQLite, PostgreSQL local, Spark/DuckDB embedded em Pandas | DuckDB é colunar e analítico nativo; SQLite é OLTP; Postgres exigiria servidor; Spark é over-engineering para 364k linhas |
| **Paradigma** | ELT (transformações em SQL no banco) | ETL com Pandas em memória | Reprocessar transformação não exige re-baixar; SQL é versionável; DuckDB executa em segundos |
| **Schema dimensional** | Star schema | Snowflake | Menos JOINs nas consultas; armazenamento colunar do DuckDB anula ganho de normalização; sub-dimensões teriam cardinalidade ridícula |
| **Granularidade da fato** | (SPE, semi-hora) | Hora, dia, ou agregação por SPE-mês | Não há perda de informação; restrições têm duração curta; 365k linhas cabem confortavelmente |
| **Surrogate keys** | Sim (`sk_*` INTEGER) | Chaves naturais como FK na fato | Isolamento contra mudança de chave de negócio; performance em JOIN; padrão de mercado em DW; permite SCD Tipo 2 |
| **SCD na `dim_spe`** | Tipo 2 *preparado* (sem versões ainda) | Sobrescrever (Tipo 1) | Permite preservar histórico se modalidade mudar; não custa nada para o caso atual de 1 versão |
| **`sk_restricao=0` âncora** | Linha hardcoded "sem restrição" | NULL na FK | Toda fato tem FK válida; consultas usam `WHERE r.tem_restricao` em vez de IS NOT NULL em 3 colunas |
| **Idempotência** | DELETE+INSERT por `ano_mes_arquivo` no load + CREATE OR REPLACE no transform/model | UPSERT por linha; tabelas append-only | DELETE+INSERT por partição é simples, atômico e barato no DuckDB; UPSERT exigiria PK natural |
| **Reprocessamento parcial** | Variável `REPROCESS_MONTH` filtra extract+load; transform/model rebuild completo | Reprocessar parcial em todas as etapas | Transform+model rodam em ~10s — complexidade de UPSERT incremental no fato/dim não compensa |
| **Guards entre etapas** | 3 funções read-only que abortam se a etapa anterior não produziu o esperado | Confiar na sequência linear | Defesa em profundidade — pega "load não inseriu nada" antes do model rodar contra tabela vazia |
| **Retry + fallback** | Próprio (3 tentativas, backoff `2^n`, 404 = fallback direto, timeout (10,60)) | `tenacity`, `urllib3.Retry` | 1 lib a menos; lógica é trivial; 404 do ONS = mês não publicado, distinção semântica explícita |
| **Logging** | `logging` stdlib com formato unificado, FileHandler + StreamHandler | `loguru`, JSON estruturado | Stdlib é suficiente; JSON estruturado entra naturalmente em produção via Cloud Logging |
| **Configuração** | `python-dotenv` lendo `.env` | argparse, `pydantic-settings` | Padrão de mercado; `_validar_config` cobre validação que pydantic-settings faria |
| **Validação prescritiva** | Implementação própria em SQL+Python (26 checks) | Pandera, Great Expectations, Pydantic | Pipeline é SQL-first; libs adicionais inflam dependências; severity customizada (TGR exceção) é trivial em Python, complexa em DSL externa |
| **Severity** | `warning` vs `error`, com regras de domínio (não só threshold) | Tudo `error`; tudo `warning`; níveis intermediários | Schema/FK errados = parar; geração negativa ocasional = avisar e seguir; comissionamento documentado nunca aborta |
| **Framework da API** | FastAPI | Flask | Validação Pydantic automática + OpenAPI nativo + tipagem moderna; Flask exigiria flask-restx/flask-pydantic + apispec para empatar |
| **Conexão DuckDB na API** | 1 conexão read-only por request, sem pool | Pool global; conexão única compartilhada | Para a escala (poucos req/s), abrir/fechar custa ms; pool é estado partilhado = bug; conexão única não é thread-safe |
| **API como camada fina** | SQL direto nos endpoints, sem cache nem repository | Cache em memória; classes de domínio | DuckDB já agrega em ms; cache traz invalidação como problema; abstração de repositório é cerimônia para 4 endpoints |
| **Lista de projetos válidos na API** | Buscar de `dim_projeto` a cada request | Set hardcoded em código | Adicionar um 8º projeto no CSV vira efeito automático na API após próximo run do pipeline — sem deploy de código |
| **Nome legível dos projetos** | Coluna `nom_projeto` no CSV `spes_casa_dos_ventos.csv` | Dict hardcoded em `models.py` | CSV é fonte da verdade única; remove redundância entre código e dado mestre |

---

## 8. Premissas

Premissas de domínio e de execução assumidas — todas registradas explicitamente para defender em entrevista:

1. **Hierarquia CDV**: as 47 SPEs estão organizadas em 7 projetos (BBC, BBS, FLS, RVD, RVE, TGR, UMR). O CSV `spes_casa_dos_ventos.csv` é a **fonte da verdade** sobre quais SPEs pertencem à CDV.
2. **Match SPE ↔ ONS por núcleo do CEG**: a coluna `ceg` do ONS vem completa (ex: `EOL.CV.BA.037102-5.01`); o "núcleo" (`037102-5`) é extraído via regex e cruza com `spes_casa_dos_ventos.csv`. Conferi 100% de match nas 46 SPEs com dados.
3. **Match SPE ↔ conjunto por nome normalizado**: `nom_conjuntousina` (do dataset detail) vs `nom_usina` (do dataset usi), ambos `UPPER(TRIM(...))`. Os `id_ons` dos dois datasets identificam **entidades de granularidades diferentes** (SPE vs conjunto) — não cruzam diretamente.
4. **RAF11 sem dados é estado normal**: a RAF11 (TGR, ceg `050017-8`) está cadastrada na CDV mas o ONS não publica dados operacionais dela no período. Cadastrada em `dim_spe` (com `id_ons_spe = NULL`), ausente de `fato_coff`.
5. **TGR tem comissionamento progressivo**: 5 SPEs ativas em out/nov 2025 → 9 em dez/jan 2026 → 10 em fev/mar 2026. Constante `PROJETOS_COMISSIONAMENTO_PROGRESSIVO = {"TGR"}` no validate.py impede que essa baixa completude vire ERROR.
6. **Granularidade semi-horária preservada até a fato**: agregações para hora/dia/mês ficam a cargo do consumidor (API, BI tool). Pré-agregar seria otimização prematura.
7. **`val_geracaolimitada_conjunto` ≠ `val_geracaoreferencia_conjunto` na semântica do ONS**: nos dados reais, ~30% das linhas com restrição têm `limitada > referencia` — limitada parece ser **capacidade autorizada (potência em MW)**, referência é **geração possível dadas as condições de vento (energia em MWh)**. A regra `limitada ≤ referência` do enunciado fica como check `warning` informativo, não invariante físico.
8. **`val_geracaoreferenciafinal_conjunto` é descartável**: NULL em 96,8% das linhas — não substitui `val_geracaoreferencia_conjunto` em nenhum cálculo.
9. **CSVs do ONS são UTF-8 com `;` como separador**: confirmado via amostragem; não há detecção dinâmica de encoding/delimitador.
10. **`http://...s3.amazonaws.com/dataset/<folder>/<prefix>_YYYY_MM.csv` é estável**: padrão de URL do ONS preservado durante todo o desenvolvimento. Mudança implicaria atualizar `extract.py::DATASETS`.

---

## 9. Limitações conscientes

O que ficou de fora **propositalmente** — registradas como decisão, não esquecimento:

- **Sem testes automatizados.** Os 26 checks do `validate.py` cobrem qualidade dos dados em cada run, e o run de referência é determinístico (mesmas contagens em todas as execuções), mas não há `pytest`. Para um projeto que vai a produção, valeria adicionar.
- **Logging em texto, não JSON estruturado.** Suficiente para olhar no terminal; em produção entraria como `logging.handlers.JsonFormatter` para Cloud Logging.
- **Download serial.** O `extract` baixa um CSV por vez. Em paralelo (~4 threads) iria a 1/3 do tempo, mas reruns batem cache em 0 s e o benefício seria marginal.
- **Sem retry no nível de etapa.** Se o `transform` quebrar com OOM, o pipeline morre. Em Airflow, `retries=2` por task resolveria; aqui é manual.
- **Reprocessamento de transform/model é full rebuild.** Para 6 meses, custa 9 s. Para 5+ anos seria momento de incrementalidade — pertence ao pipeline, não à API.
- **API sem autenticação, rate limiting, CORS, paginação.** Aceitáveis para deploy local com dados públicos. Em produção entrariam como middleware do FastAPI (decisão única, não dispersa pelo código).
- **API sem cache HTTP.** Agregações são ~10–150 ms no DuckDB; cache não compensa complexidade de invalidação.
- **Sem CI/CD.** O case é entrega de código, não deploy. Em produção a evolução natural é GitHub Actions → Cloud Build → Cloud Run (descrita em `docs/orquestracao.md`).

---

## 10. Evolução para produção em nuvem

Documento dedicado: **[`docs/orquestracao.md`](docs/orquestracao.md)** descreve em detalhe a proposta. Resumo:

### 10.1 Arquitetura proposta (GCP)

```mermaid
flowchart LR
    SCH["Cloud Scheduler<br/>cron: 0 8 10 * *"] -->|HTTP trigger| CR["Cloud Run<br/>container: src.pipeline"]
    CR -->|download| ONS["ONS S3<br/>(externo)"]
    CR -->|escreve| GCS_RAW[("GCS<br/>cdv-coff-raw")]
    CR -->|escreve| GCS_PROC[("GCS<br/>cdv-coff-processed")]
    CR -->|LOAD DATA| BQ[("BigQuery<br/>cdv_coff dataset")]
    CR -->|append 1 linha| BQ_META[("BigQuery<br/>cdv_meta.pipeline_runs")]

    BQ -->|read| LK["Looker Studio<br/>dashboards"]
    BQ -->|read| API_CR["Cloud Run<br/>container: src.api"]
    API_CR -->|HTTP| CL["Clientes"]

    BQ_META -->|alerta freshness| MON["Cloud Monitoring<br/>+ Slack/PagerDuty"]
    CR -->|exit code| MON
```

### 10.2 Roadmap em 3 etapas

| Etapa | O que adicionar | Quando faz sentido |
|---|---|---|
| **Agora** | Cloud Scheduler + Cloud Run + GCS para CSVs e Parquets. Substituir DuckDB do pipeline por BigQuery (troca de driver, não rewrite). | Imediato — substitui execução manual em workstation |
| **Curto prazo (1 trimestre)** | BigQuery como destino do dimensional + Looker Studio para análises | Quando alguém de negócio precisar consultar sem pedir export à engenharia |
| **Médio prazo (1+ ano)** | Cloud Composer (Airflow) + alertas estruturados em `pipeline_runs` + integração com outras fontes (CCEE, meteorológica) | Quando entrarem ≥ 3 pipelines interdependentes ou SLA por etapa virar requisito |

### 10.3 Por que essas escolhas

- **Cloud Run > VM permanente**: pipeline roda 1×/mês por ~2 min. VM 24/7 cobra 720 h para usar 0,03 h.
- **Cloud Run > Cloud Functions**: timeout de 60 min vs 9 min do Functions; margem de segurança para crescimento de dados.
- **Cloud Run > Dataflow/Spark**: 365k linhas finais não justificam stream processing nem Spark cluster.
- **BigQuery > DuckDB em VM em produção**: escala horizontal, RBAC nativo, integração Looker, partitioning por `ano_mes` + clustering por `projeto`.
- **Cloud Scheduler > Airflow agora**: 1 fonte, 1 destino, etapas em série — Airflow seria custo idle alto sem benefício prático. Vale quando aparecerem dependências cruzadas.

Cada etapa preserva o trabalho da anterior — os módulos `src/*.py` continuam sendo os mesmos arquivos, só muda o invólucro (onde rodam, onde armazenam, quem dispara).

---

## 11. Resultados da execução de referência

Run integrado completo em **2026-04-28**:

### 11.1 Volumes processados

| Tabela | Linhas |
|---|---:|
| `raw_usi` | 1.342.704 |
| `raw_detail` | 9.165.312 |
| `ref_spes_cdv` | 47 |
| `stg_detail_cdv` | 364.942 |
| `stg_usi_cdv` | 61.152 |
| `fct_coff_spe` | 364.942 |
| `dim_tempo` | 8.736 |
| `dim_projeto` | 7 |
| `dim_conjunto` | 7 |
| `dim_spe` | 47 |
| `dim_restricao` | 41 |
| **`fato_coff`** | **364.942** |

### 11.2 Tempos por etapa (1ª execução, com download)

| Etapa | Duração (s) |
|---|---:|
| extract | 0,0 (cache hit nas 12 URLs) |
| load | 111,7 |
| guard:raw_carregado | 0,2 |
| transform | 8,9 |
| guard:staging_pronto | 0,0 |
| model | 0,5 |
| guard:modelo_pronto | 0,0 |
| **validate** (26 checks) | **0,06** |
| nulls / completeness / negatives reports | 0,5 |
| export Parquet (fato + dimensional) | 0,9 |
| **Total** | **~123 s** |

Reruns subsequentes (com cache hit nos CSVs) executam em ~30 s — só load + transform + model + validate + export rodam novamente, e load fica em ~5 s graças ao DELETE+INSERT idempotente.

### 11.3 Qualidade

- **6/6 checks de integridade referencial** zerados em `models.py`
- **3/3 guards** passaram (`raw_carregado`, `staging_pronto`, `modelo_pronto`)
- **Validate**: 23/26 ok, 3 warnings esperados, **0 errors**
  - `limitacao_nao_excede_referencia` (warning fixo — semântica do ONS, não bug)
  - `completude_BBC` (87,16% — buracos reais nos arquivos do ONS)
  - `completude_TGR` (72,79% — comissionamento progressivo documentado)

### 11.4 API REST (testada com `curl`)

| Cenário | Status | Resultado |
|---|---:|---|
| `GET /health` | 200 | `db_connected: true` |
| `GET /projects` | 200 | 7 projetos, BBC com 8 SPEs em BA/NE |
| `GET /generation/RVD` | 200 | 6 pontos mensais, 145.381 MWh em out/2025 |
| `GET /generation/RVD?...&granularity=daily` | 200 | 31 pontos diários |
| `GET /restrictions/summary` | 200 | total 11.969 h / 974.046 MWh em 3 razões (ENE, CNF, REL) |
| `GET /generation/INVALID` | 404 | mensagem com lista de projetos válidos |
| `GET /generation/RVD?start=...&end=...` (start>end) | 400 | mensagem clara |
| `GET /generation/RVD?granularity=hourly` | 422 | Pydantic literal_error |
| `GET /restrictions/summary?project_id=XYZ` | 400 | mensagem com lista de projetos válidos |

Documentação interativa em <http://localhost:8000/docs> renderiza Swagger UI com os 4 endpoints agrupados em 4 tags (`meta`, `projetos`, `geração`, `restrições`), com schema completo de request/response e botão "Try it out".

---

## Contato

Vinicius Castro — [viniciusbcc10@gmail.com](mailto:viniciusbcc10@gmail.com)

Caso técnico para Casa dos Ventos — Time de Data Analytics — abril/2026.
