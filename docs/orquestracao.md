# Orquestração em Produção — Pipeline COFF Casa dos Ventos

> Documento conceitual: como eu colocaria esse pipeline em produção em um stack GCP, hoje.

---

## 1. O que o pipeline faz (recapitulação rápida)

O pipeline roda mensalmente e ingere os dois CSVs de Constrained-Off (COFF) eólico publicados pelo ONS no S3 público — um na granularidade de complexo (`RESTRICAO_COFF_EOLICA_*.csv`) e outro na granularidade de SPE (`RESTRICAO_COFF_EOLICA_DETAIL_*.csv`). Para o período do case (out/2025–mar/2026), são 12 arquivos somando ~10,5 milhões de linhas brutas.

A saída é um modelo dimensional em DuckDB (5 dimensões + 1 fato com 364.942 linhas para a janela default), os mesmos dados exportados em Parquet particionado (por projeto e ano-mês na fato auxiliar; só por projeto na fato dimensional) e um `quality_report.json` com a auditoria de cada run. Tempo de execução medido em workstation: **~2 minutos** na primeira vez (download + load completo) e **~30 segundos** em rerun com cache hit.

---

## 2. Trigger — quando o pipeline deve rodar

O ONS publica os arquivos mensais com alguns dias de defasagem após o fechamento do mês. Olhando os arquivos da janela do case, eles ficaram disponíveis entre o **dia 5 e o dia 10** do mês seguinte.

**Proposta:** **Cloud Scheduler** (GCP) configurado para disparar o job mensalmente, no dia 10 às 08:00 BRT.

```
cron:    0 8 10 * *
timezone: America/Sao_Paulo
target:   POST https://run.googleapis.com/.../coff-cdv-pipeline:run
```

Justificativa:

- **Dia 10 é conservador** — cobre o pior caso observado de publicação do ONS.
- **Não é o dia 1.** Tentar rodar antes da publicação só serviria para encher o log de 404 e gastar retry à toa.
- **Cron simples vence** o que poderia ser uma fila orientada a evento (Pub/Sub disparado pelo S3 do ONS) — esse S3 é externo, a CDV não consegue assinar notificação, então polling agendado é o mecanismo realista.

Em caso de falha do run agendado, o próprio Cloud Run loga o exit code != 0 e o Cloud Monitoring dispara alerta (ver seção 6). O retry do *job* (não do download interno) é manual: trigger do mesmo Cloud Run sob demanda — em quase todos os casos o problema é configuração ou ONS atrasado, e re-rodar de imediato não ajuda.

---

## 3. Execução — onde o pipeline roda

**Proposta:** **Cloud Run** (GCP), com o pipeline empacotado em container Docker.

Dockerfile conceitual:

```dockerfile
FROM python:3.12-slim
WORKDIR /app

# dependências mínimas — o pipeline é leve, sem libs nativas pesadas
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# código + CSV de SPEs (referência estática, não muda com frequência)
COPY src/ ./src/
COPY spes_casa_dos_ventos.csv .

# variáveis injetadas pelo Cloud Run via Secret Manager / env de deployment
ENV LOG_LEVEL=INFO \
    DUCKDB_MEMORY_LIMIT=2GB \
    DUCKDB_THREADS=2

CMD ["python", "-m", "src.pipeline"]
```

Por que **Cloud Run** em vez de:

- **Compute Engine (VM permanente):** o pipeline roda 1×/mês por ~2 minutos. Manter uma VM 24/7 paga 720h/mês para usar 0,03h. Cloud Run cobra apenas o tempo de execução — economia óbvia.
- **Cloud Functions:** timeout máximo de 9 min para `gen2`. Hoje o pipeline roda em 2 min, mas se o ONS dobrar o volume ou o load for ampliado para o histórico inteiro (anos), 9 min vira gargalo. Cloud Run tem timeout de até **60 min**, com margem de segurança confortável.
- **Cloud Composer (Airflow gerenciado):** o cluster custa centenas de USD/mês mesmo idle. Não justificável para 1 pipeline com 1 fonte de dados. *Pode* virar adequado mais tarde — ver seção 5.
- **Dataflow / Apache Spark / Dataproc:** *over-engineering*. 364k linhas finais, 9M linhas brutas — DuckDB processa isso em segundos numa instância de 2 vCPU. Spark seria desperdiçado.

Configuração do Cloud Run:

| Parâmetro | Valor sugerido | Motivo |
|---|---|---|
| Memória | 4 GiB | Folga sobre os 2 GiB do `DUCKDB_MEMORY_LIMIT` para o Python + DuckDB temp |
| CPU | 2 vCPU | Dois threads no DuckDB — combinar com o env `DUCKDB_THREADS=2` |
| Timeout | 30 min | 15× o tempo medido — protege contra ONS lento ou crescimento de dados |
| Concorrência | 1 | Não há razão para paralelizar runs do mesmo mês |
| Min instances | 0 | Cold start aceita — o pipeline leva 2 min, alguns segundos extras de boot não pesam |

---

## 4. Armazenamento — o que guardar e onde

Em produção, o DuckDB local sai e dois serviços gerenciados entram no lugar:

### Google Cloud Storage (GCS) — substituto do `data/raw/` e `data/processed/`

Dois buckets separados, com objetivos distintos:

- `gs://cdv-coff-raw/` — CSVs do ONS, espelhando a estrutura `usi/` e `detail/`. Versionamento de objetos ativado: se o ONS publicar correção, a versão antiga continua acessível e o pipeline pode comparar.
- `gs://cdv-coff-processed/` — Parquets exportados (`fct_coff_spe/projeto=*/ano_mes=*/...` e `dimensional/`) + `quality_report.json` com timestamp no nome (`quality_report_2026-04-10T08:02.json`).

Lifecycle rule: arquivos brutos com mais de 24 meses migram para `Archive` storage class — ainda recuperáveis, mas pagam uma fração do custo. CSVs do ONS são reproduzíveis (estão no S3 público), então o histórico no GCS é mais conveniência do que durabilidade crítica.

### BigQuery — substituto do DuckDB para o modelo dimensional

O destino analítico do pipeline em produção. Vantagens diretas sobre rodar DuckDB em VM:

- **Escala horizontal** — 364k linhas hoje, mas o pipeline já é capaz de cobrir histórico inteiro do ONS (5+ anos). BigQuery aguenta bilhões sem reconfiguração.
- **RBAC nativo** — *`bq.dataViewer`* só nas dims, escrita só pela service account do Cloud Run. DuckDB não tem isso.
- **Integração com Looker / Looker Studio** sem driver intermediário. Para um time de negócio acessar `fato_coff` e `dim_*`, é o caminho de menor atrito.
- **Particionamento por `ano_mes`** + clustering por `projeto`: as queries de "geração mensal por projeto" lêem bytes proporcionais ao escopo, não a tabela inteira.

A **migração DuckDB → BigQuery é uma troca de driver**, não uma reescrita do `transform.py`. Os dialetos são quase 1:1 nos comandos que o pipeline usa: `GENERATE_SERIES`, `ANY_VALUE`, `ROW_NUMBER() OVER`, `EXTRACT(... FROM TIMESTAMP)`, `STRFTIME` (vira `FORMAT_TIMESTAMP`). Os DDLs do `models.py` precisam de poucos ajustes — `INTEGER PRIMARY KEY` vira `INT64` + clustering, `BOOLEAN` é nativo, `TIMESTAMP` é nativo. O ELT continua sendo SQL que o motor executa contra os dados in-place; só muda o motor.

### O que **não** entra no GCS/BigQuery

- O **DuckDB local** (`data/coff_cdv.duckdb`) deixa de existir. Em produção, o pipeline gera Parquet em GCS e SQL `LOAD DATA` para BigQuery — nenhum estado intermediário.
- O **`temp_directory` do DuckDB** vira `/tmp` do Cloud Run — efêmero, descartado ao final do run, perfeito.

---

## 5. Orquestração — como as etapas são coordenadas

**Para o estágio atual (1 fonte, 1 destino, etapas em série, 2 minutos de execução):** Cloud Scheduler → Cloud Run é suficiente. O `pipeline.py` já orquestra internamente as 5 etapas em ordem com guards de pré-condição entre elas. Não há valor em adicionar uma camada de orquestrador.

**Quando faz sentido evoluir para Apache Airflow** (Cloud Composer no GCP):

- Quando entrarem **outras fontes** (CCEE, EPE, dados meteorológicos, séries internas da CDV) que precisem ser ingeridas em janelas distintas.
- Quando houver **dependências entre pipelines** (ex: o pipeline de previsão de geração depende do COFF do mês anterior estar carregado).
- Quando **rerun granular por etapa** virar necessidade frequente. Hoje, com guards, o pipeline para na primeira etapa quebrada — re-rodar volta do início. No Airflow, eu re-rodaria só `transform` para a frente.
- Quando **SLA por etapa** importar (ex: extract precisa terminar até 09:00 para o time de planejamento).

DAG conceitual equivalente ao pipeline atual:

```python
# Esboço — não é código pronto pra rodar
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

with DAG(
    "coff_cdv_mensal",
    schedule="0 8 10 * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["coff", "cdv", "ons"],
) as dag:
    t_extract   = PythonOperator(task_id="extract",   python_callable=run_extract)
    t_load      = PythonOperator(task_id="load",      python_callable=run_load)
    t_guard_raw = PythonOperator(task_id="guard_raw", python_callable=guard_raw_carregado)
    t_transform = PythonOperator(task_id="transform", python_callable=run_transform)
    t_guard_stg = PythonOperator(task_id="guard_stg", python_callable=guard_staging_pronto)
    t_model     = PythonOperator(task_id="model",     python_callable=run_model)
    t_guard_mod = PythonOperator(task_id="guard_mod", python_callable=guard_modelo_pronto)
    t_validate  = PythonOperator(task_id="validate",  python_callable=run_validate)
    t_export    = PythonOperator(task_id="export",    python_callable=run_export)

    (
        t_extract
        >> t_load >> t_guard_raw
        >> t_transform >> t_guard_stg
        >> t_model >> t_guard_mod
        >> t_validate >> t_export
    )
```

Os guards já existentes (`_guard_raw_carregado`, `_guard_staging_pronto`, `_guard_modelo_pronto`) viram tasks de primeira classe — o Airflow executa cada uma como step distinto, com retry/SLA configurável separadamente. A lógica de cada função é a mesma; o que muda é que o orquestrador externo passa a enxergar onde quebrou.

Vantagens reais que o Airflow traz vs. Cloud Scheduler:

- **Rerun de task individual** (clicar em `transform` e rodar dali pra frente).
- **Retry por task** com política diferenciada (extract retentável 3×, model retentável 1× — no `pipeline.py` atual, o retry do extract está dentro do código, mas não há retry de etapas inteiras).
- **UI de monitoramento** com histórico de runs, durações, logs por task.
- **Backfill** — re-rodar 6 meses de histórico com 1 comando.
- **SLA alerts** — "se o extract não terminou em 30 min, avise o time de plataforma".

---

## 6. Monitoramento e alertas

Três camadas de observabilidade, do mais grosso ao mais fino:

### Camada 1 — falha de execução

- **Cloud Monitoring** alert policy: `cloud_run_revision.run.googleapis.com/job/completion_status != "Succeeded"` durante a janela do agendamento.
- Notificação: e-mail + Slack (channel `#data-pipelines-alerts`).
- Severidade: high. Bloquear novos runs agendados? Não — deixar tentar de novo no próximo mês, mas alertar humano agora.

### Camada 2 — qualidade do dado

O `quality_report.json` deixa de ser arquivo solto e vira tabela:

```sql
-- BigQuery: tabela append-only com 1 linha por run do pipeline
CREATE TABLE cdv_meta.pipeline_runs (
  run_at              TIMESTAMP,
  pipeline_version    STRING,
  start_month         STRING,
  end_month           STRING,
  reprocess_month     STRING,
  raw_usi_rows        INT64,
  raw_detail_rows     INT64,
  fct_coff_spe_rows   INT64,
  fato_coff_rows      INT64,
  spes_distintas      INT64,
  conjuntos_distintos INT64,
  pct_sem_match       FLOAT64,
  combinacoes_abaixo_95pct INT64,
  guards_passed       INT64,
  durations_s         JSON,
  full_report         JSON
);
```

Ao final de cada run, o pipeline insere uma linha aqui — pega a base do que já está no `quality_report.json`. Permite consultas históricas tipo "completude por mês ao longo de 2 anos" ou "run mais lento do trimestre".

### Camada 3 — freshness

Alert: se às **12:00 do dia 10** de cada mês o `pipeline_runs` não tiver linha com `run_at >= hoje`, disparar incidente. Cobertura de "scheduler caiu silenciosamente" — Cloud Scheduler não dispara alarme só porque "não tentou", e esse alerta complementa o da Camada 1.

```sql
-- Query de monitoring agendada via Cloud Scheduler @ 12:00 do dia 10:
SELECT IFNULL(COUNT(*), 0) AS runs_hoje
FROM cdv_meta.pipeline_runs
WHERE DATE(run_at) = CURRENT_DATE()
-- se 0, pubsub → pagerduty
```

---

## 7. Segurança e acessos

- **Service account dedicada** (`sa-coff-pipeline@projeto.iam`) que o Cloud Run impersona. Permissões mínimas:
  - `roles/storage.objectAdmin` apenas nos buckets `cdv-coff-raw` e `cdv-coff-processed` (não em todo o projeto).
  - `roles/bigquery.dataEditor` no dataset `cdv_coff` (não no projeto inteiro, não no `cdv_meta` se for separado).
  - `roles/secretmanager.secretAccessor` se o futuro trouxer alguma credencial (ver abaixo).
- **Workload Identity** acoplando a SA do Cloud Run ao job — sem JSON de service account no container, sem segredo em variável de ambiente.
- **Sem credenciais no código nem no `.env`**. Hoje o pipeline não consome nada autenticado (S3 do ONS é público), mas o padrão fica pronto para quando chegar a primeira fonte que exija token. Secrets vão para o **Secret Manager** e são montados no Cloud Run como variável de ambiente em runtime.
- **VPC Service Controls** opcional — não vejo ganho aqui porque os dados do ONS são públicos e o output não tem PII. Citar e descartar é mais honesto do que ativar e fingir cuidado.
- **Auditoria** — Cloud Audit Logs já registra toda chamada à API GCS/BigQuery feita pela SA. Suficiente para compliance básica sem instrumentação adicional.

---

## 8. Evolução incremental — roadmap em 3 etapas

Como sair do `python -m src.pipeline` rodando localmente e chegar até um stack maduro, sem rewrite. Cada etapa entrega valor por si só.

| Etapa | O que adicionar | Quando faz sentido | Esforço estimado |
|---|---|---|---|
| **Agora** | Cloud Scheduler + Cloud Run + GCS para CSVs e Parquet | Imediato — substitui execução manual em workstation. Pipeline já é determinístico e idempotente, está pronto para esse passo. | 2–3 dias |
| **Curto prazo (1 trimestre)** | Trocar destino de DuckDB → BigQuery + dashboard básico em Looker Studio | Quando alguém de negócio precisar consultar os dados sem pedir export para a engenharia. Trade-off do BigQuery (custo por TB lido) é desprezível com 364k linhas, mas vale instituir partitioning + clustering desde o dia 1 para escalar. | 1 semana |
| **Médio prazo (1+ ano)** | Cloud Composer (Airflow) + alertas estruturados em pipeline_runs + integração com outras fontes (CCEE, meteorológica) | Quando entrarem ≥ 3 pipelines interdependentes ou SLA por etapa virar requisito. Antes disso, Cloud Scheduler + Cloud Run continua sendo a resposta certa, e Airflow seria over-engineering caro. | 3–4 semanas |

O ponto importante é: **cada etapa preserva o trabalho da anterior**. O `extract.py`, `load.py`, `transform.py`, `models.py` continuam sendo os mesmos arquivos. O que muda em cada etapa é o invólucro (onde rodam, onde armazenam, quem dispara). Essa propriedade vem de manter o pipeline como módulos puros sem dependências de infraestrutura específica — e é justamente o tipo de decisão de arquitetura que paga juros compostos com o tempo.
