"""
Modelagem dimensional sobre os dados de constrained-off.

Constrói um star schema sobre o banco que `transform.py` populou em
data/coff_cdv.duckdb. As staging tables (stg_detail_cdv, stg_usi_cdv) e a
fato de "trabalho" (fct_coff_spe) são as fontes — aqui só rebatizamos
chaves naturais em surrogate keys e enxugamos a estrutura para consumo
analítico.

Saídas:
    dim_tempo       — sequência completa de semi-horas do período
    dim_projeto     — 7 projetos da Casa dos Ventos
    dim_conjunto    — 7 complexos eólicos
    dim_spe         — 47 SPEs (incluindo a RAF11 sem dados operacionais)
    dim_restricao   — combinações de razão+origem+descrição + sk=0 'sem restrição'
    fato_coff       — fato final, 1 linha por (sk_tempo, sk_spe)

Tudo via SQL puro dentro do DuckDB — paradigma ELT.
"""

from __future__ import annotations

import logging
from calendar import monthrange
from pathlib import Path

import duckdb

from ._db import connect as db_connect

logger = logging.getLogger(__name__)


def _bordas_periodo(start_month: str, end_month: str) -> tuple[str, str]:
    """
    Converte 'YYYY-MM' (vindo do .env) em (inicio, fim) de timestamp para o
    generate_series da dim_tempo. Início é o primeiro dia do start_month às
    00:00; fim é o último dia do end_month às 23:30 (semi-hora final do mês).
    """
    ano_i, mes_i = (int(x) for x in start_month.split("-"))
    ano_f, mes_f = (int(x) for x in end_month.split("-"))
    ultimo_dia = monthrange(ano_f, mes_f)[1]
    inicio = f"{ano_i:04d}-{mes_i:02d}-01 00:00:00"
    fim    = f"{ano_f:04d}-{mes_f:02d}-{ultimo_dia:02d} 23:30:00"
    return inicio, fim


def criar_schema_dimensional(con: duckdb.DuckDBPyConnection) -> None:
    """
    Executa todos os DDLs. CREATE OR REPLACE garante que rerun é seguro:
    a tabela cai e volta vazia, depois cada popular_* a preenche.

    A ordem dos CREATE não importa (não há FK declarada — o DuckDB não
    exige FK física, e a integridade é validada via _checks_integridade).
    """
    con.execute("""
        CREATE OR REPLACE TABLE dim_tempo (
            sk_tempo        INTEGER PRIMARY KEY,
            din_instante    TIMESTAMP NOT NULL,
            data            DATE NOT NULL,
            ano             INTEGER NOT NULL,
            mes             INTEGER NOT NULL,
            dia             INTEGER NOT NULL,
            hora            INTEGER NOT NULL,
            minuto          INTEGER NOT NULL,
            dia_semana      INTEGER NOT NULL,
            nom_dia_semana  VARCHAR NOT NULL,
            ano_mes         VARCHAR NOT NULL,
            semestre        INTEGER NOT NULL,
            trimestre       INTEGER NOT NULL,
            is_fim_semana   BOOLEAN NOT NULL
        )
    """)

    con.execute("""
        CREATE OR REPLACE TABLE dim_projeto (
            sk_projeto  INTEGER PRIMARY KEY,
            projeto     VARCHAR NOT NULL UNIQUE,
            nom_projeto VARCHAR NOT NULL
        )
    """)

    con.execute("""
        CREATE OR REPLACE TABLE dim_conjunto (
            sk_conjunto         INTEGER PRIMARY KEY,
            complexo_join_key   VARCHAR NOT NULL UNIQUE,
            id_ons_conjunto     VARCHAR,
            nom_conjunto        VARCHAR NOT NULL,
            id_subsistema       VARCHAR,
            nom_subsistema      VARCHAR,
            id_estado           VARCHAR,
            nom_estado          VARCHAR
        )
    """)

    con.execute("""
        CREATE OR REPLACE TABLE dim_spe (
            sk_spe                  INTEGER PRIMARY KEY,
            id_ons_spe              VARCHAR,
            spe_codigo              VARCHAR NOT NULL,
            nom_spe                 VARCHAR,
            ceg                     VARCHAR,
            ceg_nucleo              VARCHAR NOT NULL,
            nom_modalidadeoperacao  VARCHAR,
            id_estado               VARCHAR,
            nom_estado              VARCHAR,
            sk_conjunto             INTEGER,
            sk_projeto              INTEGER NOT NULL,
            -- campos SCD Tipo 2:
            dt_inicio_vigencia      DATE NOT NULL,
            dt_fim_vigencia         DATE,
            is_current              BOOLEAN NOT NULL DEFAULT TRUE
        )
    """)

    con.execute("""
        CREATE OR REPLACE TABLE dim_restricao (
            sk_restricao        INTEGER PRIMARY KEY,
            cod_razaorestricao  VARCHAR,
            cod_origemrestricao VARCHAR,
            dsc_restricao       VARCHAR,
            tem_restricao       BOOLEAN NOT NULL
        )
    """)

    # PK composta (sk_tempo, sk_spe) — 1 SPE só pode ter 1 leitura por
    # semi-hora. Se duplicar, é bug a montante e o INSERT vai estourar.
    con.execute("""
        CREATE OR REPLACE TABLE fato_coff (
            sk_tempo            INTEGER NOT NULL,
            sk_spe              INTEGER NOT NULL,
            sk_conjunto         INTEGER NOT NULL,
            sk_restricao        INTEGER NOT NULL,

            val_ventoverificado     DOUBLE,
            val_geracaoestimada     DOUBLE,
            val_geracaoverificada   DOUBLE,

            val_geracao_conjunto                DOUBLE,
            val_geracaolimitada_conjunto        DOUBLE,
            val_disponibilidade_conjunto        DOUBLE,
            val_geracaoreferencia_conjunto      DOUBLE,
            val_geracaoreferenciafinal_conjunto DOUBLE,

            PRIMARY KEY (sk_tempo, sk_spe)
        )
    """)
    logger.info("schema dimensional criado: 5 dims + 1 fato")


def popular_dim_tempo(
    con: duckdb.DuckDBPyConnection,
    start_month: str,
    end_month: str,
) -> int:
    """
    Gera a sequência completa de semi-horas da janela [start_month, end_month]
    via generate_series. A janela vem do .env (START_MONTH/END_MONTH) — a dim
    acompanha automaticamente qualquer reconfiguração da janela do pipeline.

    A SK é o próprio ROW_NUMBER ordenado pelo timestamp — chave estável,
    crescente, sem gaps. Para a janela default (out/2025–mar/2026), são
    182 dias × 48 semi-horas = 8.736 linhas.
    """
    inicio, fim = _bordas_periodo(start_month, end_month)
    con.execute(f"""
        INSERT INTO dim_tempo
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY ts) AS INTEGER) AS sk_tempo,
            ts                                        AS din_instante,
            CAST(ts AS DATE)                          AS data,
            CAST(EXTRACT(YEAR  FROM ts) AS INTEGER)   AS ano,
            CAST(EXTRACT(MONTH FROM ts) AS INTEGER)   AS mes,
            CAST(EXTRACT(DAY   FROM ts) AS INTEGER)   AS dia,
            CAST(EXTRACT(HOUR  FROM ts) AS INTEGER)   AS hora,
            CAST(EXTRACT(MINUTE FROM ts) AS INTEGER)  AS minuto,
            CAST(EXTRACT(ISODOW FROM ts) - 1 AS INTEGER) AS dia_semana,
            CASE EXTRACT(ISODOW FROM ts)
                WHEN 1 THEN 'Segunda'
                WHEN 2 THEN 'Terça'
                WHEN 3 THEN 'Quarta'
                WHEN 4 THEN 'Quinta'
                WHEN 5 THEN 'Sexta'
                WHEN 6 THEN 'Sábado'
                ELSE        'Domingo'
            END                                       AS nom_dia_semana,
            strftime(ts, '%Y-%m')                     AS ano_mes,
            CAST(CASE WHEN EXTRACT(MONTH FROM ts) <= 6 THEN 1 ELSE 2 END AS INTEGER) AS semestre,
            CAST(CEIL(EXTRACT(MONTH FROM ts) / 3.0) AS INTEGER) AS trimestre,
            (EXTRACT(ISODOW FROM ts) IN (6, 7))       AS is_fim_semana
        FROM (
            SELECT UNNEST(generate_series(
                TIMESTAMP '{inicio}',
                TIMESTAMP '{fim}',
                INTERVAL 30 MINUTES
            )) AS ts
        )
    """)
    n = con.execute("SELECT COUNT(*) FROM dim_tempo").fetchone()[0]
    logger.info("dim_tempo: %d linhas (janela %s → %s)", n, start_month, end_month)
    return n


def popular_dim_projeto(con: duckdb.DuckDBPyConnection) -> int:
    """
    Popula a partir de ref_spes_cdv (que veio do CSV de SPEs).
    SK = posição na ordem alfabética do código. A chave natural `projeto`
    é UNIQUE — só quem está aqui pode aparecer em dim_spe.sk_projeto.

    Se o CSV ganhar um 8º projeto amanhã, ele entra automaticamente nessa
    dimensão na próxima execução — sem mexer em código.
    """
    con.execute(
        """
        INSERT INTO dim_projeto
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY projeto) AS INTEGER) AS sk_projeto,
            projeto,
            nom_projeto
        FROM (
            SELECT DISTINCT projeto, nom_projeto
            FROM ref_spes_cdv
        )
        """
    )
    n = con.execute("SELECT COUNT(*) FROM dim_projeto").fetchone()[0]
    logger.info("dim_projeto: %d linhas", n)
    return n


def popular_dim_conjunto(con: duckdb.DuckDBPyConnection) -> int:
    """
    Os 7 complexos da CDV. Os atributos descritivos (subsistema, estado)
    são estáveis dentro do período — uso ANY_VALUE só para reduzir o
    grano semi-horário do stg_usi_cdv para 1 linha por conjunto.
    """
    con.execute("""
        INSERT INTO dim_conjunto
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY complexo_join_key) AS INTEGER) AS sk_conjunto,
            complexo_join_key,
            id_ons_conjunto,
            nom_conjunto,
            id_subsistema,
            nom_subsistema,
            id_estado,
            nom_estado
        FROM (
            SELECT
                complexo_join_key,
                ANY_VALUE(id_ons_conjunto) AS id_ons_conjunto,
                ANY_VALUE(nom_conjunto)    AS nom_conjunto,
                ANY_VALUE(id_subsistema)   AS id_subsistema,
                ANY_VALUE(nom_subsistema)  AS nom_subsistema,
                ANY_VALUE(id_estado)       AS id_estado,
                ANY_VALUE(nom_estado)      AS nom_estado
            FROM stg_usi_cdv
            GROUP BY complexo_join_key
        )
    """)
    n = con.execute("SELECT COUNT(*) FROM dim_conjunto").fetchone()[0]
    logger.info("dim_conjunto: %d linhas (esperado: 7)", n)
    return n


def popular_dim_spe(con: duckdb.DuckDBPyConnection, dt_inicio_vigencia: str) -> int:
    """
    Popula dim_spe com SCD Tipo 2 *preparado* (campos de vigência existem),
    mas com 1 versão por SPE neste período — `nom_modalidadeoperacao` ficou
    estável nos 6 meses observados, então não houve evento histórico para
    abrir uma 2ª versão.

    Fonte primária: ref_spes_cdv (47 linhas, é a "lista oficial" da CDV).
    Atributos do ONS (nom_spe, id_ons_spe, ceg, modalidade) entram via
    LEFT JOIN com stg_detail_cdv. SPE sem dados (RAF11) fica com esses
    campos NULL — é a forma honesta de dizer "ela existe na carteira da
    CDV mas o ONS ainda não publica dados dela".

    sk_conjunto: para SPEs com dados, vem direto do complexo do ONS. Para
    a RAF11 (sem dados), deduzo pelo conjunto majoritário do projeto dela
    (TGR → CONJ. SERRA DO TIGRE) — assim ela fica linkável à dim_conjunto
    sem precisar de exceção em consultas.

    `dt_inicio_vigencia` é o primeiro dia da janela do pipeline (vindo do
    .env). Para o range default, é 2025-10-01.
    """
    con.execute(f"""
        INSERT INTO dim_spe
        WITH atributos_ons AS (
            -- 1 linha por SPE com os atributos descritivos vindos do ONS.
            -- ANY_VALUE é seguro porque essas colunas não variam dentro
            -- do ceg_nucleo no período observado.
            SELECT
                ceg_nucleo,
                ANY_VALUE(id_ons_spe)              AS id_ons_spe,
                ANY_VALUE(nom_usina)               AS nom_spe,
                ANY_VALUE(ceg)                     AS ceg,
                ANY_VALUE(nom_modalidadeoperacao)  AS nom_modalidadeoperacao,
                ANY_VALUE(id_estado)               AS id_estado,
                ANY_VALUE(complexo_join_key)       AS complexo_join_key
            FROM stg_detail_cdv
            GROUP BY ceg_nucleo
        ),
        conjunto_por_projeto AS (
            -- Para SPEs sem dados (RAF11), deduzo o complexo a partir das
            -- demais SPEs do mesmo projeto que TÊM dados. Funciona porque
            -- 1 projeto da CDV = 1 conjunto do ONS.
            SELECT
                r.projeto,
                ANY_VALUE(a.complexo_join_key) AS complexo_join_key
            FROM ref_spes_cdv r
            JOIN atributos_ons a USING (ceg_nucleo)
            GROUP BY r.projeto
        )
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY r.projeto, r.spe) AS INTEGER) AS sk_spe,
            a.id_ons_spe,
            r.spe                              AS spe_codigo,
            a.nom_spe,
            a.ceg,
            r.ceg_nucleo,
            a.nom_modalidadeoperacao,
            a.id_estado,
            c.nom_estado,
            c.sk_conjunto,
            p.sk_projeto,
            DATE '{dt_inicio_vigencia}'        AS dt_inicio_vigencia,
            CAST(NULL AS DATE)                 AS dt_fim_vigencia,
            TRUE                               AS is_current
        FROM ref_spes_cdv r
        LEFT JOIN atributos_ons       a  USING (ceg_nucleo)
        LEFT JOIN conjunto_por_projeto cp ON cp.projeto = r.projeto
        LEFT JOIN dim_conjunto        c  ON c.complexo_join_key
                                          = COALESCE(a.complexo_join_key, cp.complexo_join_key)
        LEFT JOIN dim_projeto         p  ON p.projeto = r.projeto
    """)
    n = con.execute("SELECT COUNT(*) FROM dim_spe").fetchone()[0]
    sem_dados = con.execute(
        "SELECT COUNT(*) FROM dim_spe WHERE id_ons_spe IS NULL"
    ).fetchone()[0]
    logger.info(
        "dim_spe: %d linhas (esperado: 47, sendo %d SPE sem dados operacionais — RAF11)",
        n, sem_dados,
    )
    return n


def popular_dim_restricao(con: duckdb.DuckDBPyConnection) -> int:
    """
    Dimensão degenerada de razão+origem+descrição. A linha sk=0 é a
    convenção de "sem restrição ativa" — ~59% das linhas da fato caem
    nela porque, na maior parte do tempo, o COFF não está sendo aplicado.

    O sk=0 é hardcoded; as demais SKs começam em 1 e vêm de DISTINCT.
    """
    con.execute("""
        INSERT INTO dim_restricao
        SELECT 0, NULL, NULL, NULL, FALSE
        UNION ALL
        SELECT
            CAST(ROW_NUMBER() OVER (
                ORDER BY cod_razaorestricao, cod_origemrestricao, dsc_restricao
            ) AS INTEGER) AS sk_restricao,
            cod_razaorestricao,
            cod_origemrestricao,
            dsc_restricao,
            TRUE                                AS tem_restricao
        FROM (
            SELECT DISTINCT
                cod_razaorestricao,
                cod_origemrestricao,
                dsc_restricao
            FROM fct_coff_spe
            WHERE cod_razaorestricao  IS NOT NULL
               OR cod_origemrestricao IS NOT NULL
               OR dsc_restricao       IS NOT NULL
        )
    """)
    n = con.execute("SELECT COUNT(*) FROM dim_restricao").fetchone()[0]
    logger.info("dim_restricao: %d linhas (incluindo sk=0 'sem restrição')", n)
    return n


def popular_fato_coff(con: duckdb.DuckDBPyConnection) -> int:
    """
    Substitui chaves naturais de fct_coff_spe por SKs.

    - sk_tempo: bate via din_instante (TIMESTAMP).
    - sk_spe:   bate via ceg_nucleo + is_current = TRUE.
    - sk_conjunto: bate via complexo_join_key. Como o LEFT JOIN do
                  transform pode (em tese) ter gerado linhas sem complexo,
                  uso COALESCE com s.sk_conjunto da dim_spe como fallback.
    - sk_restricao: NULLs caem na sk=0; valores conhecidos joinam por
                   IS NOT DISTINCT FROM (NULL-safe equality).
    """
    con.execute("""
        INSERT INTO fato_coff
        SELECT
            t.sk_tempo,
            s.sk_spe,
            COALESCE(c.sk_conjunto, s.sk_conjunto) AS sk_conjunto,
            COALESCE(r.sk_restricao, 0)            AS sk_restricao,

            f.val_ventoverificado,
            f.val_geracaoestimada,
            f.val_geracaoverificada,

            f.val_geracao_conjunto,
            f.val_geracaolimitada_conjunto,
            f.val_disponibilidade_conjunto,
            f.val_geracaoreferencia_conjunto,
            f.val_geracaoreferenciafinal_conjunto
        FROM fct_coff_spe f
        INNER JOIN dim_tempo t      ON t.din_instante = f.din_instante
        INNER JOIN dim_spe   s      ON s.ceg_nucleo  = f.ceg_nucleo
                                    AND s.is_current
        LEFT  JOIN dim_conjunto c   ON c.complexo_join_key = f.complexo_join_key
        LEFT  JOIN dim_restricao r
            ON r.cod_razaorestricao  IS NOT DISTINCT FROM f.cod_razaorestricao
           AND r.cod_origemrestricao IS NOT DISTINCT FROM f.cod_origemrestricao
           AND r.dsc_restricao       IS NOT DISTINCT FROM f.dsc_restricao
           AND r.tem_restricao       = TRUE
    """)
    n = con.execute("SELECT COUNT(*) FROM fato_coff").fetchone()[0]
    logger.info("fato_coff: %d linhas", n)
    return n


def _checks_integridade(con: duckdb.DuckDBPyConnection) -> dict:
    """
    Integridade referencial — DuckDB não declara FK física, então valido
    aqui. Cada query DEVE retornar 0; qualquer valor > 0 vira WARNING no
    log e fica registrado no quality_report.
    """
    queries = {
        "fato_sem_sk_tempo":     "SELECT COUNT(*) FROM fato_coff f LEFT JOIN dim_tempo     t ON f.sk_tempo=t.sk_tempo         WHERE t.sk_tempo IS NULL",
        "fato_sem_sk_spe":       "SELECT COUNT(*) FROM fato_coff f LEFT JOIN dim_spe       s ON f.sk_spe=s.sk_spe             WHERE s.sk_spe IS NULL",
        "fato_sem_sk_conjunto":  "SELECT COUNT(*) FROM fato_coff f LEFT JOIN dim_conjunto  c ON f.sk_conjunto=c.sk_conjunto   WHERE c.sk_conjunto IS NULL",
        "fato_sem_sk_restricao": "SELECT COUNT(*) FROM fato_coff f LEFT JOIN dim_restricao r ON f.sk_restricao=r.sk_restricao WHERE r.sk_restricao IS NULL",
        "dim_spe_sem_sk_projeto":  "SELECT COUNT(*) FROM dim_spe WHERE sk_projeto  IS NULL",
        "dim_spe_sem_sk_conjunto": "SELECT COUNT(*) FROM dim_spe WHERE sk_conjunto IS NULL AND is_current",
    }
    out = {}
    for label, sql in queries.items():
        n = con.execute(sql).fetchone()[0]
        out[label] = n
        if n > 0:
            logger.warning("[check] %s: %d violações", label, n)
        else:
            logger.info("[check] %s: ok", label)
    return out


def run_model(
    db_path: str | Path,
    spes_csv_path: str | Path | None = None,
    start_month: str = "2025-10",
    end_month: str = "2026-03",
) -> dict:
    """
    Ponto de entrada da modelagem dimensional. Constrói as 5 dimensões e
    a fato a partir das tabelas que `run_transform` deixou prontas.

    Pré-condição: fct_coff_spe, stg_detail_cdv, stg_usi_cdv e ref_spes_cdv
    já existem no DuckDB (run_transform foi executado).

    `start_month` / `end_month` (formato YYYY-MM) definem a janela coberta
    pela dim_tempo e o `dt_inicio_vigencia` do SCD2 da dim_spe. Os defaults
    refletem o período padrão; em produção, vêm do .env via pipeline.py.

    `spes_csv_path` está na assinatura por simetria com run_transform, mas
    não é usado aqui: ref_spes_cdv já está carregada no banco.
    """
    logger.info("=== MODEL: %s (janela %s → %s) ===", db_path, start_month, end_month)
    inicio, _ = _bordas_periodo(start_month, end_month)
    dt_vigencia_spe = inicio[:10]  # 'YYYY-MM-DD'

    summary: dict = {}
    con = db_connect(db_path)
    try:
        criar_schema_dimensional(con)
        # ordem importa: fato precisa das dims; dim_spe precisa de
        # dim_conjunto e dim_projeto.
        summary["dim_tempo"]     = popular_dim_tempo(con, start_month, end_month)
        summary["dim_projeto"]   = popular_dim_projeto(con)
        summary["dim_conjunto"]  = popular_dim_conjunto(con)
        summary["dim_spe"]       = popular_dim_spe(con, dt_vigencia_spe)
        summary["dim_restricao"] = popular_dim_restricao(con)
        summary["fato_coff"]     = popular_fato_coff(con)
        summary["checks_integridade"] = _checks_integridade(con)
    finally:
        con.close()
    return summary
