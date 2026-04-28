"""
Transformações SQL sobre as tabelas raw do DuckDB.

Paradigma ELT: os dados brutos já estão no banco (raw_usi, raw_detail);
aqui construímos as tabelas de staging + a fato final. Tudo via SQL — é
mais rápido, fica versionável no arquivo e facilita revisar no DBeaver
depois.

Saídas deste módulo:
    stg_detail_cdv   — dataset 2 filtrado para as 47 SPEs da Casa dos Ventos
                       e com a coluna `projeto` já anexada
    stg_usi_cdv      — dataset 1 filtrado para os 7 conjuntos da Casa dos Ventos
    fct_coff_spe     — LEFT JOIN de stg_detail_cdv com stg_usi_cdv
                       (1 linha por SPE por timestamp semi-horário)

A chave lógica do join é `nom_conjuntousina` (detail) ↔ `nom_usina` (usi),
ambos normalizados para UPPER/TRIM — o ONS não padroniza o casing e a gente
perde todas as linhas se confiar no que vem no arquivo.
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from ._db import connect as db_connect

logger = logging.getLogger(__name__)


# cache para o resumo final — populado durante o transform
TransformSummary = dict


def _load_spes_table(con: duckdb.DuckDBPyConnection, spes_csv: str | Path) -> int:
    """
    Carrega o CSV de-para SPE↔projeto↔ceg como tabela de referência.
    Re-cria sempre (tabela pequena, não dói reprocessar).

    `nom_projeto` é opcional no CSV — se não vier, usamos o próprio
    código como nome (fallback graceful para CSVs antigos sem essa coluna).
    """
    con.execute("DROP TABLE IF EXISTS ref_spes_cdv")
    csv_path = Path(spes_csv).as_posix()

    # detecta se o CSV tem `nom_projeto` antes de montar o SELECT.
    # read_csv_auto resolve qualquer ordem de colunas no header.
    cols_csv = {
        c.lower() for c in
        con.sql(f"SELECT * FROM read_csv_auto('{csv_path}', header=True) LIMIT 0").columns
    }
    nom_projeto_expr = "nom_projeto" if "nom_projeto" in cols_csv else "projeto AS nom_projeto"

    con.execute(
        f"""
        CREATE TABLE ref_spes_cdv AS
        SELECT
            projeto,
            {nom_projeto_expr},
            spe,
            ceg AS ceg_nucleo      -- no CSV a coluna chama só 'ceg', mas é o núcleo
        FROM read_csv_auto('{csv_path}', header=True)
        """
    )
    n = con.execute("SELECT COUNT(*) FROM ref_spes_cdv").fetchone()[0]
    n_proj = con.execute("SELECT COUNT(DISTINCT projeto) FROM ref_spes_cdv").fetchone()[0]
    logger.info("ref_spes_cdv carregada com %d SPEs em %d projetos", n, n_proj)
    return n


def _build_stg_detail(con: duckdb.DuckDBPyConnection) -> int:
    """
    Filtra raw_detail para as SPEs da CDV. Extrai o núcleo do CEG com regex
    (ex: 'EOL.CV.BA.037102-5.01' → '037102-5') e faz INNER JOIN com
    ref_spes_cdv para trazer o `projeto`.
    """
    con.execute(
        """
        CREATE OR REPLACE TABLE stg_detail_cdv AS
        WITH detail_com_nucleo AS (
            SELECT
                *,
                regexp_extract(ceg, '(\\d{6}-\\d)', 1) AS ceg_nucleo
            FROM raw_detail
        ),
        dedup AS (
            -- raro mas acontece: um mesmo (id_ons, din_instante) vindo 2x
            -- (geralmente quando o ONS republica o arquivo). Ficamos com a linha
            -- mais recente pelo _loaded_at.
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY id_ons, din_instante
                    ORDER BY _loaded_at DESC
                ) AS rn
            FROM detail_com_nucleo
        )
        SELECT
            d.id_subsistema,
            d.id_estado,
            d.nom_modalidadeoperacao,
            d.nom_conjuntousina,
            upper(trim(d.nom_conjuntousina))  AS complexo_join_key,
            d.nom_usina,
            d.id_ons                           AS id_ons_spe,
            d.ceg,
            d.ceg_nucleo,
            r.projeto,
            r.spe                              AS spe_codigo,
            d.din_instante,
            strftime(d.din_instante, '%Y-%m')  AS ano_mes,
            d.val_ventoverificado,
            d.flg_dadoventoinvalido,
            d.val_geracaoestimada,
            d.val_geracaoverificada
        FROM dedup d
        INNER JOIN ref_spes_cdv r
            ON d.ceg_nucleo = r.ceg_nucleo
        WHERE d.rn = 1
          AND (d.flg_dadoventoinvalido IS NULL OR d.flg_dadoventoinvalido = 0.0)
        """
    )
    n = con.execute("SELECT COUNT(*) FROM stg_detail_cdv").fetchone()[0]
    logger.info("stg_detail_cdv criada com %d linhas", n)
    return n


def _build_stg_usi(con: duckdb.DuckDBPyConnection) -> int:
    """
    Filtra raw_usi para os conjuntos que contêm SPEs da CDV.
    A lista de conjuntos é derivada dinamicamente do stg_detail_cdv
    (assim não hardcodamos os 7 nomes — se aparecer um 8º, já entra).
    """
    con.execute(
        """
        CREATE OR REPLACE TABLE stg_usi_cdv AS
        WITH conjuntos_cdv AS (
            SELECT DISTINCT complexo_join_key
            FROM stg_detail_cdv
        ),
        usi_norm AS (
            SELECT
                *,
                upper(trim(nom_usina)) AS complexo_join_key,
                ROW_NUMBER() OVER (
                    PARTITION BY id_ons, din_instante
                    ORDER BY _loaded_at DESC
                ) AS rn
            FROM raw_usi
        )
        SELECT
            u.id_subsistema,
            u.nom_subsistema,
            u.id_estado,
            u.nom_estado,
            u.nom_usina                AS nom_conjunto,
            u.complexo_join_key,
            u.id_ons                   AS id_ons_conjunto,
            u.din_instante,
            strftime(u.din_instante, '%Y-%m')  AS ano_mes,
            u.val_geracao,
            u.val_geracaolimitada,
            u.val_disponibilidade,
            u.val_geracaoreferencia,
            u.val_geracaoreferenciafinal,
            u.cod_razaorestricao,
            u.cod_origemrestricao,
            u.dsc_restricao
        FROM usi_norm u
        INNER JOIN conjuntos_cdv c USING (complexo_join_key)
        WHERE u.rn = 1
        """
    )
    n = con.execute("SELECT COUNT(*) FROM stg_usi_cdv").fetchone()[0]
    logger.info("stg_usi_cdv criada com %d linhas", n)
    return n


def _build_fato(con: duckdb.DuckDBPyConnection) -> int:
    """
    LEFT JOIN do staging de SPE com o staging de conjunto.
    Chave composta: complexo_join_key + din_instante.

    LEFT (e não INNER) porque em tese uma SPE pode ter um timestamp que o
    conjunto não tem — é raro mas acontece quando o ONS falha em consolidar.
    Assim não perdemos a leitura da SPE; só os campos do conjunto ficam NULL.
    """
    con.execute(
        """
        CREATE OR REPLACE TABLE fct_coff_spe AS
        SELECT
            d.projeto,
            d.ano_mes,
            d.complexo_join_key,
            d.nom_conjuntousina,
            d.nom_usina                AS nom_spe,
            d.spe_codigo,
            d.id_ons_spe,
            d.ceg,
            d.ceg_nucleo,
            d.id_subsistema,
            d.id_estado,
            d.nom_modalidadeoperacao,
            d.din_instante,

            -- métricas SPE (detail)
            d.val_ventoverificado,
            d.val_geracaoestimada,
            d.val_geracaoverificada,
            d.flg_dadoventoinvalido,

            -- métricas/atributos do conjunto (usi)
            u.nom_subsistema,
            u.nom_estado,
            u.id_ons_conjunto,
            u.val_geracao               AS val_geracao_conjunto,
            u.val_geracaolimitada       AS val_geracaolimitada_conjunto,
            u.val_disponibilidade       AS val_disponibilidade_conjunto,
            u.val_geracaoreferencia     AS val_geracaoreferencia_conjunto,
            u.val_geracaoreferenciafinal AS val_geracaoreferenciafinal_conjunto,
            u.cod_razaorestricao,
            u.cod_origemrestricao,
            u.dsc_restricao
        FROM stg_detail_cdv d
        LEFT JOIN stg_usi_cdv u
            ON d.complexo_join_key = u.complexo_join_key
           AND d.din_instante      = u.din_instante
        """
    )
    n = con.execute("SELECT COUNT(*) FROM fct_coff_spe").fetchone()[0]
    logger.info("fct_coff_spe criada com %d linhas", n)
    return n


def _join_quality_report(con: duckdb.DuckDBPyConnection) -> dict:
    """
    Métricas de qualidade do join:
    - quantos registros de SPE ficaram sem match no conjunto
    - quantas SPEs únicas foram encontradas
    - quantos conjuntos distintos
    """
    sem_match = con.execute(
        "SELECT COUNT(*) FROM fct_coff_spe WHERE id_ons_conjunto IS NULL"
    ).fetchone()[0]
    total = con.execute("SELECT COUNT(*) FROM fct_coff_spe").fetchone()[0]
    spes = con.execute(
        "SELECT COUNT(DISTINCT spe_codigo) FROM fct_coff_spe"
    ).fetchone()[0]
    conjuntos = con.execute(
        "SELECT COUNT(DISTINCT complexo_join_key) FROM stg_usi_cdv"
    ).fetchone()[0]
    spes_por_mes = [
        {"ano_mes": r[0], "spes": r[1]}
        for r in con.execute(
            "SELECT ano_mes, COUNT(DISTINCT spe_codigo) FROM fct_coff_spe "
            "GROUP BY ano_mes ORDER BY ano_mes"
        ).fetchall()
    ]
    return {
        "fct_rows_total": total,
        "fct_rows_sem_match_conjunto": sem_match,
        "fct_pct_sem_match": round((sem_match / total) * 100, 3) if total else 0.0,
        "spes_distintas_encontradas": spes,
        "conjuntos_distintos_encontrados": conjuntos,
        "spes_por_mes": spes_por_mes,
    }


def run_transform(db_path: str | Path, spes_csv: str | Path) -> dict:
    """
    Pipeline de transformação completo: ref → stg → fato → métricas de join.
    """
    logger.info("=== TRANSFORM: %s ===", db_path)
    summary = {}
    con = db_connect(db_path)
    try:
        summary["ref_spes"] = _load_spes_table(con, spes_csv)
        summary["stg_detail_rows"] = _build_stg_detail(con)
        summary["stg_usi_rows"]    = _build_stg_usi(con)
        summary["fct_rows"]        = _build_fato(con)
        summary["join_report"]     = _join_quality_report(con)
    finally:
        con.close()
    return summary
