"""
Carga dos CSVs brutos do ONS para dentro do DuckDB (camada raw).

Aqui a gente NÃO mexe nos dados — só traz pro banco do jeito que o ONS entregou.
A ideia é que a camada raw espelhe fielmente a fonte, e qualquer transformação
vive em transform.py. Isso dá reprocessamento barato: se alguém perceber um bug
de regra de negócio depois, não precisa baixar tudo de novo.

Os CSVs do ONS usam ';' como separador e UTF-8 como encoding (detectado via
amostras manuais — alguns datasets antigos do portal vinham em latin-1, mas
estes aqui são UTF-8 consistentemente).
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

import duckdb

from ._db import connect as db_connect

logger = logging.getLogger(__name__)


# colunas que esperamos encontrar em cada dataset. Se o ONS mudar o schema
# a carga vai reclamar na hora, o que é bom — melhor quebrar aqui do que silenciar.
EXPECTED_COLS = {
    "usi": {
        "id_subsistema", "nom_subsistema", "id_estado", "nom_estado",
        "nom_usina", "id_ons", "ceg", "din_instante",
        "val_geracao", "val_geracaolimitada", "val_disponibilidade",
        "val_geracaoreferencia", "val_geracaoreferenciafinal",
        "cod_razaorestricao", "cod_origemrestricao", "dsc_restricao",
    },
    "detail": {
        "id_subsistema", "id_estado", "nom_modalidadeoperacao",
        "nom_conjuntousina", "nom_usina", "id_ons", "ceg",
        "din_instante", "val_ventoverificado", "flg_dadoventoinvalido",
        "val_geracaoestimada", "val_geracaoverificada",
    },
}


_MONTH_RE = re.compile(r"_(\d{4})_(\d{2})\.csv$", re.IGNORECASE)


def _parse_year_month_from_name(path: Path) -> tuple[int, int]:
    """O padrão de nome é ..._YYYY_MM.csv. Extrai (ano, mes) a partir disso."""
    m = _MONTH_RE.search(path.name)
    if not m:
        raise ValueError(f"não consegui identificar ano/mês em {path.name}")
    return int(m.group(1)), int(m.group(2))


def _ensure_raw_table(con: duckdb.DuckDBPyConnection, table: str, dataset_type: str) -> None:
    """
    Cria a tabela raw se não existir, já com tipos razoáveis. Uso TEXT onde há
    risco de vir alguma string inesperada e converto depois em transform.py.
    """
    if dataset_type == "usi":
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {table} (
            id_subsistema               VARCHAR,
            nom_subsistema              VARCHAR,
            id_estado                   VARCHAR,
            nom_estado                  VARCHAR,
            nom_usina                   VARCHAR,
            id_ons                      VARCHAR,
            ceg                         VARCHAR,
            din_instante                TIMESTAMP,
            val_geracao                 DOUBLE,
            val_geracaolimitada         DOUBLE,
            val_disponibilidade         DOUBLE,
            val_geracaoreferencia       DOUBLE,
            val_geracaoreferenciafinal  DOUBLE,
            cod_razaorestricao          VARCHAR,
            cod_origemrestricao         VARCHAR,
            dsc_restricao               VARCHAR,
            -- colunas de controle (não vem do CSV)
            ano_mes_arquivo             VARCHAR,
            _loaded_at                  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    else:  # detail
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {table} (
            id_subsistema           VARCHAR,
            id_estado               VARCHAR,
            nom_modalidadeoperacao  VARCHAR,
            nom_conjuntousina       VARCHAR,
            nom_usina               VARCHAR,
            id_ons                  VARCHAR,
            ceg                     VARCHAR,
            din_instante            TIMESTAMP,
            val_ventoverificado     DOUBLE,
            flg_dadoventoinvalido   DOUBLE,
            val_geracaoestimada     DOUBLE,
            val_geracaoverificada   DOUBLE,
            ano_mes_arquivo         VARCHAR,
            _loaded_at              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    con.execute(ddl)


def _load_one_csv(
    con: duckdb.DuckDBPyConnection,
    csv_path: Path,
    table: str,
    dataset_type: str,
) -> int:
    """
    Carrega um CSV na tabela raw. Retorna o número de linhas inseridas.
    Idempotência: apaga linhas do mesmo ano_mes_arquivo antes de inserir.
    """
    year, month = _parse_year_month_from_name(csv_path)
    ano_mes = f"{year:04d}-{month:02d}"

    # lê o CSV via SQL read_csv_auto — mais portátil entre versões do
    # DuckDB Python do que con.read_csv(delim=...), que teve o nome do
    # parâmetro trocado entre versões.
    csv_posix = Path(csv_path).as_posix().replace("'", "''")
    rel = con.sql(
        f"""
        SELECT *
        FROM read_csv_auto('{csv_posix}', delim=';', header=True, sample_size=-1)
        """
    )

    cols_found = set(rel.columns)
    missing = EXPECTED_COLS[dataset_type] - cols_found
    if missing:
        # TODO: talvez transformar em ERROR hard ao invés de WARNING?
        # Por enquanto só avisa; se o ONS mudou alguma coluna, a gente vê o log.
        logger.warning("colunas faltando em %s: %s", csv_path.name, sorted(missing))

    # monta a lista de colunas do SELECT na ordem da tabela raw
    cols_order = [
        c for c in (
            "id_subsistema", "nom_subsistema", "id_estado", "nom_estado",
            "nom_usina", "id_ons", "ceg", "din_instante",
            "val_geracao", "val_geracaolimitada", "val_disponibilidade",
            "val_geracaoreferencia", "val_geracaoreferenciafinal",
            "cod_razaorestricao", "cod_origemrestricao", "dsc_restricao",
        ) if c in cols_found
    ] if dataset_type == "usi" else [
        c for c in (
            "id_subsistema", "id_estado", "nom_modalidadeoperacao",
            "nom_conjuntousina", "nom_usina", "id_ons", "ceg",
            "din_instante", "val_ventoverificado", "flg_dadoventoinvalido",
            "val_geracaoestimada", "val_geracaoverificada",
        ) if c in cols_found
    ]

    # DELETE antes de INSERT = idempotência. Se rodar 2x o mesmo mês, não duplica.
    con.execute(
        f"DELETE FROM {table} WHERE ano_mes_arquivo = ?",
        [ano_mes],
    )

    # registra o relation e insere com a coluna de controle
    con.register("__csv_tmp", rel)
    select_cols = ", ".join(cols_order)
    con.execute(
        f"""
        INSERT INTO {table} ({select_cols}, ano_mes_arquivo)
        SELECT {select_cols}, '{ano_mes}' FROM __csv_tmp
        """
    )
    con.unregister("__csv_tmp")

    inserted = con.execute(
        f"SELECT COUNT(*) FROM {table} WHERE ano_mes_arquivo = ?", [ano_mes]
    ).fetchone()[0]
    logger.info("load | %s | %s → %d linhas", csv_path.name, table, inserted)
    return inserted


def run_load(
    raw_dir: str | Path,
    db_path: str | Path,
    *,
    only_month: str | None = None,
) -> dict:
    """
    Varre `raw_dir/usi` e `raw_dir/detail` e carrega tudo no DuckDB.
    Retorna um dicionário resumo para o relatório de qualidade.

    `only_month` (formato YYYY-MM): se passado, carrega apenas o CSV daquele
    mês. O DELETE+INSERT por `ano_mes_arquivo` da carga já é idempotente
    por mês — combinado com esse filtro, fica trivial reprocessar só
    fevereiro/2026 (por exemplo) sem tocar nos outros meses já carregados.
    """
    raw_dir = Path(raw_dir)
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("=== LOAD: %s → %s ===", raw_dir, db_path)
    if only_month:
        logger.info("modo reprocessamento parcial: apenas %s", only_month)

    summary = {"raw_usi": 0, "raw_detail": 0, "files": []}

    con = db_connect(db_path)
    try:
        _ensure_raw_table(con, "raw_usi", "usi")
        _ensure_raw_table(con, "raw_detail", "detail")

        for dataset_type, table in (("usi", "raw_usi"), ("detail", "raw_detail")):
            folder = raw_dir / dataset_type
            if not folder.exists():
                logger.warning("pasta %s não existe — pulando", folder)
                continue
            csvs = sorted(folder.glob("*.csv"))
            if only_month:
                ym_token = only_month.replace("-", "_")
                csvs = [c for c in csvs if ym_token in c.name]
            if not csvs:
                logger.warning("nenhum CSV em %s (filtro=%s)", folder, only_month)
                continue
            for csv_path in csvs:
                n = _load_one_csv(con, csv_path, table, dataset_type)
                summary[table] += n
                summary["files"].append({
                    "file": csv_path.name,
                    "table": table,
                    "rows": n,
                })

        # totais para sanity check
        totals = con.execute(
            "SELECT 'raw_usi' AS t, COUNT(*) FROM raw_usi "
            "UNION ALL SELECT 'raw_detail', COUNT(*) FROM raw_detail"
        ).fetchall()
        for name, total in totals:
            logger.info("tabela %s: %s linhas", name, f"{total:,}")

    finally:
        con.close()

    return summary
