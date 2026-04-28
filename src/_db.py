"""
Helper centralizado para abrir conexão com o DuckDB.

Por que existe: o transform faz window functions (ROW_NUMBER OVER) sobre
~9M linhas em raw_detail. Sem limite de memória declarado, o DuckDB tenta
processar tudo em RAM e estoura em máquinas com pouca memória livre. Com
`memory_limit` setado, ele faz spill em disco no `temp_directory` e
processa sem reclamar. É a configuração recomendada quando o DuckDB roda
em workstation, não em servidor dedicado.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)


def connect(db_path: str | Path, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """
    Abre conexão com o DuckDB já configurada para spill em disco.

    O temp_directory fica ao lado do banco, em `data/.duckdb_tmp`. Se o
    pipeline cair no meio, o DuckDB limpa esse diretório no próximo run.
    """
    db_path = Path(db_path)
    tmp_dir = db_path.parent / ".duckdb_tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)

    # 2GB é deliberadamente baixo: força spill cedo para o temp_directory.
    # Window functions sobre raw_detail (9M linhas) consomem MUITA memória
    # se DuckDB tentar tudo em RAM e estoura na primeira leitura. Apertar
    # esse limite resolve em workstations com pouca RAM livre.
    memory_limit = os.getenv("DUCKDB_MEMORY_LIMIT", "2GB")
    threads      = os.getenv("DUCKDB_THREADS", "2")

    logger.info(
        "DuckDB conectado: %s (read_only=%s, memory_limit=%s, threads=%s)",
        db_path, read_only, memory_limit, threads,
    )
    logger.debug("temp_directory: %s", tmp_dir)

    return duckdb.connect(
        str(db_path),
        read_only=read_only,
        config={
            "memory_limit": memory_limit,
            "threads": threads,
            "temp_directory": str(tmp_dir),
        },
    )
