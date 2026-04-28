"""
Orquestrador do pipeline COFF Casa dos Ventos.

Sequência:
    1. extract  → baixa CSVs do ONS (ou usa cache local)
    2. load     → insere no DuckDB como raw_usi / raw_detail
    3. transform→ gera stg_detail_cdv, stg_usi_cdv, fct_coff_spe
    4. model    → constrói o star schema (5 dims + fato_coff)
    5. export   → escreve Parquet particionado em data/processed/
    6. report   → grava quality_report.json

Entre etapas, guards de pré-condição validam que a etapa anterior produziu
o resultado esperado — falha rápido em vez de propagar erro pra frente.

Rode com:  python -m src.pipeline

Variáveis de ambiente opcionais:
    REPROCESS_MONTH=YYYY-MM   Reprocessa apenas esse mês (extract + load)
    FORCE_DOWNLOAD=true       Força re-download mesmo com cache hit
    LOG_LEVEL=DEBUG           Log mais verboso pra debug
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import time
from calendar import monthrange
from datetime import date, datetime
from pathlib import Path

from dotenv import load_dotenv

# quando chamado como `python -m src.pipeline` isso funciona de cara;
# quando chamado como `python src/pipeline.py` a gente acerta o path manualmente
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from src._db import connect as db_connect
    from src.extract import run_extract
    from src.load import run_load
    from src.transform import run_transform
    from src.models import run_model
    from src.validate import run_validate
else:
    from ._db import connect as db_connect
    from .extract import run_extract
    from .load import run_load
    from .transform import run_transform
    from .models import run_model
    from .validate import run_validate


PIPELINE_VERSION = "1.0"

logger = logging.getLogger("coff_cdv")


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

def _setup_logging(log_dir: Path, level: str) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"pipeline_{date.today().isoformat()}.log"

    root = logging.getLogger()
    # remove handlers anteriores — importante quando se re-roda no mesmo processo
    for h in list(root.handlers):
        root.removeHandler(h)

    root.setLevel(level)
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Windows console pode estar em cp1252 e quebrar com acentos/emojis.
    # força o stdout a UTF-8 quando possível.
    try:
        sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    except Exception:
        pass

    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(sh)
    root.addHandler(fh)

    # o requests/urllib3 é um pouco ruidoso em DEBUG
    logging.getLogger("urllib3").setLevel(logging.WARNING)


# ---------------------------------------------------------------------------
# Validação de config — fail fast no startup
# ---------------------------------------------------------------------------

_VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
_MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def _validar_config(cfg: dict) -> None:
    """
    Falha rápido com mensagem clara se a configuração estiver errada.
    Muito melhor do que o pipeline quebrar no meio com KeyError críptico
    depois de já ter baixado 200 MB de CSV.

    Levanta SystemExit(1) com mensagem descritiva. Cria diretórios que
    podem ser criados (raw, processed, log dir).
    """
    erros: list[str] = []

    for var in ("start_month", "end_month"):
        valor = cfg[var]
        if not _MONTH_RE.match(valor):
            erros.append(
                f"{var.upper()}={valor!r} está no formato errado — "
                f"esperado YYYY-MM (ex: '2025-10')"
            )

    if not erros:
        # ordem cronológica
        if cfg["start_month"] > cfg["end_month"]:
            erros.append(
                f"START_MONTH ({cfg['start_month']}) é posterior a "
                f"END_MONTH ({cfg['end_month']}) — janela inválida"
            )

    if cfg["log_level"] not in _VALID_LOG_LEVELS:
        erros.append(
            f"LOG_LEVEL={cfg['log_level']!r} inválido — "
            f"esperado um de {sorted(_VALID_LOG_LEVELS)}"
        )

    spes_csv: Path = cfg["spes_csv"]
    if not spes_csv.exists():
        erros.append(f"SPES_CSV={spes_csv} — arquivo não encontrado")

    # diretórios que dá pra criar — não é erro, é só garantir que existem
    for label in ("raw_dir", "processed_dir", "log_dir"):
        path: Path = cfg[label]
        path.mkdir(parents=True, exist_ok=True)

    db_parent: Path = cfg["db_path"].parent
    try:
        db_parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        erros.append(
            f"DB_PATH={cfg['db_path']} — não foi possível criar o diretório pai: {exc}"
        )

    # REPROCESS_MONTH é opcional — se vier, valida formato e checa se está
    # dentro da janela.
    rm = cfg.get("reprocess_month")
    if rm:
        if not _MONTH_RE.match(rm):
            erros.append(
                f"REPROCESS_MONTH={rm!r} no formato errado — esperado YYYY-MM"
            )
        elif not (cfg["start_month"] <= rm <= cfg["end_month"]):
            erros.append(
                f"REPROCESS_MONTH={rm} fora da janela "
                f"[{cfg['start_month']}, {cfg['end_month']}]"
            )

    # COMPLETUDE_THRESHOLD: float em [0, 100]. Já chega convertido como float
    # no cfg — aqui só valido a faixa.
    ct = cfg.get("completude_threshold")
    if ct is None or not (0.0 <= ct <= 100.0):
        erros.append(
            f"COMPLETUDE_THRESHOLD={ct} fora da faixa [0, 100]"
        )

    # FRESHNESS_MES: formato YYYY-MM e dentro da janela.
    fm = cfg.get("freshness_mes")
    if fm:
        if not _MONTH_RE.match(fm):
            erros.append(
                f"FRESHNESS_MES={fm!r} no formato errado — esperado YYYY-MM"
            )
        elif not (cfg["start_month"] <= fm <= cfg["end_month"]):
            erros.append(
                f"FRESHNESS_MES={fm} fora da janela "
                f"[{cfg['start_month']}, {cfg['end_month']}]"
            )

    if erros:
        for e in erros:
            logger.critical("config inválida: %s", e)
        logger.critical(
            "abortando — corrija o .env e tente de novo. "
            "Variáveis encontradas: %s",
            {k: str(v) for k, v in cfg.items() if k != "spes_csv"},
        )
        sys.exit(1)


# ---------------------------------------------------------------------------
# Guards de pré-condição entre etapas
# ---------------------------------------------------------------------------

def _meses_entre(start_month: str, end_month: str) -> list[str]:
    """Lista 'YYYY-MM' inclusiva entre start e end."""
    ys, ms = map(int, start_month.split("-"))
    ye, me = map(int, end_month.split("-"))
    cur = date(ys, ms, 1)
    fim = date(ye, me, 1)
    out: list[str] = []
    while cur <= fim:
        out.append(f"{cur.year:04d}-{cur.month:02d}")
        cur = date(cur.year + 1, 1, 1) if cur.month == 12 else date(cur.year, cur.month + 1, 1)
    return out


def _guard_raw_carregado(db_path: Path, start_month: str, end_month: str) -> dict:
    """
    Verifica que raw_usi e raw_detail têm dados para cada mês do período.
    Levanta RuntimeError se algum mês tem 0 linhas (provável: load não rodou
    para aquele mês ou o CSV veio vazio).
    """
    esperados = _meses_entre(start_month, end_month)
    con = db_connect(db_path, read_only=True)
    try:
        rows = dict(con.execute(
            "SELECT ano_mes_arquivo, COUNT(*) FROM raw_detail GROUP BY 1"
        ).fetchall())
        meses_ausentes = [m for m in esperados if rows.get(m, 0) == 0]
        rows_usi = dict(con.execute(
            "SELECT ano_mes_arquivo, COUNT(*) FROM raw_usi GROUP BY 1"
        ).fetchall())
        meses_ausentes_usi = [m for m in esperados if rows_usi.get(m, 0) == 0]
    finally:
        con.close()

    detalhe = {
        "esperados": esperados,
        "raw_detail_meses_vazios": meses_ausentes,
        "raw_usi_meses_vazios": meses_ausentes_usi,
    }
    if meses_ausentes or meses_ausentes_usi:
        logger.error(
            "[guard] raw_carregado FALHOU: detail vazio em %s | usi vazio em %s",
            meses_ausentes, meses_ausentes_usi,
        )
        raise RuntimeError(
            f"raw não carregado para todos os meses esperados. Detalhe: {detalhe}"
        )
    logger.info("[guard] raw_carregado: ok (%d meses presentes)", len(esperados))
    return detalhe


def _guard_staging_pronto(db_path: Path) -> dict:
    """
    Verifica que stg_detail_cdv, stg_usi_cdv e fct_coff_spe foram populadas
    antes do model rodar.
    """
    con = db_connect(db_path, read_only=True)
    try:
        n_detail = con.execute("SELECT COUNT(*) FROM stg_detail_cdv").fetchone()[0]
        n_usi    = con.execute("SELECT COUNT(*) FROM stg_usi_cdv").fetchone()[0]
        n_fct    = con.execute("SELECT COUNT(*) FROM fct_coff_spe").fetchone()[0]
        n_conj   = con.execute(
            "SELECT COUNT(DISTINCT complexo_join_key) FROM stg_usi_cdv"
        ).fetchone()[0]
    finally:
        con.close()

    detalhe = {
        "stg_detail_cdv_rows": n_detail,
        "stg_usi_cdv_rows":    n_usi,
        "fct_coff_spe_rows":   n_fct,
        "conjuntos_distintos": n_conj,
    }
    if n_fct == 0 or n_detail == 0 or n_usi == 0:
        logger.error("[guard] staging_pronto FALHOU: %s", detalhe)
        raise RuntimeError(f"staging vazia — transform não produziu dados. {detalhe}")
    if n_conj != 7:
        logger.warning(
            "[guard] staging_pronto: %d conjuntos da CDV (esperado 7)", n_conj,
        )
    logger.info("[guard] staging_pronto: ok (%s linhas em fct_coff_spe)", f"{n_fct:,}")
    return detalhe


def _guard_modelo_pronto(db_path: Path) -> dict:
    """
    Verifica que o star schema foi populado e a integridade referencial está
    intacta antes de exportar para Parquet.
    """
    con = db_connect(db_path, read_only=True)
    try:
        n_fato = con.execute("SELECT COUNT(*) FROM fato_coff").fetchone()[0]
        n_spe  = con.execute("SELECT COUNT(*) FROM dim_spe").fetchone()[0]
        n_tempo = con.execute("SELECT COUNT(*) FROM dim_tempo").fetchone()[0]
        # FK virtual: nenhuma linha da fato pode apontar pra SK que não existe
        orfas = con.execute(
            """
            SELECT COUNT(*) FROM fato_coff f
            LEFT JOIN dim_spe   s ON f.sk_spe   = s.sk_spe
            LEFT JOIN dim_tempo t ON f.sk_tempo = t.sk_tempo
            WHERE s.sk_spe IS NULL OR t.sk_tempo IS NULL
            """
        ).fetchone()[0]
    finally:
        con.close()

    detalhe = {
        "fato_coff_rows": n_fato,
        "dim_spe_rows":   n_spe,
        "dim_tempo_rows": n_tempo,
        "fato_orfas":     orfas,
    }
    if n_fato == 0:
        logger.error("[guard] modelo_pronto FALHOU: fato_coff vazia")
        raise RuntimeError(f"fato_coff vazia — model não produziu dados. {detalhe}")
    if n_spe != 47:
        logger.warning("[guard] modelo_pronto: dim_spe tem %d linhas (esperado 47)", n_spe)
    if orfas > 0:
        logger.error("[guard] modelo_pronto FALHOU: %d linhas órfãs na fato", orfas)
        raise RuntimeError(f"integridade quebrada: {orfas} linhas órfãs. {detalhe}")
    logger.info("[guard] modelo_pronto: ok (%s linhas em fato_coff)", f"{n_fato:,}")
    return detalhe


# ---------------------------------------------------------------------------
# Reports e exports
# ---------------------------------------------------------------------------

def _compute_nulls_report(db_path: Path) -> dict:
    """
    Percentual de nulos por coluna nas tabelas raw e stg.
    Útil pra bater os '~70% nulos em cod_razaorestricao' que esperamos.
    """
    con = db_connect(db_path, read_only=True)
    try:
        report = {}
        for table in ("raw_usi", "raw_detail", "stg_detail_cdv", "stg_usi_cdv", "fct_coff_spe"):
            cols = [r[1] for r in con.execute(f"PRAGMA table_info('{table}')").fetchall()]
            if not cols:
                continue
            total = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            if total == 0:
                report[table] = {"rows": 0, "nulls_pct": {}}
                continue
            exprs = ", ".join(
                f"ROUND(100.0 * SUM(CASE WHEN \"{c}\" IS NULL THEN 1 ELSE 0 END) / {total}, 2) "
                f"AS \"{c}\""
                for c in cols
            )
            row = con.execute(f"SELECT {exprs} FROM {table}").fetchone()
            report[table] = {
                "rows": total,
                "nulls_pct": dict(zip(cols, row)),
            }
        return report
    finally:
        con.close()


def _completeness_report(db_path: Path) -> dict:
    """
    Para cada SPE e cada mês, calcula % de timestamps semi-horários presentes
    vs esperados (48 * dias_do_mes). Lista as combinações com < 95%.
    """
    con = db_connect(db_path, read_only=True)
    try:
        rows = con.execute(
            """
            SELECT
                spe_codigo,
                projeto,
                ano_mes,
                COUNT(*) AS recebidos
            FROM fct_coff_spe
            GROUP BY 1, 2, 3
            ORDER BY 1, 3
            """
        ).fetchall()
    finally:
        con.close()

    abaixo_95 = []
    detalhes = []
    for spe_codigo, projeto, ano_mes, recebidos in rows:
        year, month = map(int, ano_mes.split("-"))
        dias = monthrange(year, month)[1]
        esperados = 48 * dias
        pct = round(100.0 * recebidos / esperados, 2) if esperados else 0.0
        entry = {
            "spe": spe_codigo,
            "projeto": projeto,
            "ano_mes": ano_mes,
            "recebidos": recebidos,
            "esperados": esperados,
            "completude_pct": pct,
        }
        detalhes.append(entry)
        if pct < 95.0:
            abaixo_95.append(entry)

    return {
        "total_combinacoes_spe_mes": len(detalhes),
        "abaixo_95_pct": abaixo_95,
        "detalhes": detalhes,
    }


def _negatives_report(db_path: Path) -> dict:
    """Quantos registros têm geração negativa em cada coluna relevante?"""
    con = db_connect(db_path, read_only=True)
    try:
        cols = [
            "val_geracaoverificada",
            "val_geracaoestimada",
            "val_geracao_conjunto",
            "val_geracaolimitada_conjunto",
            "val_geracaoreferencia_conjunto",
        ]
        out = {}
        for c in cols:
            out[c] = con.execute(
                f"SELECT COUNT(*) FROM fct_coff_spe WHERE {c} < 0"
            ).fetchone()[0]
        return out
    finally:
        con.close()


def _export_parquet(db_path: Path, processed_dir: Path) -> dict:
    """
    Exporta fct_coff_spe para Parquet particionado por projeto e ano_mes.
    Uso COPY do DuckDB — é mais rápido que passar pelo pandas e cria a
    estrutura Hive-style diretamente.
    """
    processed_dir.mkdir(parents=True, exist_ok=True)
    target = processed_dir / "fct_coff_spe"

    # limpa o diretório antes para evitar partições órfãs de uma run anterior
    if target.exists():
        for p in target.rglob("*"):
            if p.is_file():
                p.unlink()
        # remove diretórios vazios (best effort)
        for p in sorted(target.rglob("*"), reverse=True):
            if p.is_dir():
                try:
                    p.rmdir()
                except OSError:
                    pass

    con = db_connect(db_path)
    try:
        con.execute(
            f"""
            COPY (SELECT * FROM fct_coff_spe)
            TO '{target.as_posix()}'
            (FORMAT PARQUET, PARTITION_BY (projeto, ano_mes), OVERWRITE_OR_IGNORE 1)
            """
        )
        n_files = sum(1 for _ in target.rglob("*.parquet"))
        n_rows = con.execute("SELECT COUNT(*) FROM fct_coff_spe").fetchone()[0]
    finally:
        con.close()

    logger.info("parquet exportado: %d arquivos, %d linhas em %s", n_files, n_rows, target)
    return {"parquet_dir": str(target), "parquet_files": n_files, "rows": n_rows}


def _export_dimensional(db_path: Path, processed_dir: Path) -> dict:
    """
    Exporta o modelo dimensional para Parquet:
    - cada dim_* vai como arquivo único (são pequenas — não vale particionar)
    - fato_coff vai particionada por projeto, com o atributo `projeto`
      reunido via JOIN com dim_spe + dim_projeto.

    Layout final:
        data/processed/dimensional/
            dim_tempo.parquet
            dim_projeto.parquet
            dim_conjunto.parquet
            dim_spe.parquet
            dim_restricao.parquet
            fato_coff/projeto=*/data_*.parquet
    """
    target = processed_dir / "dimensional"
    target.mkdir(parents=True, exist_ok=True)

    # limpa para evitar resíduos de execução anterior
    for p in target.rglob("*"):
        if p.is_file():
            p.unlink()
    for p in sorted(target.rglob("*"), reverse=True):
        if p.is_dir():
            try:
                p.rmdir()
            except OSError:
                pass

    con = db_connect(db_path)
    out = {}
    try:
        # dimensões — 1 arquivo cada
        for dim in ("dim_tempo", "dim_projeto", "dim_conjunto", "dim_spe", "dim_restricao"):
            dest = target / f"{dim}.parquet"
            con.execute(f"COPY (SELECT * FROM {dim}) TO '{dest.as_posix()}' (FORMAT PARQUET)")
            out[dim] = con.execute(f"SELECT COUNT(*) FROM {dim}").fetchone()[0]

        # fato — particionada por projeto. JOIN com dim_spe → dim_projeto
        # traz o código do projeto para gerar a estrutura projeto=XXX/.
        fato_dir = target / "fato_coff"
        con.execute(
            f"""
            COPY (
                SELECT
                    f.*,
                    p.projeto AS projeto
                FROM fato_coff f
                JOIN dim_spe     s ON s.sk_spe = f.sk_spe
                JOIN dim_projeto p ON p.sk_projeto = s.sk_projeto
            )
            TO '{fato_dir.as_posix()}'
            (FORMAT PARQUET, PARTITION_BY (projeto), OVERWRITE_OR_IGNORE 1)
            """
        )
        out["fato_coff"] = con.execute("SELECT COUNT(*) FROM fato_coff").fetchone()[0]
        out["fato_coff_files"] = sum(1 for _ in fato_dir.rglob("*.parquet"))
    finally:
        con.close()

    logger.info("modelo dimensional exportado em %s", target)
    return {"dimensional_dir": str(target), "rows": out}


# ---------------------------------------------------------------------------
# Helpers de orquestração
# ---------------------------------------------------------------------------

def _timed(label: str, fn, *args, **kwargs):
    t0 = time.perf_counter()
    logger.info(">> iniciando: %s", label)
    try:
        out = fn(*args, **kwargs)
        dt = time.perf_counter() - t0
        logger.info("[ok] concluido: %s (%.1fs)", label, dt)
        return out, dt
    except Exception:
        dt = time.perf_counter() - t0
        logger.exception("[fail] falhou: %s (%.1fs)", label, dt)
        raise


def _bool_env(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    # carrega .env a partir da raiz do projeto (pai do src/)
    project_root = Path(__file__).resolve().parent.parent
    load_dotenv(project_root / ".env")

    # COMPLETUDE_THRESHOLD chega como string do .env — converto pra float aqui
    # para não duplicar parsing no validate. Se vier vazio/inválido, deixo
    # como None e o _validar_config aborta com mensagem clara.
    try:
        completude_threshold = float(os.getenv("COMPLETUDE_THRESHOLD", "95"))
    except ValueError:
        completude_threshold = None  # type: ignore[assignment]

    cfg = {
        "start_month":     os.getenv("START_MONTH", "2025-10"),
        "end_month":       os.getenv("END_MONTH",   "2026-03"),
        "raw_dir":         project_root / os.getenv("RAW_DIR",       "data/raw"),
        "processed_dir":   project_root / os.getenv("PROCESSED_DIR", "data/processed"),
        "db_path":         project_root / os.getenv("DB_PATH",       "data/coff_cdv.duckdb"),
        "log_dir":         project_root / os.getenv("LOG_DIR",       "logs"),
        "spes_csv":        project_root / os.getenv("SPES_CSV",      "spes_casa_dos_ventos.csv"),
        "log_level":       os.getenv("LOG_LEVEL", "INFO").upper(),
        "reprocess_month": os.getenv("REPROCESS_MONTH"),
        "force_download":  _bool_env("FORCE_DOWNLOAD", False),
        # parâmetros de validação
        "completude_threshold": completude_threshold,
        "freshness_mes":        os.getenv("FRESHNESS_MES", os.getenv("END_MONTH", "2026-03")),
    }

    _setup_logging(cfg["log_dir"], cfg["log_level"])

    logger.info("========================================")
    logger.info("COFF Casa dos Ventos — pipeline v%s", PIPELINE_VERSION)
    logger.info("período: %s → %s", cfg["start_month"], cfg["end_month"])
    logger.info("db:      %s", cfg["db_path"])
    logger.info("raw:     %s", cfg["raw_dir"])
    logger.info("log_level: %s", cfg["log_level"])
    logger.info(
        "completude_threshold: %s%% | freshness_mes: %s",
        cfg["completude_threshold"], cfg["freshness_mes"],
    )
    if cfg["reprocess_month"]:
        logger.info("REPROCESS_MONTH: %s", cfg["reprocess_month"])
    if cfg["force_download"]:
        logger.info("FORCE_DOWNLOAD: true")
    logger.info("========================================")

    # falha rápido se a config estiver torta — antes de tocar disco/rede
    _validar_config(cfg)

    durations: dict[str, float] = {}
    guards: dict[str, dict] = {}

    # 1. extract
    extract_res, durations["extract_s"] = _timed(
        "extract", run_extract,
        cfg["start_month"], cfg["end_month"], cfg["raw_dir"],
        only_month=cfg["reprocess_month"],
        force_download=cfg["force_download"],
    )

    # 2. load
    load_summary, durations["load_s"] = _timed(
        "load", run_load,
        cfg["raw_dir"], cfg["db_path"],
        only_month=cfg["reprocess_month"],
    )

    # guard 1: raw carregado para todos os meses esperados
    guards["raw_carregado"], durations["guard_raw_s"] = _timed(
        "guard:raw_carregado",
        _guard_raw_carregado, cfg["db_path"], cfg["start_month"], cfg["end_month"],
    )

    # 3. transform
    transform_summary, durations["transform_s"] = _timed(
        "transform", run_transform, cfg["db_path"], cfg["spes_csv"],
    )

    # guard 2: staging pronta antes de model
    guards["staging_pronto"], durations["guard_staging_s"] = _timed(
        "guard:staging_pronto", _guard_staging_pronto, cfg["db_path"],
    )

    # 4. model
    model_summary, durations["model_s"] = _timed(
        "model", run_model,
        cfg["db_path"], cfg["spes_csv"], cfg["start_month"], cfg["end_month"],
    )

    # guard 3: modelo dimensional íntegro antes de exportar
    guards["modelo_pronto"], durations["guard_modelo_s"] = _timed(
        "guard:modelo_pronto", _guard_modelo_pronto, cfg["db_path"],
    )

    # 5. validate. Roda antes dos exports: se houver erro crítico,
    # paramos antes de gravar Parquet em cima de dado ruim.
    # run_validate aborta o pipeline (sys.exit(1)) se houver severity=error.
    validate_summary, durations["validate_s"] = _timed(
        "validate", run_validate, cfg["db_path"], cfg,
    )

    # 6. reports + exports
    nulls_rep, durations["nulls_s"] = _timed(
        "nulls_report", _compute_nulls_report, cfg["db_path"],
    )
    completude_rep, durations["completeness_s"] = _timed(
        "completeness_report", _completeness_report, cfg["db_path"],
    )
    negativos_rep, durations["negatives_s"] = _timed(
        "negatives_report", _negatives_report, cfg["db_path"],
    )
    parquet_rep, durations["parquet_s"] = _timed(
        "export_parquet", _export_parquet, cfg["db_path"], cfg["processed_dir"],
    )
    dimensional_rep, durations["export_dimensional_s"] = _timed(
        "export_dimensional", _export_dimensional, cfg["db_path"], cfg["processed_dir"],
    )

    # snapshot da config no relatório (sem sensíveis — aqui não há, mas
    # mantenho o filtro como hábito).
    config_snapshot = {
        "start_month":     cfg["start_month"],
        "end_month":       cfg["end_month"],
        "log_level":       cfg["log_level"],
        "reprocess_month": cfg["reprocess_month"],
        "force_download":  cfg["force_download"],
        "completude_threshold": cfg["completude_threshold"],
        "freshness_mes":        cfg["freshness_mes"],
        "duckdb_memory_limit": os.getenv("DUCKDB_MEMORY_LIMIT", "2GB"),
        "duckdb_threads":      os.getenv("DUCKDB_THREADS", "2"),
    }

    quality = {
        "pipeline_version": PIPELINE_VERSION,
        "pipeline_run_at": datetime.now().isoformat(timespec="seconds"),
        "window": {"start_month": cfg["start_month"], "end_month": cfg["end_month"]},
        "config": config_snapshot,
        "guards": guards,
        "extract": [
            {
                "dataset": r.dataset_type,
                "year": r.year,
                "month": r.month,
                "status": r.status,
                "path": str(r.path) if r.path else None,
            }
            for r in extract_res
        ],
        "load": load_summary,
        "transform": transform_summary,
        "model": model_summary,
        "validate": validate_summary,
        "nulls_pct_por_tabela": nulls_rep,
        "completude_spe_mes": completude_rep,
        "geracao_negativa_linhas": negativos_rep,
        "parquet": parquet_rep,
        "dimensional": dimensional_rep,
        "durations_s": {k: round(v, 2) for k, v in durations.items()},
    }

    report_path = cfg["processed_dir"] / "quality_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(quality, fh, ensure_ascii=False, indent=2, default=str)
    logger.info("relatório de qualidade em %s", report_path)

    # sanity checks no final — facilita olhar no console sem abrir o JSON
    jr = transform_summary["join_report"]
    logger.info("========================================")
    logger.info("RESUMO FINAL")
    logger.info("  fct_coff_spe: %s linhas", f"{jr['fct_rows_total']:,}")
    logger.info("  SPEs únicas encontradas: %d / 47", jr["spes_distintas_encontradas"])
    logger.info("  conjuntos únicos: %d / 7", jr["conjuntos_distintos_encontrados"])
    logger.info("  sem match conjunto: %s (%.3f%%)",
                f"{jr['fct_rows_sem_match_conjunto']:,}",
                jr["fct_pct_sem_match"])
    logger.info("  combinações SPE-mês < 95%% completude: %d",
                len(completude_rep["abaixo_95_pct"]))
    logger.info("  ---- modelo dimensional ----")
    logger.info("  dim_tempo:     %s", f"{model_summary['dim_tempo']:>7,}")
    logger.info("  dim_projeto:   %s", f"{model_summary['dim_projeto']:>7,}")
    logger.info("  dim_conjunto:  %s", f"{model_summary['dim_conjunto']:>7,}")
    logger.info("  dim_spe:       %s", f"{model_summary['dim_spe']:>7,}")
    logger.info("  dim_restricao: %s", f"{model_summary['dim_restricao']:>7,}")
    logger.info("  fato_coff:     %s", f"{model_summary['fato_coff']:>7,}")
    violacoes = sum(model_summary["checks_integridade"].values())
    logger.info("  integridade referencial: %s",
                "OK (todos os 6 checks zerados)" if violacoes == 0
                else f"FALHA — {violacoes} violações totais")
    logger.info("  guards:        %d/%d passaram", len(guards), 3)
    logger.info(
        "  VALIDATE   : %d checks | %d passaram | %d warnings | %d erros",
        validate_summary["total"],
        validate_summary["passou"],
        len(validate_summary["warnings_falhos"]),
        len(validate_summary["errors_falhos"]),
    )
    logger.info("========================================")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
