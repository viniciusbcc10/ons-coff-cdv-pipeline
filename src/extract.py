"""
Download dos CSVs de constrained-off do ONS a partir do bucket S3 público.

O ONS publica dois datasets distintos, um por mês, em URLs previsíveis:
    - restricao_coff_eolica_tm         → granularidade "conjunto/complexo"  (prefixo usi)
    - restricao_coff_eolica_detail_tm  → granularidade "SPE"                (prefixo detail)

Esse módulo cuida só de trazer os arquivos para o disco. Nenhuma transformação
acontece aqui — só IO, retry e idempotência (se o CSV já estiver na pasta, pula).
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import requests

logger = logging.getLogger(__name__)


S3_BASE = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset"

# o ONS nomeia a pasta do dataset de um jeito e o prefixo do arquivo de outro,
# então mantenho os dois separados aqui para não precisar pensar nisso depois.
DATASETS = {
    "usi": {
        "folder": "restricao_coff_eolica_tm",
        "file_prefix": "RESTRICAO_COFF_EOLICA",
    },
    "detail": {
        "folder": "restricao_coff_eolica_detail_tm",
        "file_prefix": "RESTRICAO_COFF_EOLICA_DETAIL",
    },
}


@dataclass
class DownloadResult:
    dataset_type: str
    year: int
    month: int
    path: Path | None
    status: str  # "downloaded" | "cached" | "missing" | "failed"


def _url_for(dataset_type: str, year: int, month: int) -> str:
    cfg = DATASETS[dataset_type]
    fname = f"{cfg['file_prefix']}_{year}_{month:02d}.csv"
    return f"{S3_BASE}/{cfg['folder']}/{fname}"


def _local_path(dataset_type: str, year: int, month: int, output_dir: str | Path) -> Path:
    fname = f"{DATASETS[dataset_type]['file_prefix']}_{year}_{month:02d}.csv"
    return Path(output_dir) / dataset_type / fname


# Timeouts separados em (connect, read). 10s pra conectar é suficiente
# pro DNS + handshake do S3; 60s pra ler é folgado pra um CSV de até 30MB.
# Sem timeout explícito o request pode travar indefinidamente — bug clássico.
DEFAULT_TIMEOUT: tuple[int, int] = (10, 60)


def download_dataset(
    dataset_type: str,
    year: int,
    month: int,
    output_dir: str | Path,
    max_retries: int = 3,
    timeout: tuple[int, int] = DEFAULT_TIMEOUT,
    force_download: bool = False,
) -> Path | None:
    """
    Baixa um único CSV mensal. Retorna o caminho local ou None se o arquivo
    simplesmente não existe no S3 (mês ainda não publicado, por exemplo).

    Idempotente: se o arquivo já existe em disco e não está vazio, pula
    (a menos que `force_download=True` — usado quando o ONS publica
    correção e a gente quer sobrescrever o cache).

    Retry com backoff exponencial (2s, 4s, 8s) para falhas transitórias de
    rede (ConnectionError, Timeout, HTTP 5xx). HTTP 404 NÃO entra no retry —
    é fallback direto: significa que o mês ainda não foi publicado.
    """
    if dataset_type not in DATASETS:
        raise ValueError(f"dataset_type inválido: {dataset_type}. Use 'usi' ou 'detail'.")

    url = _url_for(dataset_type, year, month)
    dest = _local_path(dataset_type, year, month, output_dir)
    dest.parent.mkdir(parents=True, exist_ok=True)

    if dest.exists() and dest.stat().st_size > 0 and not force_download:
        logger.info("cache hit | %s %d-%02d | %s", dataset_type, year, month, dest.name)
        return dest
    if force_download and dest.exists():
        logger.info("force_download=True | sobrescrevendo cache de %s", dest.name)

    last_err: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(
                "[tentativa %d/%d] baixando %s", attempt, max_retries, url,
            )
            with requests.get(url, stream=True, timeout=timeout) as resp:
                # 404 = mês ainda não publicado. Não adianta insistir.
                if resp.status_code == 404:
                    logger.warning(
                        "arquivo não existe no S3 (404) — %s %d-%02d. Seguindo sem ele.",
                        dataset_type, year, month,
                    )
                    return None
                # 5xx e outros raise_for_status — entram no retry.
                resp.raise_for_status()

                # grava em arquivo temporário e move no final — evita deixar
                # CSV pela metade se der pau no meio do download.
                tmp = dest.with_suffix(".csv.part")
                with open(tmp, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1 << 16):
                        if chunk:
                            fh.write(chunk)
                tmp.replace(dest)

            size_mb = dest.stat().st_size / (1024 * 1024)
            logger.info("ok | %s %d-%02d | %.1f MB", dataset_type, year, month, size_mb)
            return dest

        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as err:
            last_err = err
            wait = 2 ** attempt
            logger.warning(
                "[tentativa %d/%d] falhou: %s — aguardando %ds antes de tentar de novo",
                attempt, max_retries, err, wait,
            )
            time.sleep(wait)

    logger.error(
        "desisti de %s após %d tentativas. Último erro: %s",
        url, max_retries, last_err,
    )
    return None


def _iter_months(start_month: str, end_month: str):
    """
    Gera (ano, mês) de start_month a end_month (inclusivo).
    Formato esperado: 'YYYY-MM'.
    """
    ys, ms = map(int, start_month.split("-"))
    ye, me = map(int, end_month.split("-"))
    cur = date(ys, ms, 1)
    end = date(ye, me, 1)
    while cur <= end:
        yield cur.year, cur.month
        # avança um mês
        if cur.month == 12:
            cur = date(cur.year + 1, 1, 1)
        else:
            cur = date(cur.year, cur.month + 1, 1)


def run_extract(
    start_month: str,
    end_month: str,
    output_dir: str | Path,
    *,
    only_month: str | None = None,
    force_download: bool = False,
) -> list[DownloadResult]:
    """
    Baixa os dois datasets para todos os meses do intervalo.
    Retorna uma lista com o resultado de cada download (útil para relatório).

    `only_month` (formato YYYY-MM): se passado, baixa apenas esse mês —
    útil quando o ONS publica correção em um arquivo já carregado.
    `force_download`: ignora cache local e força re-download.
    """
    logger.info("=== EXTRACT: %s → %s ===", start_month, end_month)
    if only_month:
        logger.info("modo reprocessamento parcial: apenas %s", only_month)
    if force_download:
        logger.info("force_download=True: cache local será ignorado")

    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    results: list[DownloadResult] = []
    for year, month in _iter_months(start_month, end_month):
        if only_month and f"{year:04d}-{month:02d}" != only_month:
            continue
        for ds in ("usi", "detail"):
            # checagem separada do resultado só pra registrar "cached" vs "downloaded"
            local = _local_path(ds, year, month, out)
            was_cached = (
                local.exists() and local.stat().st_size > 0 and not force_download
            )
            path = download_dataset(ds, year, month, out, force_download=force_download)
            if path is None:
                status = "missing"
            elif was_cached:
                status = "cached"
            else:
                status = "downloaded"
            results.append(DownloadResult(ds, year, month, path, status))

    # resumo rápido
    baixados = sum(1 for r in results if r.status == "downloaded")
    cacheados = sum(1 for r in results if r.status == "cached")
    faltando = sum(1 for r in results if r.status == "missing")
    logger.info(
        "extract finalizado | baixados=%d cache=%d faltando=%d",
        baixados, cacheados, faltando,
    )
    return results
