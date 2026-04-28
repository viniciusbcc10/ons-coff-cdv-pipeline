"""
API REST sobre o DuckDB populado pelo pipeline COFF.

Camada fina que traduz HTTP em SQL — agregações são feitas no banco,
não em Python. Conexão sempre read-only: defesa em profundidade contra
endpoint mal escrito que tente um INSERT.

Subir com:
    uvicorn src.api:app --reload --host 0.0.0.0 --port 8000

Documentação OpenAPI/Swagger automática em:
    http://localhost:8000/docs
    http://localhost:8000/redoc

Os 4 endpoints:
    GET /health                       → liveness + readiness do banco
    GET /projects                     → metadados dos 7 projetos da CDV
    GET /generation/{project_id}      → série de geração mensal/diária
    GET /restrictions/summary         → resumo de COFF por razão
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Annotated, Literal

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Path as PathParam, Query
from pydantic import BaseModel, Field

from ._db import connect

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

API_VERSION = "1.0"
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / os.getenv("DB_PATH", "data/coff_cdv.duckdb")

app = FastAPI(
    title="COFF Casa dos Ventos — API",
    description=(
        "API REST sobre os dados de constrained-off eólico das 47 SPEs da "
        "Casa dos Ventos. Camada fina sobre DuckDB — toda agregação é "
        "SQL no banco, sem cache em memória."
    ),
    version=API_VERSION,
)


@contextmanager
def _conn():
    """
    Abre conexão read-only por request e fecha no final. DuckDB read-only
    suporta múltiplas conexões simultâneas; uma conexão global, não.
    Para a escala desse case (poucos req/s), abrir/fechar a cada request
    custa uns poucos ms — mais simples e seguro que um pool.
    """
    con = connect(DB_PATH, read_only=True)
    try:
        yield con
    finally:
        con.close()


def _project_ids_validos() -> set[str]:
    """
    Lista de códigos de projeto aceitos pelos endpoints. Busca em dim_projeto
    a cada chamada — query sub-milissegundo na dim de 7 linhas. Vantagem
    sobre hardcode: se o CSV de SPEs ganhar um 8º projeto e o pipeline
    rodar, a API automaticamente passa a aceitar sem deploy de código.

    Em caso de falha do banco, retorna set vazio — endpoints que dependem
    disso falham de forma controlada com 404/400 + mensagem clara.
    """
    try:
        with _conn() as con:
            return {r[0] for r in con.execute("SELECT projeto FROM dim_projeto").fetchall()}
    except Exception:
        logger.exception("falha ao listar projetos válidos em dim_projeto")
        return set()


# ---------------------------------------------------------------------------
# Schemas Pydantic (response models)
# ---------------------------------------------------------------------------

class HealthResponse(BaseModel):
    status: Literal["ok"]
    timestamp: datetime
    api_version: str
    db_connected: bool = Field(
        ...,
        description="True se SELECT 1 contra o DuckDB funcionou neste request.",
    )


class Project(BaseModel):
    """Metadados de um projeto da CDV."""
    projeto: str = Field(..., description="Código do projeto (BBC, BBS, etc.)")
    nom_projeto: str = Field(..., description="Nome legível do projeto")
    total_spes: int = Field(..., description="Total de SPEs cadastradas no projeto")
    spes_com_dados_ons: int = Field(
        ..., description="SPEs com dados publicados pelo ONS no período",
    )
    estados: list[str] = Field(..., description="UFs onde o projeto opera")
    subsistemas: list[str] = Field(
        ..., description="Subsistemas elétricos (geralmente apenas 'NE')",
    )


class GenerationPoint(BaseModel):
    """Um ponto agregado de geração."""
    periodo: str = Field(
        ..., description="YYYY-MM (granularidade mensal) ou YYYY-MM-DD (diária)",
    )
    val_geracaoverificada_mwh: float = Field(
        ..., description="Geração verificada (real) no período, em MWh",
    )
    val_geracaoestimada_mwh: float = Field(
        ..., description="Geração estimada via curva de potência, em MWh",
    )
    n_spes_com_dados: int = Field(
        ..., description="Quantas SPEs do projeto reportaram dados nesse período",
    )


class GenerationResponse(BaseModel):
    project_id: str
    granularity: Literal["daily", "monthly"]
    start_date: date | None
    end_date: date | None
    serie: list[GenerationPoint]


class RestrictionRow(BaseModel):
    cod_razaorestricao: str | None
    horas_com_restricao: float = Field(
        ..., description="Total de horas com essa razão de restrição",
    )
    mwh_restritos: float = Field(
        ...,
        description=(
            "Soma de max(referência - geração, 0) no nível do conjunto, em MWh. "
            "Usa GREATEST para não computar MWh negativo quando a geração real "
            "supera a referência (acontece nos dados — semântica do ONS)."
        ),
    )
    n_eventos_semihorarios: int = Field(
        ..., description="Quantas semi-horas (no nível do conjunto) tiveram essa razão",
    )


class RestrictionsSummaryResponse(BaseModel):
    project_id: str | None
    start_date: date | None
    end_date: date | None
    total_horas_com_restricao: float
    total_mwh_restritos: float
    por_razao: list[RestrictionRow]


# ---------------------------------------------------------------------------
# Helpers internos
# ---------------------------------------------------------------------------

def _validar_periodo(start_date: date | None, end_date: date | None) -> None:
    """Levanta 400 se as datas estão invertidas. Datas individuais já vêm
    validadas pelo Pydantic — aqui só checo a relação entre elas."""
    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail=(
                f"start_date ({start_date.isoformat()}) deve ser <= "
                f"end_date ({end_date.isoformat()})"
            ),
        )


def _filtros_periodo_sql(
    start_date: date | None, end_date: date | None,
    sql: str, params: list,
) -> tuple[str, list]:
    """
    Concatena condicionalmente os filtros de período no SQL.
    Mais limpo que `(? IS NULL OR coluna >= ?)`, que precisa de 2 binds
    do mesmo valor e fica ilegível em queries longas.

    end_date é tratado como dia inteiro (< end_date + 1 dia), para que o
    consumidor não precise pensar em hora ao passar uma data como filtro.
    """
    if start_date is not None:
        sql += " AND t.din_instante >= ?"
        params.append(start_date)
    if end_date is not None:
        sql += " AND t.din_instante < ? + INTERVAL 1 DAY"
        params.append(end_date)
    return sql, params


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health", response_model=HealthResponse, tags=["meta"])
def health():
    """
    Liveness + readiness check. Sempre 200 enquanto o processo está vivo;
    `db_connected` distingue se o banco está acessível neste momento.

    Padrão Kubernetes: liveness probe nunca falha por dependência externa
    (senão fica em loop de restart); readiness vai a `db_connected=False`
    para sair do balanceador até o banco voltar.
    """
    db_ok = False
    try:
        with _conn() as con:
            db_ok = con.execute("SELECT 1").fetchone()[0] == 1
    except Exception:
        # Não vaza detalhe na resposta; logo internamente.
        logger.exception("falha ao testar conexão DuckDB no /health")
    return HealthResponse(
        status="ok",
        timestamp=datetime.now(),
        api_version=API_VERSION,
        db_connected=db_ok,
    )


@app.get(
    "/projects",
    response_model=list[Project],
    tags=["projetos"],
    summary="Lista os 7 projetos da CDV com metadados.",
)
def list_projects():
    """
    Retorna 1 linha por projeto, com:
    - total de SPEs cadastradas
    - SPEs que têm dados publicados pelo ONS (a RAF11 do TGR é a única
      cadastrada sem dados operacionais)
    - estados e subsistemas distintos onde o projeto opera

    Uma única query agregada — `list(DISTINCT ...)` é função do DuckDB,
    devolve `LIST<VARCHAR>` que o Pydantic mapeia direto.
    """
    sql = """
    SELECT
        p.projeto,
        p.nom_projeto,
        COUNT(s.sk_spe)                                           AS total_spes,
        COUNT(s.sk_spe) FILTER (WHERE EXISTS (
            SELECT 1 FROM fato_coff f WHERE f.sk_spe = s.sk_spe
        ))                                                        AS spes_com_dados_ons,
        list(DISTINCT s.id_estado)     FILTER (WHERE s.id_estado     IS NOT NULL) AS estados,
        list(DISTINCT c.id_subsistema) FILTER (WHERE c.id_subsistema IS NOT NULL) AS subsistemas
    FROM dim_projeto p
    LEFT JOIN dim_spe       s ON s.sk_projeto  = p.sk_projeto
    LEFT JOIN dim_conjunto  c ON c.sk_conjunto = s.sk_conjunto
    GROUP BY p.projeto, p.nom_projeto
    ORDER BY p.projeto
    """
    try:
        with _conn() as con:
            rows = con.execute(sql).fetchall()
    except Exception:
        logger.exception("erro em /projects")
        raise HTTPException(status_code=500, detail="Erro ao consultar o banco de dados")

    return [
        Project(
            projeto=r[0],
            nom_projeto=r[1],
            total_spes=r[2],
            spes_com_dados_ons=r[3],
            estados=sorted(r[4] or []),
            subsistemas=sorted(r[5] or []),
        )
        for r in rows
    ]


@app.get(
    "/generation/{project_id}",
    response_model=GenerationResponse,
    tags=["geração"],
    summary="Série de geração mensal ou diária de um projeto.",
)
def get_generation(
    project_id: Annotated[
        str,
        PathParam(description="Código do projeto (BBC, BBS, FLS, RVD, RVE, TGR, UMR)",
                  examples=["RVD"]),
    ],
    start_date: Annotated[
        date | None,
        Query(description="Data inicial inclusiva (YYYY-MM-DD)"),
    ] = None,
    end_date: Annotated[
        date | None,
        Query(description="Data final inclusiva (YYYY-MM-DD)"),
    ] = None,
    granularity: Annotated[
        Literal["daily", "monthly"],
        Query(description="Granularidade da agregação"),
    ] = "monthly",
):
    """
    Soma `val_geracaoverificada` e `val_geracaoestimada` por projeto e
    período. Conversão MW → MWh via /2 (cada leitura é potência média
    por 30 minutos: energia = potência × 0,5h).

    Métricas de SPE somam livremente (1 linha por SPE-semihora). Métricas
    de conjunto NÃO entram aqui — esse endpoint trata só geração.

    Erros:
      - 404 se project_id não existe em dim_projeto
      - 400 se start_date > end_date
    """
    validos = _project_ids_validos()
    if project_id not in validos:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Projeto '{project_id}' não encontrado. "
                f"Válidos: {', '.join(sorted(validos)) or '(nenhum — banco indisponível?)'}"
            ),
        )
    _validar_periodo(start_date, end_date)

    # `t.ano_mes` é VARCHAR YYYY-MM; `t.data` é DATE — formato a saída
    # como string para uniformizar o tipo do campo `periodo`.
    if granularity == "monthly":
        periodo_expr = "t.ano_mes"
    else:
        periodo_expr = "strftime(t.data, '%Y-%m-%d')"

    sql = f"""
    SELECT
        {periodo_expr}                       AS periodo,
        SUM(f.val_geracaoverificada) / 2.0   AS val_geracaoverificada_mwh,
        SUM(f.val_geracaoestimada)   / 2.0   AS val_geracaoestimada_mwh,
        COUNT(DISTINCT f.sk_spe)             AS n_spes_com_dados
    FROM fato_coff f
    JOIN dim_spe     s ON s.sk_spe     = f.sk_spe
    JOIN dim_projeto p ON p.sk_projeto = s.sk_projeto
    JOIN dim_tempo   t ON t.sk_tempo   = f.sk_tempo
    WHERE p.projeto = ?
    """
    params: list = [project_id]
    sql, params = _filtros_periodo_sql(start_date, end_date, sql, params)
    sql += f" GROUP BY {periodo_expr} ORDER BY {periodo_expr}"

    try:
        with _conn() as con:
            rows = con.execute(sql, params).fetchall()
    except Exception:
        logger.exception("erro em /generation/%s", project_id)
        raise HTTPException(status_code=500, detail="Erro ao consultar o banco de dados")

    serie = [
        GenerationPoint(
            periodo=r[0],
            val_geracaoverificada_mwh=r[1] or 0.0,
            val_geracaoestimada_mwh=r[2] or 0.0,
            n_spes_com_dados=r[3],
        )
        for r in rows
    ]
    return GenerationResponse(
        project_id=project_id,
        granularity=granularity,
        start_date=start_date,
        end_date=end_date,
        serie=serie,
    )


@app.get(
    "/restrictions/summary",
    response_model=RestrictionsSummaryResponse,
    tags=["restrições"],
    summary="Resumo de COFF: horas e MWh restritos por razão.",
)
def restrictions_summary(
    project_id: Annotated[
        str | None,
        Query(description="Filtrar por projeto (opcional). Se inválido, 400."),
    ] = None,
    start_date: Annotated[
        date | None,
        Query(description="Data inicial inclusiva"),
    ] = None,
    end_date: Annotated[
        date | None,
        Query(description="Data final inclusiva"),
    ] = None,
):
    """
    Agrega COFF por `cod_razaorestricao`. Resposta inclui o breakdown
    por razão e o total global.

    DEDUPLICAÇÃO IMPORTANTE:
    A `fato_coff` está na granularidade SPE-semihora, mas as métricas
    `val_geracao_conjunto` e `val_geracaoreferencia_conjunto` são
    medidas no NÍVEL DO CONJUNTO — repetidas em todas as N linhas das
    SPEs daquele conjunto/semihora. Somar diretamente vai inflar em ~N×.
    O CTE faz `DISTINCT (sk_conjunto, sk_tempo, sk_restricao, métricas)`
    antes de somar para coletar 1 evento por (conjunto, semihora).

    GREATEST(referência - geração, 0): nos dados do ONS, ~30% das linhas
    com restrição têm geração > referência (semânticas distintas das
    colunas — limitada parece ser capacidade autorizada em MW; referência
    é geração possível em MWh). Sem o GREATEST, esses casos virariam MWh
    negativo e poderiam até zerar o total.

    Erros:
      - 400 se project_id é informado mas não é válido
      - 400 se start_date > end_date
    """
    if project_id is not None:
        validos = _project_ids_validos()
        if project_id not in validos:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"project_id '{project_id}' inválido. "
                    f"Válidos: {', '.join(sorted(validos)) or '(nenhum — banco indisponível?)'}"
                ),
            )
    _validar_periodo(start_date, end_date)

    cte_sql = """
    SELECT DISTINCT
        f.sk_conjunto,
        f.sk_tempo,
        f.sk_restricao,
        f.val_geracao_conjunto,
        f.val_geracaoreferencia_conjunto
    FROM fato_coff f
    JOIN dim_spe     s ON s.sk_spe     = f.sk_spe
    JOIN dim_projeto p ON p.sk_projeto = s.sk_projeto
    JOIN dim_tempo   t ON t.sk_tempo   = f.sk_tempo
    WHERE f.sk_restricao != 0
    """
    cte_params: list = []
    if project_id is not None:
        cte_sql += " AND p.projeto = ?"
        cte_params.append(project_id)
    cte_sql, cte_params = _filtros_periodo_sql(start_date, end_date, cte_sql, cte_params)

    main_sql = f"""
    WITH eventos_conjunto AS (
        {cte_sql}
    )
    SELECT
        r.cod_razaorestricao,
        COUNT(*) / 2.0                                                   AS horas_com_restricao,
        SUM(GREATEST(
            COALESCE(e.val_geracaoreferencia_conjunto, 0)
            - COALESCE(e.val_geracao_conjunto, 0),
            0
        )) / 2.0                                                         AS mwh_restritos,
        COUNT(*)                                                         AS n_eventos_semihorarios
    FROM eventos_conjunto e
    JOIN dim_restricao r ON r.sk_restricao = e.sk_restricao
    GROUP BY r.cod_razaorestricao
    ORDER BY mwh_restritos DESC NULLS LAST
    """
    try:
        with _conn() as con:
            rows = con.execute(main_sql, cte_params).fetchall()
    except Exception:
        logger.exception("erro em /restrictions/summary")
        raise HTTPException(status_code=500, detail="Erro ao consultar o banco de dados")

    por_razao = [
        RestrictionRow(
            cod_razaorestricao=r[0],
            horas_com_restricao=float(r[1] or 0.0),
            mwh_restritos=float(r[2] or 0.0),
            n_eventos_semihorarios=int(r[3]),
        )
        for r in rows
    ]
    return RestrictionsSummaryResponse(
        project_id=project_id,
        start_date=start_date,
        end_date=end_date,
        total_horas_com_restricao=sum(r.horas_com_restricao for r in por_razao),
        total_mwh_restritos=sum(r.mwh_restritos for r in por_razao),
        por_razao=por_razao,
    )
