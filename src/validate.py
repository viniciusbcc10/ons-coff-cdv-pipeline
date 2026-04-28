"""
Validações prescritivas do pipeline COFF.

A diferença em relação aos `*_report` que vivem em `pipeline.py`:
os reports são **descritivos** (observam e registram, nunca param o pipeline).
As funções aqui são **prescritivas** — cada uma classifica seu resultado em
`severity = "warning" | "error"` e o `run_validate` decide se aborta.

Quatro grupos de checks:
    A — Schema validation         (severity error)
    B — Regras de negócio         (warning ou error dependendo do impacto)
    C — Completude e continuidade temporal
    D — Integridade referencial   (severity error)

Cada função de validação retorna um dict no formato:
    {"nome": str, "severity": "warning"|"error", "passou": bool, "detalhe": str}

`run_validate` é o ponto de entrada chamado pelo `pipeline.py`. Roda tudo
em conexão **read-only** ao DuckDB e levanta `SystemExit(1)` se algum check
com `severity="error"` falhar — antes dos exports, para que o pipeline não
grave Parquet em cima de dado corrompido.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import duckdb

from ._db import connect

logger = logging.getLogger(__name__)


# Lista de projetos que têm comissionamento documentado e por isso podem
# ficar abaixo do threshold de completude sem virar ERROR. TGR está aqui
# porque das suas 11 SPEs, RAF11 nunca entrou em operação no período e
# outras 6 só entraram ao longo dos 6 meses (5→9→10 SPEs ativas).
PROJETOS_COMISSIONAMENTO_PROGRESSIVO = {"TGR"}

# RAF11 (TGR) é a única SPE da CDV que está cadastrada mas não tem dados
# operacionais publicados pelo ONS — ver explicacao_parte2.md seção 7.
RAF11_CEG_NUCLEO = "050017-8"


# ---------------------------------------------------------------------------
# GRUPO A — Schema Validation
# ---------------------------------------------------------------------------

# As colunas e tipos abaixo refletem o DDL de models.py. Se alguém mudar
# o DDL sem atualizar aqui, o validate trava em ERROR — exatamente o
# comportamento que se quer (mudança de schema não pode ser silenciosa).
_SCHEMA_FATO_COFF = {
    "sk_tempo":                       ("INTEGER",   True),
    "sk_spe":                         ("INTEGER",   True),
    "sk_conjunto":                    ("INTEGER",   True),
    "sk_restricao":                   ("INTEGER",   True),
    "val_ventoverificado":            ("DOUBLE",    False),
    "val_geracaoestimada":            ("DOUBLE",    False),
    "val_geracaoverificada":          ("DOUBLE",    False),
    "val_geracao_conjunto":           ("DOUBLE",    False),
    "val_geracaolimitada_conjunto":   ("DOUBLE",    False),
    "val_disponibilidade_conjunto":   ("DOUBLE",    False),
    "val_geracaoreferencia_conjunto": ("DOUBLE",    False),
}

_SCHEMA_DIM_TEMPO = {
    "sk_tempo":      ("INTEGER",   True),
    "din_instante":  ("TIMESTAMP", True),
    "ano_mes":       ("VARCHAR",   True),
    "is_fim_semana": ("BOOLEAN",   True),
}

_SCHEMA_DIM_SPE = {
    "sk_spe":             ("INTEGER", True),
    "ceg_nucleo":         ("VARCHAR", True),
    "spe_codigo":         ("VARCHAR", True),
    "sk_projeto":         ("INTEGER", True),
    # sk_conjunto pode ser NULL — a RAF11 não tem conjunto associado
    # nos dados ONS; NOT NULL aqui rejeitaria a SPE injustamente.
    "sk_conjunto":        ("INTEGER", False),
    "is_current":         ("BOOLEAN", True),
    "dt_inicio_vigencia": ("DATE",    True),
}

_SCHEMA_DIM_PROJETO = {
    "sk_projeto":  ("INTEGER", True),
    "projeto":     ("VARCHAR", True),
    "nom_projeto": ("VARCHAR", True),
}

_SCHEMA_DIM_CONJUNTO = {
    "sk_conjunto":       ("INTEGER", True),
    "complexo_join_key": ("VARCHAR", True),
    "nom_conjunto":      ("VARCHAR", True),
}

_SCHEMA_DIM_RESTRICAO = {
    "sk_restricao":  ("INTEGER", True),
    "tem_restricao": ("BOOLEAN", True),
}


def _checar_schema(con, tabela: str, esperado: dict) -> dict:
    """
    Compara `PRAGMA table_info(tabela)` contra um dict de
    {nome_coluna: (tipo_esperado, notnull_esperado)}.

    Falha se faltar coluna, se o tipo divergir, ou se a flag NOT NULL
    estiver diferente do esperado.
    """
    rows = con.execute(f"PRAGMA table_info({tabela})").fetchall()
    # PRAGMA table_info: (cid, name, type, notnull, dflt_value, pk)
    presentes = {r[1]: (r[2], bool(r[3])) for r in rows}

    problemas: list[str] = []
    for col, (tipo_esp, nn_esp) in esperado.items():
        if col not in presentes:
            problemas.append(f"coluna ausente: '{col}' (esperado {tipo_esp})")
            continue
        tipo_real, nn_real = presentes[col]
        if tipo_real != tipo_esp:
            problemas.append(
                f"'{col}': tipo {tipo_real} (esperado {tipo_esp})"
            )
        if nn_real != nn_esp:
            problemas.append(
                f"'{col}': notnull={nn_real} (esperado {nn_esp})"
            )

    passou = not problemas
    detalhe = (
        f"ok — {len(esperado)} colunas presentes com tipo correto"
        if passou
        else f"{len(problemas)} problema(s): " + "; ".join(problemas)
    )
    return {
        "nome": f"schema_{tabela}",
        "severity": "error",
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_schema_fato(con) -> dict:
    """
    Schema da fato_coff. ERROR sempre — schema errado é bug estrutural,
    não dado ruim. Se uma coluna some, todo SQL downstream quebra.
    """
    return _checar_schema(con, "fato_coff", _SCHEMA_FATO_COFF)


def _validar_schema_dims(con) -> list[dict]:
    """
    Schema das 5 dimensões. Cada uma é um check independente para que o
    log identifique exatamente qual dimensão tem problema.
    """
    pares = [
        ("dim_tempo",     _SCHEMA_DIM_TEMPO),
        ("dim_projeto",   _SCHEMA_DIM_PROJETO),
        ("dim_conjunto",  _SCHEMA_DIM_CONJUNTO),
        ("dim_spe",       _SCHEMA_DIM_SPE),
        ("dim_restricao", _SCHEMA_DIM_RESTRICAO),
    ]
    return [_checar_schema(con, t, esperado) for t, esperado in pares]


# ---------------------------------------------------------------------------
# GRUPO B — Regras de Negócio
# ---------------------------------------------------------------------------

def _validar_geracao_nao_negativa(con) -> dict:
    """
    val_geracaoverificada >= 0. Geração eólica é fisicamente positiva —
    qualquer valor negativo é ruído de medição ou erro de publicação.

    Severity:
      - WARNING se ≤ 5% das linhas violam (ruído ocasional aceitável)
      - ERROR   se > 5% violam (problema estrutural — investigar urgente)
    """
    total = con.execute("SELECT COUNT(*) FROM fato_coff").fetchone()[0]
    violacoes = con.execute(
        "SELECT COUNT(*) FROM fato_coff WHERE val_geracaoverificada < 0"
    ).fetchone()[0]
    pct = (violacoes / total * 100) if total else 0.0

    severity = "error" if pct > 5 else "warning"
    passou = violacoes == 0
    detalhe = (
        "ok — nenhuma violação"
        if passou
        else f"{violacoes:,} linhas com val_geracaoverificada < 0 "
             f"({pct:.3f}% do total de {total:,})"
    )
    return {
        "nome": "geracao_nao_negativa",
        "severity": severity,
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_vento_faixa_plausivel(con) -> dict:
    """
    0 <= val_ventoverificado <= 40 m/s.

    A faixa 0–40 m/s cobre o que um anemômetro razoável mede em parque
    eólico. Acima de 40 m/s é provável erro de sensor (ou furacão — caso
    em que turbinas estariam paradas, então sem geração relevante).

    NULLs são aceitos (vento pode ser nulo quando flg_dadoventoinvalido=1
    descartou o ponto na etapa de transform).

    Severity: WARNING — sensor fora de faixa é esperado ocasionalmente.
    """
    violacoes = con.execute(
        """
        SELECT COUNT(*) FROM fato_coff
        WHERE val_ventoverificado IS NOT NULL
          AND (val_ventoverificado < 0 OR val_ventoverificado > 40)
        """
    ).fetchone()[0]
    total_nao_nulo = con.execute(
        "SELECT COUNT(*) FROM fato_coff WHERE val_ventoverificado IS NOT NULL"
    ).fetchone()[0]
    pct = (violacoes / total_nao_nulo * 100) if total_nao_nulo else 0.0

    passou = violacoes == 0
    detalhe = (
        f"ok — {total_nao_nulo:,} leituras de vento, todas em [0, 40] m/s"
        if passou
        else f"{violacoes:,} leituras fora de [0, 40] m/s "
             f"({pct:.3f}% das {total_nao_nulo:,} leituras não-nulas)"
    )
    return {
        "nome": "vento_faixa_plausivel",
        "severity": "warning",
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_limitacao_nao_excede_referencia(con) -> dict:
    """
    val_geracaolimitada_conjunto <= val_geracaoreferencia_conjunto.

    Regra que o README do case prevê como definição matemática do COFF:
    o operador *limita* a geração para abaixo da capacidade de *referência*.
    Aplicada apenas onde ambas as colunas são NOT NULL — NULL em
    val_geracaolimitada_conjunto significa "sem restrição ativa" e a
    comparação não faz sentido.

    Investigação dos dados reais do ONS (out/2025–mar/2026):
    a regra é violada em ~30% das linhas com restrição ativa. Isso parece
    indicar que `val_geracaolimitada_conjunto` representa a **capacidade
    autorizada (potência instalada autorizada em MW)**, enquanto
    `val_geracaoreferencia_conjunto` é a **geração de referência dadas as
    condições reais de vento (energia possível em MWh)** — ou seja, o ONS
    pode autorizar 60 MW de potência mesmo quando o vento naquela semi-hora
    só permitiria gerar 31 MW. Não é violação física, é semântica diferente
    do que o nome das colunas sugere.

    Mantenho o check porque o README pede e ele tem valor diagnóstico —
    se um dia o ONS mudar a semântica, queremos detectar. Mas a severity
    é fixa em WARNING (não ERROR): o que parece ser "violação massiva"
    é, na verdade, característica conhecida da fonte. Deve ficar visível
    no log a cada run, sem abortar o pipeline.

    `val_geracaoreferenciafinal_conjunto` (que conceitualmente seria mais
    apropriada) está NULL em ~97% das linhas, então não substitui.
    """
    candidatos = con.execute(
        """
        SELECT COUNT(*) FROM fato_coff
        WHERE val_geracaolimitada_conjunto   IS NOT NULL
          AND val_geracaoreferencia_conjunto IS NOT NULL
        """
    ).fetchone()[0]
    violacoes = con.execute(
        """
        SELECT COUNT(*) FROM fato_coff
        WHERE val_geracaolimitada_conjunto   IS NOT NULL
          AND val_geracaoreferencia_conjunto IS NOT NULL
          AND val_geracaolimitada_conjunto > val_geracaoreferencia_conjunto
        """
    ).fetchone()[0]
    pct = (violacoes / candidatos * 100) if candidatos else 0.0

    passou = violacoes == 0
    detalhe = (
        f"ok — {candidatos:,} pares limitada/referência avaliados, "
        f"todos respeitam limitada ≤ referência"
        if passou
        else f"{violacoes:,} linhas com limitada > referência "
             f"({pct:.3f}% das {candidatos:,} com restrição ativa). "
             f"Característica conhecida do ONS: limitada parece ser "
             f"capacidade autorizada (potência), referência é geração "
             f"possível dadas as condições de vento — semânticas distintas."
    )
    return {
        "nome": "limitacao_nao_excede_referencia",
        "severity": "warning",
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_disponibilidade_nao_negativa(con) -> dict:
    """
    val_disponibilidade_conjunto >= 0. Disponibilidade é uma fração da
    capacidade — fisicamente não-negativa.
    Severity: WARNING (raro mas não estrutural).
    """
    violacoes = con.execute(
        """
        SELECT COUNT(*) FROM fato_coff
        WHERE val_disponibilidade_conjunto IS NOT NULL
          AND val_disponibilidade_conjunto < 0
        """
    ).fetchone()[0]
    passou = violacoes == 0
    detalhe = (
        "ok — todas as leituras de disponibilidade são ≥ 0"
        if passou
        else f"{violacoes:,} linhas com val_disponibilidade_conjunto < 0"
    )
    return {
        "nome": "disponibilidade_nao_negativa",
        "severity": "warning",
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_sk_restricao_zero_presente(con) -> dict:
    """
    A linha sk_restricao=0 com tem_restricao=FALSE é a âncora para
    "sem restrição ativa" — ~59% das linhas da fato apontam para ela.
    Se essa linha sumir, toda fato sem restrição fica com FK inválida.
    Severity: ERROR.
    """
    n = con.execute(
        """
        SELECT COUNT(*) FROM dim_restricao
        WHERE sk_restricao = 0
          AND tem_restricao = FALSE
          AND cod_razaorestricao  IS NULL
          AND cod_origemrestricao IS NULL
          AND dsc_restricao       IS NULL
        """
    ).fetchone()[0]
    passou = n == 1
    detalhe = (
        "ok — sk_restricao=0 ('sem restrição') presente"
        if passou
        else f"linha âncora sk_restricao=0 ausente ou divergente "
             f"(esperado 1 linha com tem_restricao=FALSE e demais campos NULL, "
             f"encontrado {n})"
    )
    return {
        "nome": "sk_restricao_zero_presente",
        "severity": "error",
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_raf11_sem_dados_fato(con) -> dict:
    """
    A SPE RAF11 (ceg_nucleo='050017-8', projeto TGR) está cadastrada
    em dim_spe mas o ONS não publica dados operacionais para ela. A CDV
    tem 47 SPEs em carteira; só 46 aparecem em fato_coff.

    Se RAF11 aparecer em fato_coff, algo mudou no ONS — investigar.
    Severity: WARNING (não é erro, é mudança de premissa).
    """
    n = con.execute(
        """
        SELECT COUNT(*) FROM fato_coff f
        JOIN dim_spe s ON s.sk_spe = f.sk_spe
        WHERE s.ceg_nucleo = ?
        """,
        [RAF11_CEG_NUCLEO],
    ).fetchone()[0]
    passou = n == 0
    detalhe = (
        "ok — RAF11 ausente da fato (esperado: ONS não publica dados dela)"
        if passou
        else f"RAF11 apareceu em fato_coff com {n:,} linhas — "
             f"o ONS começou a publicar? atualizar a documentação."
    )
    return {
        "nome": "raf11_sem_dados_fato",
        "severity": "warning",
        "passou": passou,
        "detalhe": detalhe,
    }


# ---------------------------------------------------------------------------
# GRUPO C — Completude e Continuidade Temporal
# ---------------------------------------------------------------------------

def _validar_continuidade_dim_tempo(con) -> dict:
    """
    dim_tempo deve ser uma sequência contínua de semi-horas: o intervalo
    entre cada `din_instante` consecutivo tem que ser exatamente 30 min.

    LAG() retorna o timestamp anterior em ordem; se houver gap, a
    diferença em segundos é diferente de 1800.

    Severity: ERROR — gap em dim_tempo significa que toda análise
    temporal contra a fato vai ter "buraco" sem aviso.
    """
    rows = con.execute(
        """
        WITH com_lag AS (
            SELECT
                din_instante,
                LAG(din_instante) OVER (ORDER BY din_instante) AS prev
            FROM dim_tempo
        )
        SELECT COUNT(*)
        FROM com_lag
        WHERE prev IS NOT NULL
          AND date_diff('second', prev, din_instante) <> 1800
        """
    ).fetchone()
    gaps = rows[0]
    total = con.execute("SELECT COUNT(*) FROM dim_tempo").fetchone()[0]
    passou = gaps == 0
    detalhe = (
        f"ok — {total:,} semi-horas contínuas, sem gaps"
        if passou
        else f"{gaps} gap(s) detectado(s) em dim_tempo "
             f"(intervalo entre din_instante consecutivos != 30 min)"
    )
    return {
        "nome": "continuidade_dim_tempo",
        "severity": "error",
        "passou": passou,
        "detalhe": detalhe,
    }


def _validar_completude_por_projeto(con, threshold_pct: float) -> list[dict]:
    """
    Para cada projeto em dim_projeto, calcula:
        completude = linhas_recebidas / linhas_esperadas * 100

    `linhas_esperadas` = (n_spes_ativas_do_projeto) × (n_semihoras_dim_tempo).
    Excluo a RAF11 do `n_spes_ativas` (pelo ceg_nucleo) — se contasse, o
    threshold ficaria injustamente penalizado.

    Severity por projeto:
      - WARNING se threshold-10 ≤ pct < threshold
      - ERROR   se pct < threshold-10
    Exceção: se o projeto está em PROJETOS_COMISSIONAMENTO_PROGRESSIVO,
    a severity nunca passa de WARNING — comissionamento é evento de
    negócio documentado, não bug.

    O detalhe inclui n_spes, linhas_esperadas, linhas_recebidas — tudo
    legível por analista de negócio.
    """
    n_semihoras = con.execute("SELECT COUNT(*) FROM dim_tempo").fetchone()[0]
    rows = con.execute(
        """
        SELECT
            p.projeto,
            COUNT(DISTINCT s.sk_spe) FILTER (
                WHERE s.is_current AND s.ceg_nucleo <> ?
            ) AS n_spes_ativas,
            (SELECT COUNT(*) FROM fato_coff f
             JOIN dim_spe s2 ON s2.sk_spe = f.sk_spe
             WHERE s2.sk_projeto = p.sk_projeto)             AS recebidas
        FROM dim_projeto p
        LEFT JOIN dim_spe s ON s.sk_projeto = p.sk_projeto
        GROUP BY p.projeto, p.sk_projeto
        ORDER BY p.projeto
        """,
        [RAF11_CEG_NUCLEO],
    ).fetchall()

    resultados: list[dict] = []
    for projeto, n_spes, recebidas in rows:
        esperadas = n_spes * n_semihoras
        pct = (recebidas / esperadas * 100) if esperadas else 0.0

        # severity natural baseada no % vs threshold
        if pct >= threshold_pct:
            severity = "warning"  # placeholder — sobrescrevo abaixo se passou
            passou = True
        elif pct >= threshold_pct - 10:
            severity = "warning"
            passou = False
        else:
            severity = "error"
            passou = False

        # exceção: comissionamento progressivo. Mantém passou=False mas
        # rebaixa severity de error para warning, e enriquece o detalhe.
        nota = ""
        if projeto in PROJETOS_COMISSIONAMENTO_PROGRESSIVO and not passou:
            severity = "warning"
            nota = " — comissionamento progressivo documentado"

        detalhe = (
            f"{projeto}: {pct:.2f}% ({recebidas:,}/{esperadas:,} linhas, "
            f"{n_spes} SPEs ativas × {n_semihoras:,} semi-horas)"
            f"{' — abaixo do threshold ' + str(threshold_pct) + '%' if not passou else ''}"
            f"{nota}"
        )
        resultados.append({
            "nome": f"completude_{projeto}",
            "severity": severity,
            "passou": passou,
            "detalhe": detalhe,
        })
    return resultados


def _validar_freshness(con, freshness_mes: str) -> dict:
    """
    MAX(t.ano_mes) em fato_coff deve ser >= freshness_mes.

    Cenários cobertos:
      - ONS atrasou publicação → mês mais recente esperado não está em fato
      - END_MONTH errado no .env → mesma sintoma, causa diferente
      - Fato corrompida ou parcial → mês mais recente menor que esperado

    Comparação string (YYYY-MM) é ordenável lexicograficamente.

    Severity: WARNING — o pipeline não sabe distinguir as causas, e em
    nenhum dos cenários quer parar a execução sem o operador ver o aviso.
    """
    max_ano_mes = con.execute(
        """
        SELECT MAX(t.ano_mes)
        FROM fato_coff f
        JOIN dim_tempo t ON t.sk_tempo = f.sk_tempo
        """
    ).fetchone()[0]
    passou = max_ano_mes is not None and max_ano_mes >= freshness_mes
    detalhe = (
        f"ok — mês mais recente em fato_coff é {max_ano_mes} "
        f"(esperado >= {freshness_mes})"
        if passou
        else f"mês mais recente em fato_coff é {max_ano_mes!r} "
             f"(esperado >= {freshness_mes}) — possível atraso do ONS "
             f"ou janela mal configurada"
    )
    return {
        "nome": "freshness",
        "severity": "warning",
        "passou": passou,
        "detalhe": detalhe,
    }


# ---------------------------------------------------------------------------
# GRUPO D — Integridade Referencial
# ---------------------------------------------------------------------------

def _validar_integridade_referencial(con) -> list[dict]:
    """
    Replica e expande os 6 checks de FK que models.py já roda durante o
    populamento. Aqui rodam de novo, **independentes** do run_model:
    é defesa em profundidade — se o validate for chamado isoladamente
    (ex: depois de reload manual), as FKs continuam sendo verificadas.

    Checks:
      1-4. Toda linha da fato bate com sk_tempo, sk_spe, sk_conjunto,
           sk_restricao em suas dims.
      5.   Toda fato aponta para uma versão SCD2 com is_current=TRUE.
           (Se um dia a fato apontasse para uma versão histórica, isso
           poderia bagunçar consultas que assumem a versão atual.)

    Severity: ERROR — FK quebrada é dado corrompido.
    """
    fk_checks = [
        ("fk_fato_dim_tempo",
         """SELECT COUNT(*) FROM fato_coff f
            LEFT JOIN dim_tempo t ON t.sk_tempo = f.sk_tempo
            WHERE t.sk_tempo IS NULL"""),
        ("fk_fato_dim_spe",
         """SELECT COUNT(*) FROM fato_coff f
            LEFT JOIN dim_spe s ON s.sk_spe = f.sk_spe
            WHERE s.sk_spe IS NULL"""),
        ("fk_fato_dim_conjunto",
         """SELECT COUNT(*) FROM fato_coff f
            LEFT JOIN dim_conjunto c ON c.sk_conjunto = f.sk_conjunto
            WHERE c.sk_conjunto IS NULL"""),
        ("fk_fato_dim_restricao",
         """SELECT COUNT(*) FROM fato_coff f
            LEFT JOIN dim_restricao r ON r.sk_restricao = f.sk_restricao
            WHERE r.sk_restricao IS NULL"""),
        ("fato_aponta_para_versao_corrente_dim_spe",
         """SELECT COUNT(*) FROM fato_coff f
            JOIN dim_spe s ON s.sk_spe = f.sk_spe
            WHERE s.is_current = FALSE"""),
    ]
    resultados: list[dict] = []
    for nome, sql in fk_checks:
        violacoes = con.execute(sql).fetchone()[0]
        passou = violacoes == 0
        detalhe = (
            "ok — nenhuma violação"
            if passou
            else f"{violacoes:,} violações de FK"
        )
        resultados.append({
            "nome": nome,
            "severity": "error",
            "passou": passou,
            "detalhe": detalhe,
        })
    return resultados


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def run_validate(db_path: str | Path, cfg: dict) -> dict:
    """
    Executa todos os grupos (A–D) e agrega o resultado.

    Loga cada check individualmente:
      - INFO  se passou
      - WARNING se severity=warning e !passou
      - ERROR   se severity=error e !passou

    Ao final:
      - Se algum check com severity=error falhou → log CRITICAL listando
        todos os erros e sys.exit(1) (pipeline para antes dos exports).
      - Se só warnings falharam → log WARNING resumo, pipeline segue.
      - Se tudo passou → log INFO resumo.

    Retorna dict serializável para entrar no quality_report.json:
        {"total", "passou", "warnings_falhos", "errors_falhos", "resultados"}
    """
    threshold = cfg.get("completude_threshold", 95.0)
    freshness_mes = cfg.get("freshness_mes", cfg.get("end_month"))

    logger.info("=== VALIDATE: %s ===", db_path)
    logger.info(
        "config: completude_threshold=%s, freshness_mes=%s",
        threshold, freshness_mes,
    )

    resultados: list[dict] = []
    con = connect(db_path, read_only=True)
    try:
        # Grupo A — schema (1 + 5 = 6 checks)
        resultados.append(_validar_schema_fato(con))
        resultados.extend(_validar_schema_dims(con))

        # Grupo B — regras de negócio (6 checks)
        resultados.append(_validar_geracao_nao_negativa(con))
        resultados.append(_validar_vento_faixa_plausivel(con))
        resultados.append(_validar_limitacao_nao_excede_referencia(con))
        resultados.append(_validar_disponibilidade_nao_negativa(con))
        resultados.append(_validar_sk_restricao_zero_presente(con))
        resultados.append(_validar_raf11_sem_dados_fato(con))

        # Grupo C — completude e continuidade (1 + 7 + 1 = 9 checks)
        resultados.append(_validar_continuidade_dim_tempo(con))
        resultados.extend(_validar_completude_por_projeto(con, threshold))
        resultados.append(_validar_freshness(con, freshness_mes))

        # Grupo D — integridade referencial (5 checks)
        resultados.extend(_validar_integridade_referencial(con))
    finally:
        con.close()

    # Log de cada resultado individualmente
    for r in resultados:
        nome, sev, passou, detalhe = r["nome"], r["severity"], r["passou"], r["detalhe"]
        if passou:
            logger.info("[validate] %s: %s", nome, detalhe)
        elif sev == "warning":
            logger.warning("[validate] %s (WARNING): %s", nome, detalhe)
        else:
            logger.error("[validate] %s (ERROR): %s", nome, detalhe)

    # Agregação
    total = len(resultados)
    passaram = sum(1 for r in resultados if r["passou"])
    errors_falhos   = [r for r in resultados if not r["passou"] and r["severity"] == "error"]
    warnings_falhos = [r for r in resultados if not r["passou"] and r["severity"] == "warning"]

    sumario = {
        "total":            total,
        "passou":           passaram,
        "warnings_falhos":  warnings_falhos,
        "errors_falhos":    errors_falhos,
        "resultados":       resultados,
    }

    if errors_falhos:
        logger.critical(
            "validate ABORTOU o pipeline — %d erro(s) crítico(s):",
            len(errors_falhos),
        )
        for r in errors_falhos:
            logger.critical("  - %s: %s", r["nome"], r["detalhe"])
        logger.critical(
            "abortando antes dos exports — corrija os erros e rode novamente."
        )
        sys.exit(1)

    if warnings_falhos:
        logger.warning(
            "validate concluído com %d warning(s) — pipeline segue.",
            len(warnings_falhos),
        )
    else:
        logger.info("validate concluído — todos os %d checks passaram.", total)

    return sumario
