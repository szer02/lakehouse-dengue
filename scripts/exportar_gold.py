"""Exporta um recorte agregado das tabelas Gold para docs/data/gold.json (página do GitHub Pages).

Só lê o workspace (SELECT em um SQL warehouse). Rodar a partir da raiz do repo:

    uv run python scripts/exportar_gold.py

A autenticação vem do perfil do Databricks CLI (~/.databrickscfg), fora do repositório.
O executável `databricks` precisa estar no PATH. No Windows deste projeto:
    $env:PATH = "$PWD\\.tools;$env:PATH"
"""

import json
import pathlib
from datetime import UTC, datetime

from databricks.sdk import WorkspaceClient

SEMANAS_NA_SERIE = 26  # janela do gráfico de tendência
DESTINO = pathlib.Path(__file__).resolve().parent.parent / "docs" / "data" / "gold.json"

CONSULTAS = {
    "ultima_semana": """
        SELECT max(semana_epi) AS semana_epi, max(data_inicio_semana) AS data_inicio_semana
        FROM dengue.gold.prioridade_semanal
    """,
    "prioridade": """
        SELECT doenca, posicao, geocode, municipio, uf, regiao, nivel_alerta, acao, grupo_acao,
               acelerando, variacao_4s_pct, round(casos_estimados) AS casos_estimados,
               round(incidencia_100k, 1) AS incidencia_100k, round(rt, 2) AS rt, semana_consolidada
        FROM dengue.gold.prioridade_semanal
        WHERE semana_epi = (SELECT max(semana_epi) FROM dengue.gold.prioridade_semanal)
        ORDER BY doenca, posicao
    """,
    "painel": """
        SELECT doenca, regiao, capitais, n_agir_agora, n_atencao, n_monitorar, n_acelerando,
               n_alerta_alto, to_json(capitais_agir_agora) AS capitais_agir_agora,
               to_json(capitais_atencao) AS capitais_atencao
        FROM dengue.gold.painel_semanal
        WHERE semana_epi = (SELECT max(semana_epi) FROM dengue.gold.painel_semanal)
        ORDER BY doenca, regiao
    """,
    "serie": f"""
        SELECT doenca, geocode, semana_epi, data_inicio_semana,
               round(casos_estimados) AS casos_estimados, semana_consolidada
        FROM dengue.gold.tendencia_semanal
        WHERE semana_epi IN (
          SELECT DISTINCT semana_epi FROM dengue.gold.tendencia_semanal
          ORDER BY semana_epi DESC LIMIT {SEMANAS_NA_SERIE}
        )
        ORDER BY doenca, geocode, semana_epi
    """,
    "resumo_anual": """
        SELECT doenca, ano_epi, geocode, municipio, uf, semanas_publicadas, casos,
               incidencia_acumulada_100k, semanas_em_alerta, semana_pico
        FROM dengue.gold.resumo_anual
        ORDER BY doenca, ano_epi, geocode
    """,
}

NUMERICAS = {
    "semana_epi", "posicao", "geocode", "nivel_alerta", "variacao_4s_pct", "casos_estimados",
    "incidencia_100k", "rt", "ano_epi", "semanas_publicadas", "casos",
    "incidencia_acumulada_100k", "semanas_em_alerta", "semana_pico",
    "capitais", "n_agir_agora", "n_atencao", "n_monitorar", "n_acelerando", "n_alerta_alto",
}  # fmt: skip
LISTAS = {"capitais_agir_agora", "capitais_atencao"}  # vêm como JSON (to_json) da Gold


def converter(coluna: str, valor: str | None):
    if valor is None:
        return None
    if coluna in LISTAS:
        return json.loads(valor)
    if coluna in NUMERICAS:
        numero = float(valor)
        return int(numero) if numero.is_integer() else numero
    if valor in ("true", "false"):
        return valor == "true"
    return valor


def main() -> None:
    w = WorkspaceClient()
    warehouse = next(iter(w.warehouses.list())).id
    saida = {
        "gerado_em": datetime.now(UTC).isoformat(timespec="seconds"),
        "fonte": "InfoDengue (Fiocruz/FGV) via dengue.gold.*",
    }
    for nome, sql in CONSULTAS.items():
        r = w.statement_execution.execute_statement(
            statement=sql, warehouse_id=warehouse, wait_timeout="50s"
        )
        if r.status.state.value != "SUCCEEDED":
            raise RuntimeError(f"{nome}: {r.status.error}")
        colunas = [c.name for c in r.manifest.schema.columns]
        linhas = [
            {c: converter(c, v) for c, v in zip(colunas, linha, strict=True)}
            for linha in (r.result.data_array or [])
        ]
        saida[nome] = linhas[0] if nome == "ultima_semana" else linhas
        print(f"{nome}: {len(linhas)} linhas")

    DESTINO.parent.mkdir(parents=True, exist_ok=True)
    DESTINO.write_text(
        json.dumps(saida, ensure_ascii=False, separators=(",", ":")), encoding="utf-8"
    )
    print(f"gravado em {DESTINO} ({DESTINO.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
