"""Funções puras do pipeline InfoDengue.

Calendário epidemiológico, conferência da resposta da API e caminhos. Sem Spark e sem
dbutils: são importadas pelo notebook `bronze_ingestao.py` (no workspace) e testadas
com pytest (localmente e no CI).
"""

from __future__ import annotations

import datetime as dt

DOENCAS = ("dengue", "chikungunya")

UF_POR_CODIGO = {
    11: "RO", 12: "AC", 13: "AM", 14: "RR", 15: "PA", 16: "AP", 17: "TO",
    21: "MA", 22: "PI", 23: "CE", 24: "RN", 25: "PB", 26: "PE", 27: "AL", 28: "SE", 29: "BA",
    31: "MG", 32: "ES", 33: "RJ", 35: "SP", 41: "PR", 42: "SC", 43: "RS",
    50: "MS", 51: "MT", 52: "GO", 53: "DF",
}  # fmt: skip


# ---------------------------------------------------------------- calendário epidemiológico
def inicio_ano_epi(ano: int) -> dt.date:
    """Domingo que abre a SE 1: a semana (domingo a sábado) que contém o dia 4 de janeiro."""
    d4 = dt.date(ano, 1, 4)
    return d4 - dt.timedelta(days=(d4.weekday() + 1) % 7)  # weekday(): seg=0 ... dom=6


def semanas_no_ano(ano: int) -> int:
    """52 ou 53 semanas epidemiológicas."""
    return (inicio_ano_epi(ano + 1) - inicio_ano_epi(ano)).days // 7


def semana_epi(dia: dt.date) -> tuple[int, int]:
    """(ano epidemiológico, semana) de uma data.

    Datas do fim de dezembro podem cair na SE 1 do ano seguinte.
    """
    ano = dia.year + 1
    while inicio_ano_epi(ano) > dia:
        ano -= 1
    return ano, (dia - inicio_ano_epi(ano)).days // 7 + 1


# ---------------------------------------------------------------- extração
def ultima_semana_pedida(ano: int, ano_atual: int, se_atual: int) -> int:
    """Até qual semana pedir à API: o ano inteiro se já fechou, senão até a semana corrente."""
    return semanas_no_ano(ano) if ano < ano_atual else se_atual


def parametros_api(geocode: int, doenca: str, ano: int, ano_atual: int, se_atual: int) -> dict:
    if doenca not in DOENCAS:
        raise ValueError(f"doença fora do escopo: {doenca}")
    return {
        "geocode": geocode,
        "disease": doenca,
        "format": "json",
        "ew_start": 1,
        "ew_end": ultima_semana_pedida(ano, ano_atual, se_atual),
        "ey_start": ano,
        "ey_end": ano,
    }


def deve_tentar_de_novo(status_code: int) -> bool:
    """Retry só no que é transitório: 429 (limite de requisições) e 5xx (erro do servidor)."""
    return status_code == 429 or status_code >= 500


def conferir_resposta(
    dados: object, ano: int, ano_atual: int, se_atual: int, atraso_max: int = 4
) -> dict:
    """Confere a resposta da API ANTES de gravar. Levanta exceção se algo não bate.

    - a resposta é uma lista (a API devolve 200 com {"error_message": ...} para doença inválida);
    - nenhuma semana repetida e todas do ano pedido;
    - ano fechado: exatamente as semanas 1..52/53;
    - ano corrente: sequência contínua 1..última, com no máximo `atraso_max` semanas de atraso.
    """
    if not isinstance(dados, list):
        raise TypeError(f"resposta não é lista: {str(dados)[:200]}")

    semanas = [linha["SE"] for linha in dados]
    if len(semanas) != len(set(semanas)):
        raise ValueError("semana repetida na resposta")
    if any(se // 100 != ano for se in semanas):
        raise ValueError("semana fora do ano pedido")

    if ano < ano_atual:
        esperado = semanas_no_ano(ano)
    else:
        maior = max(semanas) % 100 if semanas else 0
        if se_atual - maior > atraso_max:
            raise ValueError(f"dado defasado: última SE {maior}, hoje SE {se_atual}")
        esperado = maior

    numeros = sorted(se % 100 for se in semanas)
    if numeros != list(range(1, esperado + 1)):
        raise ValueError(f"esperado SE 1..{esperado}, recebido {len(semanas)} semanas")
    return {"esperado": esperado, "recebido": len(semanas)}


# ---------------------------------------------------------------- caminhos e derivados
def caminho_landing(base: str, ano: int, geocode: int) -> str:
    """Caminho determinístico do arquivo: rodar de novo sobrescreve, nunca duplica."""
    return f"{base}/ano={ano}/geocode={geocode}/alertcity.json"


def caminhos_da_fatia(catalogo: str, doenca: str) -> dict:
    """Landing, checkpoint e tabela Bronze derivados da fatia `doenca`.

    Ninguém escolhe caminho na mão.
    """
    if doenca not in DOENCAS:
        raise ValueError(f"doença fora do escopo: {doenca}")
    return {
        "landing": f"/Volumes/{catalogo}/bronze/landing/infodengue/doenca={doenca}",
        "checkpoint": f"/Volumes/{catalogo}/bronze/checkpoints/infodengue/{doenca}",
        "tabela": f"{catalogo}.bronze.{doenca}_raw",
    }


def uf_de_geocode(geocode: int) -> str:
    """Sigla da UF pelos 2 primeiros dígitos do código IBGE do município."""
    codigo = geocode // 100000
    if codigo not in UF_POR_CODIGO:
        raise ValueError(f"geocode inválido: {geocode}")
    return UF_POR_CODIGO[codigo]
