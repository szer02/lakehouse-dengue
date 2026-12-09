"""Testes das funções puras do pipeline (sem rede, sem Spark). Rodar: uv run pytest"""

import datetime as dt

import pytest

from src.infodengue_utils import (
    caminho_landing,
    caminhos_da_fatia,
    conferir_resposta,
    deve_tentar_de_novo,
    inicio_ano_epi,
    parametros_api,
    semana_epi,
    semanas_no_ano,
    uf_de_geocode,
    ultima_semana_pedida,
)


def resposta(ano: int, semanas: range | list[int]) -> list[dict]:
    """Resposta sintética no formato da API alertcity (só o campo que a conferência usa)."""
    return [{"SE": ano * 100 + s, "casos": 10} for s in semanas]


# ------------------------------------------------------------ calendário epidemiológico
class TestCalendario:
    @pytest.mark.parametrize(
        ("ano", "domingo"),
        [
            (2024, dt.date(2023, 12, 31)),
            (2025, dt.date(2024, 12, 29)),
            (2026, dt.date(2026, 1, 4)),
        ],
    )
    def test_inicio_do_ano_e_um_domingo_que_contem_4_de_janeiro(self, ano, domingo):
        inicio = inicio_ano_epi(ano)
        assert inicio == domingo
        assert inicio.weekday() == 6
        assert inicio <= dt.date(ano, 1, 4) < inicio + dt.timedelta(days=7)

    @pytest.mark.parametrize(("ano", "semanas"), [(2024, 52), (2025, 53), (2026, 52)])
    def test_semanas_no_ano(self, ano, semanas):
        assert semanas_no_ano(ano) == semanas

    def test_2025_tem_53_semanas_como_a_api_devolveu(self):
        # a SE 202553 começa em 28/12/2025 (data_iniSE da API)
        assert inicio_ano_epi(2025) + dt.timedelta(weeks=52) == dt.date(2025, 12, 28)

    @pytest.mark.parametrize(
        ("dia", "esperado"),
        [
            (dt.date(2026, 12, 9), (2026, 49)),
            (dt.date(2026, 1, 4), (2026, 1)),
            (dt.date(2026, 1, 3), (2025, 53)),  # sábado ainda é da última semana de 2025
            (dt.date(2024, 12, 31), (2025, 1)),  # fim de dezembro já na SE 1 do ano seguinte
        ],
    )
    def test_semana_epi(self, dia, esperado):
        assert semana_epi(dia) == esperado


# ------------------------------------------------------------ extração
class TestExtracao:
    def test_ano_fechado_pede_o_ano_inteiro(self):
        assert ultima_semana_pedida(2025, ano_atual=2026, se_atual=49) == 53

    def test_ano_corrente_pede_ate_a_semana_atual(self):
        assert ultima_semana_pedida(2026, ano_atual=2026, se_atual=49) == 49

    def test_parametros_api(self):
        p = parametros_api(3304557, "dengue", 2025, ano_atual=2026, se_atual=49)
        assert p == {
            "geocode": 3304557,
            "disease": "dengue",
            "format": "json",
            "ew_start": 1,
            "ew_end": 53,
            "ey_start": 2025,
            "ey_end": 2025,
        }

    def test_parametros_recusa_doenca_fora_do_escopo(self):
        with pytest.raises(ValueError, match="fora do escopo"):
            parametros_api(3304557, "zika", 2025, ano_atual=2026, se_atual=49)

    @pytest.mark.parametrize(
        ("status", "tenta"),
        [(429, True), (500, True), (503, True), (400, False), (404, False), (200, False)],
    )
    def test_retry_so_em_429_e_5xx(self, status, tenta):
        assert deve_tentar_de_novo(status) is tenta


# ------------------------------------------------------------ conferência da resposta
class TestConferencia:
    def test_ano_fechado_completo_passa(self):
        assert conferir_resposta(resposta(2025, range(1, 54)), 2025, 2026, 49) == {
            "esperado": 53,
            "recebido": 53,
        }

    def test_ordem_da_resposta_nao_importa(self):
        dados = resposta(2025, range(53, 0, -1))
        assert conferir_resposta(dados, 2025, 2026, 49)["recebido"] == 53

    def test_ano_fechado_faltando_semana_falha(self):
        with pytest.raises(ValueError, match="esperado SE 1..53"):
            conferir_resposta(resposta(2025, range(1, 53)), 2025, 2026, 49)

    def test_semana_repetida_falha(self):
        with pytest.raises(ValueError, match="repetida"):
            conferir_resposta(resposta(2025, [*range(1, 54), 10]), 2025, 2026, 49)

    def test_semana_de_outro_ano_falha(self):
        with pytest.raises(ValueError, match="fora do ano"):
            conferir_resposta(resposta(2025, range(1, 53)) + resposta(2024, [52]), 2025, 2026, 49)

    def test_ano_corrente_continuo_e_atual_passa(self):
        assert conferir_resposta(resposta(2026, range(1, 48)), 2026, 2026, 49) == {
            "esperado": 47,
            "recebido": 47,
        }

    def test_ano_corrente_com_buraco_falha(self):
        semanas = [s for s in range(1, 48) if s != 20]
        with pytest.raises(ValueError, match="esperado SE 1..47"):
            conferir_resposta(resposta(2026, semanas), 2026, 2026, 49)

    def test_ano_corrente_defasado_falha(self):
        with pytest.raises(ValueError, match="defasado"):
            conferir_resposta(resposta(2026, range(1, 40)), 2026, 2026, 49)

    def test_lista_vazia_falha(self):
        # foi o caso da zika em 09/12/2026: a API devolveu [] para todas as capitais
        with pytest.raises(ValueError, match="esperado SE 1..53"):
            conferir_resposta([], 2025, 2026, 49)

    def test_erro_com_http_200_falha(self):
        with pytest.raises(TypeError, match="não é lista"):
            conferir_resposta({"error_message": "The diseases available are: ..."}, 2025, 2026, 49)


# ------------------------------------------------------------ caminhos e derivados
class TestCaminhos:
    def test_caminho_landing_e_deterministico(self):
        base = "/Volumes/dengue/bronze/landing/infodengue/doenca=dengue"
        assert (
            caminho_landing(base, 2025, 3304557)
            == f"{base}/ano=2025/geocode=3304557/alertcity.json"
        )

    def test_caminhos_saem_da_fatia(self):
        c = caminhos_da_fatia("dengue", "chikungunya")
        assert c["landing"].endswith("/landing/infodengue/doenca=chikungunya")
        assert c["checkpoint"].endswith("/checkpoints/infodengue/chikungunya")
        assert c["tabela"] == "dengue.bronze.chikungunya_raw"

    def test_cada_doenca_tem_checkpoint_proprio(self):
        assert (
            caminhos_da_fatia("dengue", "dengue")["checkpoint"]
            != caminhos_da_fatia("dengue", "chikungunya")["checkpoint"]
        )

    @pytest.mark.parametrize(
        ("geocode", "uf"), [(3304557, "RJ"), (5300108, "DF"), (1100205, "RO"), (4314902, "RS")]
    )
    def test_uf_de_geocode(self, geocode, uf):
        assert uf_de_geocode(geocode) == uf

    def test_geocode_invalido(self):
        with pytest.raises(ValueError):
            uf_de_geocode(9999999)
