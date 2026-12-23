"""Telegram reducido (23/12/2026). Nunca envía ni escribe en data/ real."""
import json
import os
import re
import sys
from datetime import datetime

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import inicio as ini
from src import telegram_simple as tg


def _pos(t, v0=1000, v1=700, **k):
    return {"ticker": t, "mercado": "MERVAL", "valor_inicial_usd": v0, "valor_actual_usd": v1,
            "fecha_compra": "2026-05-16", "precio_compra_usd": 10.0, **k}


def _precios(hasta="2026-12-23"):
    i = pd.bdate_range(end=hasta, periods=270)
    return {k: pd.DataFrame({c: np.linspace(100, 110, 270), "A": 1.0}, index=i) for k, _, _, c in ini.MERCADOS}


@pytest.fixture
def amb(tmp_path, monkeypatch):
    import src.github_persistence as gp
    import src.notifier as nt
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DASHBOARD_COMPLETO", raising=False)
    os.makedirs("data")
    env = {"msgs": [], "ok": True}
    monkeypatch.setattr(gp, "push_file", lambda *a, **k: True)
    monkeypatch.setattr(gp, "pull_file", lambda *a, **k: False)
    monkeypatch.setattr(nt, "_gate_estados", lambda: {})
    monkeypatch.setattr(nt, "_send_message", lambda t, **k: (env["msgs"].append(t), env["ok"])[1])
    tg.forzar_proximo(False)

    def cartera(*pos):
        json.dump({"positions": list(pos)}, open("data/portfolio.json", "w"))
    env["cartera"] = cartera
    env["enviar"] = lambda dia, hora, hasta=None: tg.enviar(
        [], _precios(hasta or f"2026-12-{dia}"), ahora=datetime(2026, 12, dia, hora), link="https://x/a?b=1&c=2")
    return env


def test_un_informe_por_dia_habil_desde_las_18(amb):
    amb["cartera"](_pos("A"))
    assert [amb["enviar"](23, h) for h in (12, 15, 18, 19, 22)] == ["nada", "nada", "informe", "nada", "nada"]
    assert amb["enviar"](26, 19, "2026-12-24") == "nada"      # sábado
    assert len(amb["msgs"]) == 1


def test_run_fuerza_informe_y_no_anula_el_del_dia(amb):
    amb["cartera"](_pos("A"))
    tg.forzar_proximo()
    assert amb["enviar"](23, 11) == "informe"
    assert amb["enviar"](23, 12) == "nada"                    # se consume
    assert amb["enviar"](23, 18) == "informe"


def test_stop_avisa_una_sola_vez(amb):
    amb["cartera"](_pos("VIEJA", precio_actual_usd=1, stop_loss=2), _pos("B", precio_actual_usd=5, stop_loss=4))
    assert amb["enviar"](21, 10) == "nada"                    # lo existente no es novedad
    amb["cartera"](_pos("VIEJA", precio_actual_usd=1, stop_loss=2), _pos("B", precio_actual_usd=3, stop_loss=4))
    assert amb["enviar"](21, 11) == "novedades"
    assert "<b>B</b> bajó de su stop: USD 3,00 (stop 4,00)" in amb["msgs"][-1] and "VIEJA" not in amb["msgs"][-1]
    assert amb["enviar"](21, 12) == "nada"
    amb["cartera"](_pos("B", precio_actual_usd=5, stop_loss=4))
    assert amb["enviar"](22, 11) == "nada"
    amb["cartera"](_pos("B", precio_actual_usd=3, stop_loss=4))
    assert amb["enviar"](23, 11) == "nada"                    # oscila: no repite


def test_si_telegram_falla_no_se_pierde_la_novedad(amb):
    amb["cartera"](_pos("B", precio_actual_usd=5, stop_loss=4))
    amb["enviar"](21, 10)
    amb["cartera"](_pos("B", precio_actual_usd=3, stop_loss=4))
    amb["ok"] = False
    assert amb["enviar"](21, 11) == "error"
    amb["ok"] = True
    assert amb["enviar"](21, 12) == "novedades"


def test_datos_viejos_avisan(amb):
    amb["cartera"](_pos("A"))
    amb["enviar"](21, 10)
    assert amb["enviar"](23, 11, "2026-12-10") == "novedades"
    assert "Datos de <b>Merval</b>" in amb["msgs"][-1] and "S&amp;P 500" in amb["msgs"][-1]


def test_objetivo_debajo_del_costo_no_es_ganancia():
    glob = _pos("GLOB", precio_actual_usd=2.375, target=1.97, stop_loss=1.6)
    buena = _pos("B", precio_actual_usd=13, target=12)
    assert tg.stops_y_objetivos([glob, buena]) == ([], [("B", 13.0, 12.0)], 1)
    assert tg.stops_y_objetivos([_pos("N", stop_loss=None, target="x")]) == ([], [], 0)


def test_variacion_ignora_compras_y_fin_de_semana():
    h = [{"date": "2026-12-21", "valor_total_usd": 100, "valor_inicial_usd": 150},
         {"date": "2026-12-22", "valor_total_usd": 98, "valor_inicial_usd": 150}]
    v = tg.variacion_desde_anterior(h)
    assert v["usd"] == pytest.approx(-2) and v["pct"] == pytest.approx(-2)
    h[1]["valor_inicial_usd"] = 200
    assert tg.variacion_desde_anterior(h) is None and tg.variacion_desde_anterior([]) is None


def test_informe_html_valido_y_sin_senales(amb):
    amb["cartera"](_pos("A<b", precio_actual_usd=1, stop_loss=2))
    amb["enviar"](23, 18)
    t = amb["msgs"][0]
    assert "COMPRA" not in t and "SALIR" not in t and "Señales de compra: apagadas" in t
    assert t.count("<b>") == t.count("</b>") and "A&lt;b" in t
    assert not re.search(r"&(?!amp;|lt;|gt;|quot;|#)", t) and len(t) < 4096


def test_senales_y_modo_completo(monkeypatch):
    t = tg.texto_senales({"SP500": {"alpha_pp": -0.2, "ventanas": 2.3, "habilitado": False}})
    assert "S&amp;P 500: apagadas (−0,2 puntos" in t and "Merval: apagadas (sin medición)" in t
    monkeypatch.setenv("DASHBOARD_COMPLETO", "true")
    assert tg.activo() is False
