"""Pestaña Inicio del dashboard reducido (22/12/2026)."""
import os
import re
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src import inicio as ini


def _pos(t, v0, v1, mk="SP500", f="2026-01-05"):
    return {"ticker": t, "nombre": t, "mercado": mk, "valor_inicial_usd": v0,
            "valor_actual_usd": v1, "fecha_compra": f}


def _precios(hasta="2026-12-22"):
    i = pd.bdate_range(end=hasta, periods=270)
    return {k: pd.DataFrame({col: np.linspace(100, 110, 270), "A": 1.0}, index=i)
            for k, _, _, col in ini.MERCADOS}


@pytest.fixture
def sp10(tmp_path):
    i = pd.bdate_range("2017-01-02", periods=1500)
    p = tmp_path / "sp.csv"
    pd.DataFrame({"INDICE": np.linspace(1000, 3000, 1500)}, index=i).to_csv(
        p, sep=";", decimal=",", encoding="utf-8-sig")
    return str(p)


PF = {"positions": [_pos("TRAN.BA", 1000, 700, "MERVAL"), _pos("GLOB", 327, 83), _pos("KO", 100, 98765)]}


def _render(sp10, **k):
    a = dict(portfolio=PF, price_data=_precios(), signals=[{"ticker": "KO", "sector": "CONSUMO"}], estados={},
             tesis={"revisado": "2026-12-03", "posiciones": {"KO": {"veredicto": "revisar", "motivo": "x <b>"}}},
             hoy="2026-12-22", sp500_path=sp10, status_path="no-existe.json")
    a.update(k)
    return ini.render_inicio(**a)


def test_publico_no_filtra_cartera(sp10):
    h = _render(sp10)
    assert "98.765" in h and "Límites" in h
    pub = re.sub(ini.INI + ".*?" + ini.FIN, "", h, flags=re.S)
    for x in ("98.765", "TRAN.BA", "GLOB", "KO", "Tu cartera", "Tus posiciones", "Límites", ini.FIN):
        assert x not in pub, x
    assert "Parte indexada" in pub and "Señales de compra: apagadas" in pub
    assert pub.count("<section") == pub.count("</section>")


def test_no_hay_senal_ni_pronostico(sp10):
    h = _render(sp10)
    assert "🟢" not in h and "COMPRA" not in h
    assert "x &lt;b&gt;" in h


def test_tasas_base_descuenta_costo():
    plana = pd.Series(100.0, index=pd.bdate_range("2017-01-02", periods=900))
    t = ini.tasas_base(plana)
    assert all(x["gano_pct"] == 0 and x["mediana_pct"] == pytest.approx(-1.21) for x in t)
    assert [x["plazo"] for x in t] == ["1 mes", "3 meses", "6 meses", "12 meses", "24 meses"]


def test_comparacion_mismas_fechas_y_excluye_no_confiable():
    s = pd.Series([100.0, 110.0], index=pd.to_datetime(["2026-01-05", "2026-12-22"]))
    c = ini.comparar_con_indice(PF["positions"][:2], s)
    assert c["n"] == 1 and c["afuera"] == ["GLOB"]
    assert c["indice_pct"] == pytest.approx(10) and c["real_pct"] == pytest.approx(-30)


def test_limites():
    f = ini.concentracion([_pos("A", 1, 60, "MERVAL"), _pos("B", 1, 40)], {"A": "ENERGÍA"}, {"max_por_pais_pct": 55})
    d = {(x["tipo"], x["nombre"]): x for x in f}
    assert d[("Mercado", "Argentina (Merval)")]["pasado"] and not d[("Mercado", "CEDEARs y ETFs")]["pasado"]
    assert ("Sector", "Sin sector") in d
    assert ini.concentracion([], {}, None) == []


def test_datos_atrasados_y_faltantes():
    d = _precios("2026-12-10")
    d["bovespa"] = None
    r = {x["mercado"]: x for x in ini.estado_datos(d, "2026-12-22")}
    assert not r["Merval"]["ok"] and "atraso" in r["Merval"]["motivo"]
    assert r["Bovespa"]["motivo"] == "sin datos"
    assert all(x["ok"] for x in ini.estado_datos(_precios(), "2026-12-23"))


def test_sin_datos_no_rompe():
    h = ini.render_inicio({}, {}, [], {}, sp500_path="nada.csv", status_path="nada.json")
    assert "Falta la serie" in h and "Tu cartera" not in h


def test_examen_exige_seis_periodos(sp10):
    from src.gate_mercado import estado_por_mercado
    def bt(v):
        b = {"n": 60, "ventanas_independientes": v, "ev_neto": 3.0, "ret_ew": 1.0,
             "alpha_ew_neto": {"samples": 60, "avg_ret": 2.0, "p_value": 0.01, "significativo_95": True}}
        return {"benchmark": {"by_market": {"SP500": {"compra": {"racha": b}}}}}
    assert not estado_por_mercado(bt(5.9))["SP500"]["habilitado"]
    ok = estado_por_mercado(bt(6.0))
    assert ok["SP500"]["habilitado"]
    assert "habilitadas en S&amp;P 500" in _render(sp10, estados=ok)


@pytest.mark.parametrize("env,panorama", [("false", False), ("true", True)])
def test_pestanas_segun_modo(tmp_path, monkeypatch, env, panorama):
    from src.generator import generate_dashboard
    import src.opportunities_log as ol
    monkeypatch.setattr(ol, "log_opportunities", lambda *a, **k: None)
    monkeypatch.setenv("DASHBOARD_COMPLETO", env)
    out = tmp_path / "d.html"
    generate_dashboard([], {}, str(out), run_date="22/12/2026", price_data=_precios())
    h = out.read_text(encoding="utf-8")
    assert ("sw('panorama',this)" in h) is panorama
    assert h.count('class="page on"') == 1 and 'id="inicio" class="page on"' in h
    assert ("nth-child(n+9)" in h) is (not panorama)
