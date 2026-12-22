"""Saltos de precio (22/12/2026): cambios de escala vs caídas reales."""
import os
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.saltos import es_salto_falso, normalizar_escala


def _df(**cols):
    n = len(next(iter(cols.values())))
    return pd.DataFrame(cols, index=pd.bdate_range("2026-10-20", periods=n), dtype=float)


@pytest.mark.parametrize("r,falso", [
    (-0.55, False), (-0.58, False), (-0.48, False), (0.35, False), (0.99, False),   # mercado
    (-0.90, True), (-0.80, True), (1.18, True), (35.1, True), (float("nan"), False)])
def test_regla(r, falso):
    assert bool(es_salto_falso(r)) is falso


def test_division_exacta_reescala_close_high_low():
    c = _df(A=[100, 102, 10.1, 10.2])
    h, l = c * 1.01, c * 0.99
    c2, h2, l2, ev = normalizar_escala(c, h, l)
    assert c2["A"].tolist() == pytest.approx([10, 10.2, 10.1, 10.2])
    assert (h2["A"] >= c2["A"]).all() and (l2["A"] <= c2["A"]).all()
    assert ev[0]["accion"] == "reescalado"
    assert c["A"].iloc[0] == 100          # no modifica la entrada


def test_salto_sin_proporcion_conocida_descarta_historia():
    # caso RAIZ4 → RAIZ55: 0,30 → 10,83 → 24,4
    c = _df(R=[0.31, 0.30, 10.83, 11.0, 24.4, 21.4], OK=[1, 2, 3, 4, 5, 6])
    c2, _, _, ev = normalizar_escala(c)
    assert c2["R"].isna().tolist() == [True] * 4 + [False] * 2
    assert ev[0]["accion"] == "historia_descartada"


def test_caida_real_no_se_toca():
    c = _df(HAPV3=[8.83, 3.98, 4.18], MGLU3=[12.69, 5.30, 5.75])
    c2, _, _, ev = normalizar_escala(c)
    pd.testing.assert_frame_equal(c2, c)
    assert ev == []


def test_huecos_y_columna_vacia():
    c = _df(A=[100, np.nan, 10, 10.1], V=[np.nan] * 4)
    c2, _, _, ev = normalizar_escala(c)
    assert c2["A"].iloc[0] == pytest.approx(10) and len(ev) == 1


def test_research_y_capa_conservan_caidas_reales():
    from scripts.diagnostico_ic import clean_panel
    from src.capa_cartera import retornos
    c = _df(X=[10, 4.5, 4.6, 4.7])
    adj, R, n_bad = clean_panel(c)
    assert n_bad == 0 and adj["X"].iloc[1] / adj["X"].iloc[0] == pytest.approx(0.45)
    assert retornos(c)["X"].iloc[1] == pytest.approx(-0.55)


def test_efectividad_usa_una_sola_serie(monkeypatch):
    """La ficha guarda 56,2 (otra escala) y el CSV cotiza a 200: el retorno
    tiene que salir del CSV, no de cruzar los dos."""
    import src.opportunities_log as ol
    import src.github_persistence as gp
    idx = pd.bdate_range("2026-06-22", periods=30)
    df = pd.DataFrame({"Boeing": np.linspace(200, 229, 30)}, index=idx)
    monkeypatch.setattr(ol, "_load_log", lambda: {"2026-06-22": [
        {"ticker": "BA", "mercado": "SP500", "signal_v2": "🟢 COMPRA", "precio": 56.2}]})
    monkeypatch.setattr(gp, "save_json", lambda *a, **k: None)
    r = ol.evaluate_opportunities({"sp500": df}, {"BA": "Boeing"})
    assert r["global"]["5d"]["avg_ret_pct"] == pytest.approx(2.5, abs=0.01)
