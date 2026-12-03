"""
tests/test_mis_posiciones.py

Panel "Mis posiciones" (03/12/2026): costo, valor, resultado, cuánto falta
para volver a cero y veredicto de tesis por posición. Debe ser 100% privado
(entre marcadores CARTERA_PRIVADA) y tolerar datos faltantes.
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.generator import _render_mis_posiciones_panel, _cargar_tesis


def _pos(tk, ini, act, **kw):
    d = {"ticker": tk, "nombre": tk, "mercado": "SP500",
         "valor_inicial_usd": ini, "valor_actual_usd": act}
    d.update(kw)
    return d


TESIS = {
    "revisado": "2026-12-03",
    "posiciones": {
        "AAA": {"veredicto": "mantener", "motivo": "negocio ok", "vigilar": "x"},
        "BBB": {"veredicto": "revisar", "motivo": "algo <cambió>"},
    },
}


def test_panel_es_todo_privado():
    html = _render_mis_posiciones_panel({"positions": [_pos("AAA", 100, 80)]}, TESIS, "2026-12-03")
    assert html.startswith("<!--CARTERA_PRIVADA_INI-->")
    assert html.endswith("<!--CARTERA_PRIVADA_FIN-->")
    publico = re.sub(r"<!--CARTERA_PRIVADA_INI-->.*?<!--CARTERA_PRIVADA_FIN-->", "", html, flags=re.S)
    assert publico == ""


def test_para_volver_a_cero():
    # -20% necesita +25% para recuperar
    html = _render_mis_posiciones_panel({"positions": [_pos("AAA", 100, 80)]}, TESIS, "2026-12-03")
    assert "+25%" in html
    assert "-20.0%" in html


def test_en_ganancia_y_sin_revisar():
    html = _render_mis_posiciones_panel({"positions": [_pos("ZZZ", 100, 120)]}, TESIS, "2026-12-03")
    assert "en ganancia" in html
    assert "sin revisar" in html


def test_revisar_primero_y_escapa_html():
    pf = {"positions": [_pos("AAA", 100, 50), _pos("BBB", 100, 95)]}
    html = _render_mis_posiciones_panel(pf, TESIS, "2026-12-03")
    assert html.index(">BBB<") < html.index(">AAA<")
    assert "algo &lt;cambió&gt;" in html
    assert "1</b> mantener" in html and "1</b> revisar" in html


def test_revision_vencida():
    html = _render_mis_posiciones_panel({"positions": [_pos("AAA", 100, 80)]}, TESIS, "2027-06-01")
    assert "vencida" in html
    html2 = _render_mis_posiciones_panel({"positions": [_pos("AAA", 100, 80)]}, TESIS, "03/12/2026 14:05")
    assert "Mis posiciones" in html2  # fecha en otro formato no rompe


def test_datos_faltantes_no_rompen():
    assert "Sin posiciones" in _render_mis_posiciones_panel({}, {}, "")
    html = _render_mis_posiciones_panel({"positions": [_pos("AAA", None, None)]}, None, "")
    assert "AAA" in html


def test_cargar_tesis_archivo_inexistente(tmp_path):
    assert _cargar_tesis(str(tmp_path / "no.json"), pull=False) == {}


def test_archivo_real_de_tesis_es_valido():
    t = _cargar_tesis("data/tesis_posiciones.json", pull=False)
    assert t.get("revisado")
    for tk, v in t["posiciones"].items():
        assert v["veredicto"] in ("mantener", "revisar"), tk
        assert v["motivo"], tk
