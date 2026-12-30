"""FIX 30/12/2026: Bank of America se leía como Boeing cable ("BAC" en BYMA)."""
import pandas as pd
import pytest

from src import downloader
from src.execution import pricing_engine

# Precios reales de data912 del 29/12/2026
LINEAS = [
    {"symbol": "BA", "c": 11700.0}, {"symbol": "BAC", "c": 6.73}, {"symbol": "BAD", "c": 7.07},
    {"symbol": "BA.C", "c": 20490.0}, {"symbol": "BA.CC", "c": 11.88}, {"symbol": "BA.CD", "c": 12.51},
]


@pytest.fixture
def data912(monkeypatch):
    def _set(lineas):
        class R:
            def raise_for_status(self): pass
            def json(self): return lineas
        monkeypatch.setattr("requests.get", lambda *a, **k: R())
    monkeypatch.setattr(pricing_engine, "get_ccl", lambda signals=None: 1735.0)
    monkeypatch.setattr(downloader, "SP500_TICKERS", {"BAC": "Bank of America", "BA": "Boeing"})
    return _set


@pytest.fixture
def csv_viejo(tmp_path, monkeypatch):
    (tmp_path / "data").mkdir()
    path = tmp_path / "data" / "cedear_cierres.csv"
    path.write_text("Fecha;AAPL;BAC;BA\n2026-12-28;18,1;0,003862;7,1\n2026-12-29;18,18;0,003879;7,07\n",
                    encoding="utf-8-sig")
    monkeypatch.setattr(pricing_engine, "CEDEAR_CSV_PATH", str(path))
    monkeypatch.setattr("src.github_persistence.push_file", lambda *a, **k: True)
    return path


def test_bac_usa_ba_cd_y_boeing_no_cambia(data912):
    data912(LINEAS)
    assert pricing_engine.fetch_live_cedear_usd_prices() == {"BAC": 12.51, "BA": 7.07}


def test_sin_linea_mep_usa_pesos_sobre_ccl(data912):
    data912([x for x in LINEAS if x["symbol"] != "BA.CD"])
    assert pricing_engine.fetch_live_cedear_usd_prices()["BAC"] == pytest.approx(20490 / 1735, rel=1e-5)


def test_sin_bank_of_america_no_cae_a_boeing(data912):
    data912([x for x in LINEAS if not x["symbol"].startswith("BA.C")])
    assert "BAC" not in pricing_engine.fetch_live_cedear_usd_prices()


def test_persistir_vacia_lo_erroneo_y_conserva_el_resto(csv_viejo):
    for precio in (12.51, 12.6):  # dos corridas el mismo día
        pricing_engine._persist_cedear_snapshot({"AAPL": 18.2, "BAC": precio, "BA": 7.0})
    df = pd.read_csv(csv_viejo, sep=";", decimal=",", encoding="utf-8-sig")
    assert df["BAC"].isna().tolist() == [True, True, False]
    assert df["BAC"].iloc[-1] == 12.6
    assert df["AAPL"].tolist() == [18.1, 18.18, 18.2]
    assert df["BA"].tolist() == [7.1, 7.07, 7.0]


def test_respaldo_con_data912_caido_no_devuelve_bac_erroneo(csv_viejo, monkeypatch):
    monkeypatch.setattr(pricing_engine, "fetch_live_cedear_usd_prices", lambda: {})
    assert pricing_engine._load_cedear_prices() == {"AAPL": 18.18, "BA": 7.07}


def test_serie_para_atr_descarta_lo_erroneo(csv_viejo):
    df = downloader.load_cedear_close_extra(str(csv_viejo.parent))
    assert df["BAC"].isna().all()
    assert df["BA"].notna().all()
