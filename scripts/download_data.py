"""
scripts/download_data.py
Descarga precios desde Yahoo Finance para GitHub Actions.
Usa descarga individual por ticker con delays para evitar rate limit.
"""
 
import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta
import logging
import json
import os
import sys
import time
import random
import pytz
 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)
 
MERVAL_TICKERS = {
    "GGAL.BA": "Grupo Financiero Galicia",
    "BMA.BA": "Banco Macro",
    "PAMP.BA": "Pampa Energia",
    "TXAR.BA": "Ternium Argentina",
    "ALUA.BA": "Aluar",
    "CRES.BA": "Cresud",
    "SUPV.BA": "Supervielle",
    "CEPU.BA": "Central Puerto",
    "LOMA.BA": "Loma Negra",
    "MIRG.BA": "Mirgor",
    "TECO2.BA": "Telecom Argentina",
    "TGSU2.BA": "Transportadora Gas del Sur",
    "VALO.BA": "Grupo Supervielle (VALO)",
    "COME.BA": "Soc. Comercial del Plata",
    "EDN.BA": "Edenor",
    "HARG.BA": "Holcim Argentina",
    "TRAN.BA": "Transener",
    "MOLI.BA": "Molinos Rio de la Plata",
    "BYMA.BA": "BYMA",
    "IRSA.BA": "IRSA",
    "YPFD.BA": "YPF",
    "BBAR.BA": "BBVA Argentina",
}
MERVAL_INDEX = "^MERV"
 
BOVESPA_TICKERS = {
    "PETR4.SA": "Petrobras PN",
    "VALE3.SA": "Vale",
    "ITUB4.SA": "Itau Unibanco",
    "BBDC4.SA": "Bradesco",
    "ABEV3.SA": "Ambev",
    "WEGE3.SA": "WEG",
    "RENT3.SA": "Localiza",
    "RDOR3.SA": "Rede D Or",
    "BBAS3.SA": "Banco do Brasil",
    "MGLU3.SA": "Magazine Luiza",
    "SUZB3.SA": "Suzano",
    "EQTL3.SA": "Equatorial",
    "RAIZ4.SA": "Raizen",
    "HAPV3.SA": "Hapvida",
    "LREN3.SA": "Lojas Renner",
    "CSNA3.SA": "CSN",
    "CYRE3.SA": "Cyrela",
    "EGIE3.SA": "Engie Brasil",
    "BPAC11.SA": "BTG Pactual",
    "B3SA3.SA":  "B3 - Brasil Bolsa Balcao",
    "EMBR3.SA":  "Embraer",
    "JBSS3.SA":  "JBS",
    "ITSA4.SA":  "Itausa",
    "SANB11.SA": "Santander Brasil",
    "VIVT3.SA":  "Vivo Telefonica Brasil",
}
BOVESPA_INDEX = "^BVSP"
 
SP500_TICKERS = {
    "AAPL": "Apple",
    "MSFT": "Microsoft",
    "NVDA": "NVIDIA",
    "GOOGL": "Alphabet (Google)",
    "META": "Meta Platforms",
    "AMZN": "Amazon",
    "JPM": "JPMorgan Chase",
    "BAC": "Bank of America",
    "GS": "Goldman Sachs",
    "V": "Visa",
    "XOM": "ExxonMobil",
    "CVX": "Chevron",
    "JNJ": "Johnson & Johnson",
    "UNH": "UnitedHealth",
    "LLY": "Eli Lilly",
    "WMT": "Walmart",
    "PG": "Procter & Gamble",
    "KO": "Coca-Cola",
    "MCD": "McDonalds",
    "CAT": "Caterpillar",
    "BA": "Boeing",
    "GE": "GE Aerospace",
    "TSLA": "Tesla",
    "COPX": "Global X Copper Miners ETF",
    "GLOB": "Globant",
    "IBB":  "iShares Biotechnology ETF",
    "MELI": "MercadoLibre",
    "RIO":  "Rio Tinto",
    "PBR":  "Petrobras ADR",
    "QCOM": "Qualcomm",
    "EWZ":  "iShares MSCI Brazil ETF",
    "NFLX": "Netflix",
    "MA":   "Mastercard",
    "AMD":  "Advanced Micro Devices",
    "PLTR": "Palantir",
    "HD":   "Home Depot",
    "CRM":  "Salesforce",
    "BRK-B":"Berkshire Hathaway",
    "ORCL": "Oracle",
}
SP500_INDEX = "^GSPC"

# CEDEARs del portfolio — precios en ARS desde BYMA via Yahoo Finance
CEDEAR_TICKERS = {
    "MELI.BA":  "MercadoLibre",
    "MSFT.BA":  "Microsoft",
    "COPX.BA":  "Global X Copper Miners ETF",
    "IBB.BA":   "iShares Biotechnology ETF",
    "GLOB.BA":  "Globant",
    "PBR.BA":   "Petrobras ADR",
    "QCOM.BA":  "Qualcomm",
    "RIO.BA":   "Rio Tinto",
    "EWZ.BA":   "iShares MSCI Brazil ETF",
    "HAPV3.BA": "Hapvida",
}
 
MIN_ROWS         = 10
MIN_SUCCESS_RATE = 0.5
MIN_COBERTURA_ULTIMA_FILA = 0.5   # FIX 29/09/2026: ver _recortar_filas_incompletas
DELAY_MIN        = 1.5
DELAY_MAX        = 3.5
DATA_DIR         = "data"
 
 
def get_period():
    # FIX 06/08/2026 (auditoría de Bruno: dashboard mostraba datos del
    # 04/08 pese a que download_data.yml corrió 4 veces el 05/08 y comiteó
    # cada vez). Causa raíz: yfinance trata 'end' en Ticker.history() como
    # EXCLUSIVO -- Yahoo devuelve datos estrictamente ANTERIORES a esa
    # fecha, nunca incluyéndola. Con end=hoy (sin +1 día), la corrida final
    # del día (cron 23:00 UTC, pensada para capturar el cierre de HOY una
    # vez cerrados los 3 mercados) pedía end="2026-08-05" y Yahoo respondía
    # con datos hasta 2026-08-04 -- el día entero que esa corrida debía
    # traer quedaba sistemáticamente afuera, sin excepción ni respuesta
    # vacía que lo delatara (por eso "ok": true con last_date desactualizado
    # en download_status.json corrida tras corrida).
    # Fix: correr el límite superior un día hacia adelante para que el
    # límite EXCLUSIVO caiga después del día de la corrida, no en él.
    end   = datetime.now(pytz.UTC) + timedelta(days=1)
    start = end - timedelta(days=401)
    return start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
 
 
def index_display_name(market):
    return {
        "MERVAL":  "INDICE MERVAL",
        "BOVESPA": "INDICE BOVESPA",
        "SP500":   "INDICE S&P 500",
    }.get(market, market)
 
 
def download_single(ticker, start, end, market_name):
    """
    Descarga un ticker individual con retry.

    Fix 27/07/2026 (roadmap externo P6, revisión de otra IA sobre v17):
    yf.Ticker(...).history() YA trae High/Low junto con Close en la misma
    llamada (no hace falta pedirlos aparte, cero requests extra a Yahoo /
    cero riesgo adicional de rate limit) -- el código anterior los descartaba
    sin usarlos. Devuelve las 3 series para que download_market() pueda armar
    3 CSVs (Close/High/Low) en vez de solo uno. Devuelve (None, None, None)
    si falla, para que el caller pueda seguir iterando sin romperse.
    """
    for attempt in range(2):
        try:
            t    = yf.Ticker(ticker)
            hist = t.history(start=start, end=end, auto_adjust=True)
            if not hist.empty and len(hist) >= MIN_ROWS:
                idx = pd.to_datetime(hist.index).tz_localize(None)

                serie = hist["Close"].copy()
                serie.index = idx
                serie.name  = ticker

                serie_high = hist["High"].copy()
                serie_high.index = idx
                serie_high.name  = ticker

                serie_low = hist["Low"].copy()
                serie_low.index = idx
                serie_low.name  = ticker

                return serie, serie_high, serie_low
            if attempt == 0:
                time.sleep(random.uniform(3, 6))
        except Exception as e:
            logger.warning(f"[{market_name}] {ticker} error: {e}")
            if attempt == 0:
                time.sleep(random.uniform(5, 10))
    return None, None, None
 
 
def _recortar_filas_incompletas(df, market_name):
    """
    FIX 29/09/2026 (log de Bruno: "[SP500] Integridad baja: solo 1/40
    tickers"). Yahoo a veces publica la barra diaria del índice (^GSPC) antes
    que la de las acciones: la corrida de 00:50 UTC del 29/09 dejó en
    sp500_cierres.csv una fila 28/09 con solo "INDICE S&P 500" y las 39
    acciones vacías. El pipeline toma la última fila como "hoy" y el
    validador la marca ERROR. Si la última fila tiene menos del
    MIN_COBERTURA_ULTIMA_FILA de las columnas con dato, se descarta (y se
    repite por si hay más de una): el CSV queda en el último día completo, y
    la corrida siguiente vuelve a intentar ese día. Nunca toca filas
    intermedias ni deja el DataFrame vacío.
    """
    if df is None or df.empty:
        return df
    while len(df) > 1:
        cobertura = float(df.iloc[-1].notna().mean())
        if cobertura >= MIN_COBERTURA_ULTIMA_FILA:
            break
        logger.warning(
            f"[{market_name}] Última fila {df.index[-1].date()} incompleta "
            f"({int(df.iloc[-1].notna().sum())}/{df.shape[1]} columnas) — se descarta; "
            f"la próxima corrida la reintenta"
        )
        df = df.iloc[:-1]
    return df


def download_market(tickers, index_ticker, market_name):
    start, end   = get_period()
    all_tickers  = {**tickers, index_ticker: index_display_name(market_name)}
    series_list      = []
    series_high_list = []
    series_low_list  = []
    ok           = 0
    total        = len(all_tickers)

    logger.info(f"[{market_name}] Descargando {total} tickers individualmente...")

    for i, (ticker, name) in enumerate(all_tickers.items()):
        serie, serie_high, serie_low = download_single(ticker, start, end, market_name)
        if serie is not None:
            serie.name = name
            series_list.append(serie)
            serie_high.name = name
            series_high_list.append(serie_high)
            serie_low.name = name
            series_low_list.append(serie_low)
            ok += 1
            logger.info(f"[{market_name}] ✓ {ticker} ({ok}/{total})")
        else:
            logger.warning(f"[{market_name}] ✗ {ticker} sin datos")

        if i < total - 1:
            time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))

    rate = ok / total if total > 0 else 0
    logger.info(f"[{market_name}] Completado: {ok}/{total} ({rate:.0%})")

    if rate < MIN_SUCCESS_RATE or not series_list:
        raise RuntimeError(f"[{market_name}] Tasa de éxito insuficiente: {ok}/{total}")

    df = pd.concat(series_list, axis=1)
    df.index.name = "Fecha"
    df = df.sort_index().dropna(how="all")
    df = _recortar_filas_incompletas(df, market_name)
    logger.info(f"[{market_name}] DataFrame: {len(df)} días, {len(df.columns)} columnas")

    # Fix 27/07/2026 (roadmap externo P6): High/Low reales, mismo índice de
    # fechas que Close. Si por algún motivo alguna lista quedó vacía (no
    # debería pasar -- viene del mismo hist que Close), se devuelve None en
    # vez de un DataFrame vacío, para que el caller lo trate como "no
    # disponible" en vez de un CSV corrupto de 0 columnas.
    df_high = None
    if series_high_list:
        df_high = pd.concat(series_high_list, axis=1)
        df_high.index.name = "Fecha"
        df_high = df_high.sort_index().dropna(how="all")
        df_high = df_high[df_high.index <= df.index[-1]]  # mismo corte que Close

    df_low = None
    if series_low_list:
        df_low = pd.concat(series_low_list, axis=1)
        df_low.index.name = "Fecha"
        df_low = df_low.sort_index().dropna(how="all")
        df_low = df_low[df_low.index <= df.index[-1]]  # mismo corte que Close

    return df, df_high, df_low
 
 
def download_market_no_index(tickers, market_name):
    """Descarga tickers sin índice (CEDEARs)."""
    start, end  = get_period()
    series_list = []
    ok = 0
    total = len(tickers)
    logger.info(f"[{market_name}] Descargando {total} tickers...")
    for i, (ticker, name) in enumerate(tickers.items()):
        serie, _, _ = download_single(ticker, start, end, market_name)
        if serie is not None:
            serie.name = name
            series_list.append(serie)
            ok += 1
            logger.info(f"[{market_name}] ✓ {ticker} ({ok}/{total})")
        else:
            logger.warning(f"[{market_name}] ✗ {ticker} sin datos")
        if i < total - 1:
            time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
    if not series_list:
        raise RuntimeError(f"[{market_name}] Sin datos")
    df = pd.concat(series_list, axis=1)
    df.index.name = "Fecha"
    df = df.sort_index().dropna(how="all")
    df = _recortar_filas_incompletas(df, market_name)
    logger.info(f"[{market_name}] DataFrame: {len(df)} días, {len(df.columns)} columnas")
    return df


def _aplicar_indice_merval(df, df_high, df_low):
    """
    FIX 11/11/2026: el S&P Merval dejó de calcularse el 16/10/2026 (lo
    reemplazó el MSCI Merval desde el 19/10) y Yahoo (^MERV) quedó sin datos:
    la columna "INDICE MERVAL" estaba vacía desde esa fecha. Se toma la
    serie real del índice de Rava (misma serie, verificada contra Yahoo).
    Toda la lógica y las protecciones están en src/indice_merval.py.

    Nunca rompe la descarga: ante cualquier problema la columna queda como
    vino de Yahoo.
    """
    info = {"aplicado": False}
    try:
        _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if _root not in sys.path:
            sys.path.insert(0, _root)
        from src.indice_merval import aplicar_indice_merval
        df, df_high, df_low, info = aplicar_indice_merval(
            df, index_display_name("MERVAL"), df_high, df_low)
    except Exception as e:
        logger.warning(f"[MERVAL] índice desde Rava falló (queda el de Yahoo): {e}")
        info = {"aplicado": False, "motivo": str(e)}
    return df, df_high, df_low, info


def _normalizar_escala(df, df_high=None, df_low=None, market=""):
    """
    22/12/2026: divisiones o cambios de cotización que Yahoo no ajusta (RAIZ4 →
    RAIZ55 por 100 acciones, MIRG 10:1) dejaban un salto en la serie que el
    modelo leía como suba o baja real. Regla y criterio en src/saltos.py.
    Nunca rompe la descarga: ante un error las series quedan como vinieron.
    """
    try:
        _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if _root not in sys.path:
            sys.path.insert(0, _root)
        from src.saltos import normalizar_escala
        n_close, n_high, n_low, eventos = normalizar_escala(df, df_high, df_low)
        for e in eventos:
            logger.warning(f"[{market}] cambio de escala en {e['serie']} el {e['fecha']} "
                           f"(x{e['factor']}): {e['accion']}")
        return n_close, n_high, n_low, eventos
    except Exception as e:
        logger.warning(f"[{market}] normalización de escala falló (series sin tocar): {e}")
        return df, df_high, df_low, []


def _dias_atraso_simple(last_date):
    """
    Versión liviana de la misma idea que data_validator.ultimo_dia_habil()
    (Railway/src/), pero SIN importarla: probado en este mismo entorno
    (06/08/2026) que `from src.data_validator import ...` revienta con
    ModuleNotFoundError al correr `python scripts/download_data.py` desde
    la raíz del repo -- sys.path[0] queda en scripts/, no en la raíz, y
    este script no comparte contexto de ejecución con Railway (que sí lo
    resuelve vía start_server.py). Mejor una versión local, aunque
    duplique un poco de lógica, que un job de GitHub Actions roto por un
    import cruzado sin testear en CI real.

    No conoce feriados (a diferencia de la versión de data_validator.py) --
    es solo una señal informativa en download_status.json para detectar
    rápido si una corrida quedó stale, no el control de calidad autoritativo
    (ese ya corre después, en el pipeline de Railway, con feriados incluidos).
    """
    hoy = datetime.now(pytz.UTC).date()
    d = hoy - timedelta(days=1)
    while d.weekday() >= 5:  # sábado/domingo
        d -= timedelta(days=1)
    return (d - last_date).days


def save_csv(df, market_name, suffix="cierres"):
    os.makedirs(DATA_DIR, exist_ok=True)
    path = f"{DATA_DIR}/{market_name.lower()}_{suffix}.csv"
    df.to_csv(path, sep=";", decimal=",", encoding="utf-8-sig")
    logger.info(f"Guardado: {path}")
    return path
 
 
def main():
    logger.info("=== GitHub Actions: Descarga de datos (ticker individual) ===")
    status = {
        "timestamp_utc": datetime.now(pytz.UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "markets": {},
        "success": False,
    }
    errors = []
 
    for market, tickers, index in [
        ("MERVAL",  MERVAL_TICKERS,  MERVAL_INDEX),
        ("BOVESPA", BOVESPA_TICKERS, BOVESPA_INDEX),
        ("SP500",   SP500_TICKERS,   SP500_INDEX),
        ("CEDEAR",  CEDEAR_TICKERS,  None),
    ]:
        try:
            if index is None:
                # CEDEARs: sin índice separado, sin cambios (pricing real vía
                # data912.com aparte, no necesita High/Low de Yahoo acá)
                df = download_market_no_index(tickers, market)
                df, _, _, _eventos = _normalizar_escala(df, market=market)
                save_csv(df, market)
                _last = df.index[-1].date()
                _atraso = _dias_atraso_simple(_last)
                status["markets"][market] = {
                    "rows":         len(df),
                    "last_date":    str(_last),
                    "dias_atraso":  _atraso,
                    "stale":        _atraso > 0,
                    "ok":           True,
                }
            else:
                df, df_high, df_low = download_market(tickers, index, market)
                _indice_info = None
                if market == "MERVAL":
                    df, df_high, df_low, _indice_info = _aplicar_indice_merval(df, df_high, df_low)
                df, df_high, df_low, _eventos = _normalizar_escala(df, df_high, df_low, market)
                save_csv(df, market)  # merval/bovespa/sp500_cierres.csv — SIN CAMBIOS de formato

                # Fix 27/07/2026 (roadmap externo P6): High/Low reales además
                # del Close de siempre. Archivos NUEVOS y SEPARADOS
                # (merval_high.csv, merval_low.csv, etc.) — el CSV de cierres
                # que ya consumen downloader.py/analyzer.py/data_validator.py/
                # generator.py queda exactamente igual, cero riesgo de romper
                # el parsing "1 columna = 1 ticker" que esos 4 módulos asumen.
                # No son críticos: si por algún motivo faltaran, analyzer.py
                # sigue funcionando con el proxy close-only de siempre.
                if df_high is not None:
                    save_csv(df_high, market, suffix="high")
                if df_low is not None:
                    save_csv(df_low, market, suffix="low")

                _last = df.index[-1].date()
                _atraso = _dias_atraso_simple(_last)
                status["markets"][market] = {
                    "rows":         len(df),
                    "last_date":    str(_last),
                    "dias_atraso":  _atraso,
                    # Fix 06/08/2026 (auditoría de Bruno): antes "ok": true
                    # no distinguía "hay datos nuevos" de "hay datos, pero
                    # son los de hace 2 días" -- ver get_period() más arriba
                    # para la causa raíz real (bug del 'end' exclusivo de
                    # yfinance). Este flag es la señal explícita que faltaba;
                    # no bloquea el commit (todavía es mejor tener datos
                    # atrasados que ninguno), solo lo hace visible sin tener
                    # que bucear en logs.
                    "stale":        _atraso > 0,
                    "ok":           True,
                    "ohlc":         df_high is not None and df_low is not None,
                }
                if _indice_info is not None:
                    # De dónde salió el índice Merval en esta corrida y, si no
                    # se pudo aplicar la fuente real, por qué.
                    status["markets"][market]["indice_merval"] = _indice_info
            if _eventos:
                status["markets"][market]["cambios_escala"] = _eventos
        except Exception as e:
            logger.error(f"[{market}] ERROR: {e}")
            errors.append(str(e))
            status["markets"][market] = {"ok": False, "error": str(e)}

    _stale_markets = [m for m, s in status["markets"].items() if s.get("stale")]
    if _stale_markets:
        logger.warning(f"=== Mercados con datos atrasados esta corrida: {_stale_markets} ===")

    status["success"] = len(errors) == 0
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(f"{DATA_DIR}/download_status.json", "w") as f:
        json.dump(status, f, ensure_ascii=False, indent=2)
 
    if errors:
        logger.warning(f"=== Descarga con errores parciales: {errors} ===")
        # No hacer sys.exit(1) para que el workflow haga commit de lo que se pudo bajar
    else:
        logger.info("=== Descarga completada exitosamente ===")

    _refresh_earnings_calendar()


def _refresh_earnings_calendar():
    """Shadow blackout pre-earnings (25/09/2026). Corre ACÁ (GitHub Actions)
    y no en Railway porque Yahoo bloquea a Railway: el primer intento desde
    el pipeline trajo 0/84 tickers. Refresh semanal (o antes si la cobertura
    del último fue < 50%); push=False porque el commit lo hace el workflow.
    Nunca rompe la descarga de precios."""
    try:
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from src.earnings_calendar import refresh_earnings_calendar, load_calendar
        tickers = set(load_calendar().get("tickers", {}))   # universo que ya vio el pipeline
        for d in (MERVAL_TICKERS, BOVESPA_TICKERS, SP500_TICKERS):
            tickers |= set(d)
        cal = refresh_earnings_calendar(sorted(tickers), push=False)
        logger.info(f"[earnings] calendario: {cal.get('last_refresh_ok')}/"
                    f"{cal.get('last_refresh_total')} con fechas "
                    f"(generated {cal.get('generated')})")
    except Exception as e:
        logger.warning(f"[earnings] refresh falló (no afecta precios): {e}")
 
 
if __name__ == "__main__":
    main()
 
