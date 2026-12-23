"""
src/pipeline.py — Fase 2 + Fase 0 (Backtesting)
Orquestador del pipeline completo con análisis fundamental y macro real.
NUEVO: Validación de consistencia de datos antes de generar dashboard.
FASE 0: Backtesting automático post-run sobre historial de señales.
"""
 
import logging
import os
import re
import time
import json
from datetime import datetime
import pytz
 
from src.downloader     import download_all, save_csvs, load_ohlc_extra, load_cedear_close_extra, reload_price_csvs_fresh, MERVAL_TICKERS, BOVESPA_TICKERS, SP500_TICKERS
from src.analyzer       import (analyze_market, detect_signal_changes, save_signals, get_index_stats)
from src.macro_loader   import load_xlsx_signals
from src.macro_auto     import fetch_all_macro, get_cached_macro
from src.fundamental    import load_fundamental_scores
from src.data_validator import validar_todos
from src import telegram_simple as _tg
from src.notifier       import (send_daily_report, send_signal_change_alerts,
                                 send_excel, send_error_notification, publish_dashboard,
                                 publish_index_html)
from src.generator      import generate_dashboard, generate_excel
from src.tracker        import update_history, compute_accuracy
from src.backtester     import run_backtest
from src.cross_market   import compute_cross_market_context
from src.exit_model     import enrich_exit_levels
from src.weight_optimizer    import run_weight_optimization, load_optimized_weights, apply_optimized_weights
from src.monitor             import update_health_metrics, check_sla, persist_global_confidence
from src.kill_switch_log     import log_kill_switch_event, evaluate_kill_switch_history
from src.historical_replay    import run_historical_replay
from src.predictor_validation import run_predictor_validation
from src.volatility_regime   import compute_volatility_regime
from src.confidence_score    import enrich_confidence_scores, compute_global_confidence, apply_kill_switch, compute_exposure_factor, apply_exposure_factor
from src.quality_check       import validar_señales, inyectar_semaforo
from src.trailing_stop       import apply_trailing_stops
from src.predictor_health    import compute_predictor_health, apply_health_to_signals
from src.portfolio_optimizer import optimize_portfolio_allocation
 
logger = logging.getLogger(__name__)
 
TIMEZONE     = os.getenv("TIMEZONE", "America/Argentina/Buenos_Aires")
SEND_EXCEL   = os.getenv("SEND_EXCEL", "true").lower() == "true"
ALERT_CHANGE = os.getenv("SEND_ALERT_ON_CHANGE", "true").lower() == "true"
OUTPUT_DIR   = "outputs"
DATA_DIR     = "data"
 
 

class _PredictorOff(Exception):
    """Sentinela: predictor desactivado por ENABLE_PREDICTOR (19/10/2026)."""


def apply_prediction_override(signals: list[dict], predictor_health: dict = None) -> list[dict]:
    """
    Post-proceso: ajusta señales cuando predictor contradice al modelo.
    Principio: el predictor tiene la ultima palabra en timing de entrada.
    Reglas:
      - pred_21d < 0%  + COMPRA* → NEUTRAL  (no entrar si baja proyectada)
      - pred_21d < -5% + COMPRA* → VENTA PARCIAL (proyeccion muy negativa)
      - pred_21d <-10% + cualquier señal → VENTA  (baja fuerte proyectada)
      - ret_anual < -40% + COMPRA* → NEUTRAL  (caida estructural severa)

    Gating por salud del predictor (Prioridad 1, roadmap externo, 25/06/2026):
    esta función estuvo definida pero nunca invocada durante meses — el
    predictor pudo tener edge débil o nulo (ver predictor_validation.py:
    51% directional accuracy real, peor que el baseline histórico simple en
    MAE) sin que esto afectara nada porque la función jamás corría. Ahora
    que se activa, no tiene sentido dejarle el "última palabra" a un
    predictor que el propio sistema marca como DEGRADED (accuracy < 0.45)
    -- en ese caso se omite la Regla 1 (la más agresiva en volumen, dispara
    con solo pred_21d<0) y se deja intacta la Regla 2 (estructural, no
    depende del predictor). Con WARNING (0.45-0.54) la Regla 1 sigue activa
    pero ya viene atenuada indirectamente: apply_health_to_signals() ya bajó
    pred_confidence por el mismo motivo.

    FIX CRÍTICO 07/09/2026 (auditoría real, no teórica -- confirmado que
    Regla 1 y Regla 2 NUNCA dispararon ni una sola vez en 61 días / 4.155
    señales de producción, pese a estar "activa" desde el 25/06/2026):
    is_buy chequeaba únicamente `signal` (V1, calidad del activo). Pero V1 y
    V2 (timing de entrada) pueden -- y suelen -- disagreer: en 61 días,
    V1=COMPRA + pred_21d<0 ocurrió 36 veces (todas en MERVAL, ya exceptuado
    más abajo); V2=COMPRA + pred_21d<0 ocurrió 212 veces en BOVESPA/SP500
    (confirmado en vivo: CSNA3.SA hoy con pred_21d=-21.7% seguía mostrando
    🟢 COMPRA sin ninguna advertencia). portfolio_optimizer.py -- quien
    realmente asigna capital -- chequea `signal_v2 in BUY_SIGNALS or signal
    in BUY_SIGNALS` (OR, no solo V1). is_buy ahora replica ese mismo OR, y
    cuando una regla dispara, degrada AMBOS campos (antes solo tocaba
    `signal` y sincronizaba `signal_v2` de forma condicional e incompleta)
    -- así el dashboard no vuelve a mostrar V1/V2 inconsistentes entre sí
    después de un override, y portfolio_optimizer no puede colarse por el
    campo que quedó sin tocar.

    Gating adicional por mercado (auditoría 26/06/2026, extendida 07/09/2026
    con datos reales de 61 días vía backtester._build_trades, comparando
    EV de señales COMPRA en desacuerdo con el predictor vs. el resto de las
    COMPRA del mismo mercado):
      - MERVAL: predictor con directional accuracy 45,6% (peor que
        monedazo) y correlación -0,111 (26/06/2026). Confirmado de nuevo
        con el backtest de EV (07/09/2026): desacuerdo -7.17% vs resto
        -6.77% -- sin diferencia real (n=121 vs 236), el patrón de MERVAL
        es "todo el mercado rinde mal", no algo específico del desacuerdo.
        Regla 1 omitida.
      - SP500: el desacuerdo predictor-vs-modelo es una señal POSITIVA acá,
        no negativa -- EV +10.69% (n=38, p=0.0002) contra +0.31% (n=56,
        no significativo) del resto de las COMPRA. Aplicar la Regla 1 acá
        suprimiría exactamente las señales que mejor rinden. Regla 1
        omitida (nuevo, 07/09/2026).
      - BOVESPA: patrón inverso a SP500 y confirmado por primera vez con
        historia suficiente -- EV -10.52% (n=68, p<0.0001) contra -4.22%
        (n=21, no significativo) del resto. Acá el veto SÍ agrega valor
        real. Regla 1 se deja activa.
    Re-evaluar estos 3 gates cuando predictor_validation.json / el backtest
    tengan un salto material de historia (no antes) -- no re-proponer sin
    evidencia nueva, mismo criterio que el resto del proyecto.
    """
    health_status = (predictor_health or {}).get("health", "UNKNOWN")
    skip_pred_rule = health_status == "DEGRADED"

    overrides = 0
    for s in signals:
        pred_21d   = s.get("pred_21d")
        ret_anual  = s.get("ret_anual", 0) or 0
        signal     = s.get("signal", "")
        signal_v2  = s.get("signal_v2", "")
        mercado    = s.get("mercado", "")
        is_buy     = ("COMPRA" in signal) or ("COMPRA" in signal_v2)

        reasons = []
        nuevo_signal = None

        # Regla 1: prediccion negativa → no comprar
        # (omitida si el predictor está DEGRADED globalmente, o si el
        #  mercado es MERVAL o SP500 -- ver docstring para la evidencia
        #  específica de cada uno)
        skip_pred_rule_this_signal = skip_pred_rule or (mercado in ("MERVAL", "SP500"))
        if pred_21d is not None and is_buy and not skip_pred_rule_this_signal:
            if pred_21d < -10:
                nuevo_signal = "🔴 VENTA"
                reasons.append(f"Pred21d {pred_21d:.1f}% (BAJA FUERTE)")
            elif pred_21d < -5:
                nuevo_signal = "🟠 VENTA PARCIAL"
                reasons.append(f"Pred21d {pred_21d:.1f}% (menor a -5%)")
            elif pred_21d < 0:
                nuevo_signal = "🟡 NEUTRAL/ESPERAR"
                reasons.append(f"Pred21d {pred_21d:.1f}% (negativa)")

        # Regla 2: caida estructural anual severa (no depende del predictor,
        # nunca se omite por mercado/salud)
        if ret_anual < -40 and is_buy:
            nuevo_signal = "🟡 NEUTRAL/ESPERAR"
            reasons.append(f"Ret.anual {ret_anual:.1f}% (menor a -40% estructural)")

        if nuevo_signal is not None:
            # Degradar AMBOS campos -- portfolio_optimizer.py mira signal O
            # signal_v2 (OR), así que dejar uno sin tocar reabre el agujero
            # que causó que esto nunca disparara en producción.
            s["signal"]    = nuevo_signal
            s["signal_v2"] = nuevo_signal
            s["signal_override"] = " | ".join(reasons)
            overrides += 1

    if skip_pred_rule:
        logger.info(
            f"Prediction override: Regla 1 OMITIDA globalmente (predictor_health=DEGRADED) | "
            f"{overrides} señales ajustadas solo por Regla 2 (estructural)"
        )
    else:
        logger.info(f"Prediction override: {overrides} señales ajustadas por predictor/tendencia "
                     f"(predictor_health={health_status}, Regla 1 omitida en MERVAL y SP500)")
    return signals


def _weight_optimizer_esta_stale(opt_path: str = "data/optimized_weights.json", max_age_hours: float = 20) -> bool:
    """
    FIX 24/07/2026 (hallazgo real, no teórico): antes se medía la antigüedad
    con os.path.getmtime() -- la fecha de modificación del archivo EN EL
    DISCO de Railway. El filesystem de Railway es efímero (ver arquitectura
    v4 §3): en cada redeploy se re-sincroniza este archivo desde GitHub, lo
    que le da una fecha local fresca aunque el CONTENIDO tenga días. Con los
    redeploys frecuentes de una sesión de desarrollo activa, la antigüedad
    medida por mtime nunca superaba las 20hs y el optimizer quedó sin correr
    5 días a pesar de haber suficiente historia real para reoptimizar
    (optimized_weights.json decía "generated": 2026-07-19 mientras el mtime
    local decía 2026-07-22 -- 3 días de diferencia, todos los redeploys de
    por medio). Ahora se lee el timestamp real desde adentro del JSON -- ese
    sí sobrevive a los redeploys porque viene del contenido, no del
    filesystem. Si no se puede leer, cae al mtime como antes (mejor una
    señal imperfecta que ninguna).

    Devuelve True si corresponde re-optimizar (archivo viejo o inexistente).
    """
    if not os.path.exists(opt_path):
        return True
    try:
        with open(opt_path) as _owf:
            _generated_str = json.load(_owf).get("generated")
        if not _generated_str:
            return True  # sin timestamp adentro -> tratar como viejo, re-optimizar
        _generated_dt = datetime.fromisoformat(_generated_str)
        _age = (datetime.now() - _generated_dt).total_seconds()
    except Exception as _e_age:
        logger.warning(f"No se pudo leer 'generated' de {opt_path}, usando mtime como fallback: {_e_age}")
        _age = time.time() - os.path.getmtime(opt_path)
    return _age > 3600 * max_age_hours


def run_pipeline():
    tz       = pytz.timezone(TIMEZONE)
    start_ts = time.time()
    run_date = datetime.now(tz).strftime("%d/%m/%Y %H:%M")
    logger.info(f"Pipeline iniciado: {run_date}")
 
    try:
        # 1. DESCARGA
        logger.info("1/8 Descargando datos...")
        data = download_all(data_dir=DATA_DIR)
        save_csvs(data, DATA_DIR)
        merval_df  = data["merval"]
        bovespa_df = data["bovespa"]
        sp500_df   = data["sp500"]

        # Fix 27/07/2026 (roadmap externo P6): High/Low reales, cargados
        # APARTE del dict 'data' de siempre a propósito -- ver docstring de
        # downloader.load_ohlc_extra(). validar_todos()/compute_volatility_regime()/
        # weight_optimizer._build_price_index() más abajo siguen recibiendo
        # exactamente 'data' sin modificar. None por mercado si
        # scripts/download_data.py todavía no generó estos archivos (ej. el
        # workflow .yml no fue actualizado para commitearlos) -- analyze_market
        # cae al proxy close-only de siempre en ese caso, no rompe nada.
        ohlc_extra = load_ohlc_extra(data_dir=DATA_DIR)

        # Fix 10/08/2026 (auditoría externa v20, prioridad #2): precio CEDEAR
        # real (data912.com, vía data/cedear_cierres.csv) para calcular ATR
        # de SP500 sobre la escala/mercado correcto en vez del subyacente
        # NYSE -- ver docstring de load_cedear_close_extra() y el comentario
        # en analyze_market() donde se usa. None si el archivo no existe
        # todavía o está vacío -- analyze_market cae al ATR sobre NYSE de
        # siempre en ese caso, no rompe nada.
        cedear_close_extra = load_cedear_close_extra(data_dir=DATA_DIR)
 
        # 1b. VALIDACIÓN DE DATOS ─────────────────────────────────────────────
        logger.info("1b/8 Validando consistencia de datos...")
 
        def _idx_col(df, keyword):
            cols = [c for c in df.columns if keyword in c]
            return cols[0] if cols else ""
 
        index_cols = {
            "merval":  _idx_col(merval_df,  "MERVAL"),
            "bovespa": _idx_col(bovespa_df, "BOVESPA"),
            "sp500":   _idx_col(sp500_df,   "S&P"),
        }
        n_tickers = {
            "merval":  len(MERVAL_TICKERS),
            "bovespa": len(BOVESPA_TICKERS),
            "sp500":   len(SP500_TICKERS),
        }
        validacion = validar_todos(data, index_cols, n_tickers)
 
        # Log resultado
        nivel = validacion["nivel_global"]
        for key, res in validacion["mercados"].items():
            for msg in res["warnings"]: logger.info(msg)
            for msg in res["errors"]:   logger.error(msg)
 
        if nivel == "ERROR":
            logger.error(f"[VALIDACIÓN] ❌ Errores críticos de datos — pipeline continúa con advertencia")
        elif nivel == "WARNING":
            logger.warning(f"[VALIDACIÓN] ⚠️ Advertencias de datos detectadas")
        else:
            logger.info(f"[VALIDACIÓN] ✅ Todos los controles OK")
 
        # Guardar resultado validación
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(f"{DATA_DIR}/validation_status.json", "w") as f:
            json.dump(validacion, f, ensure_ascii=False, indent=2, default=str)
        # ─────────────────────────────────────────────────────────────────────
 
        # 2. CARGAR MODELO MACRO + FUNDAMENTAL
        logger.info("2/8 Cargando modelo macro y fundamental...")
        # Intentar macro automático primero, fallback a xlsx
        macro_auto = None
        try:
            macro_auto = fetch_all_macro()
            if macro_auto and macro_auto.get("macro_scores"):
                xlsx_signals = load_xlsx_signals(f"{DATA_DIR}/modelo_macro_micro_señales.xlsx")
                xlsx_signals["macro_scores"] = macro_auto["macro_scores"]
                xlsx_signals["macro_confidence"] = macro_auto.get("macro_confidence", {})
                # Complemento nuevo (jul-2026, roadmap externo #5): cobertura real
                # de variables macro por mercado (ej. "9/9"), para poder auditar
                # después señal por señal con cuántos datos se calculó cada score
                # -- sin esto, dos corridas del mismo MODEL_VERSION con distinta
                # cobertura de datos (6/9 vs 9/9, como pasó con ARG este mes)
                # producen señales distintas sin forma de distinguirlas.
                xlsx_signals["variables_obtenidas"] = macro_auto.get("variables_obtenidas", {})
                logger.info(f"Macro AUTO: {macro_auto['macro_scores']}")
            else:
                raise ValueError("Macro auto sin datos")
        except Exception as e:
            logger.warning(f"Macro auto falló ({e}), usando xlsx/fallback")
            xlsx_signals = load_xlsx_signals(f"{DATA_DIR}/modelo_macro_micro_señales.xlsx")
        fund_scores, fund_sector_medians = load_fundamental_scores(f"{DATA_DIR}/ratios_consolidado_quant.csv")
        macro_scores = xlsx_signals.get("macro_scores", {})
        logger.info(f"Macro scores (pre-cross): {macro_scores}")
        logger.info(f"Fundamental scores cargados: {len(fund_scores)} tickers, "
                    f"{len(fund_sector_medians)} medianas de sector (fallback)")

        # Mapeo ticker → col_nombre (usado por exit_model, backtester y cross_market)
        ticker_cols = {}
        ticker_cols.update(MERVAL_TICKERS)
        ticker_cols.update(BOVESPA_TICKERS)
        ticker_cols.update(SP500_TICKERS)

        # ── PESOS OPTIMIZADOS (Fase 2) ────────────────────────────────────────
        # Cargar pesos de la última optimización y aplicarlos al analyzer
        try:
            opt_weights = load_optimized_weights()
            if opt_weights:
                apply_optimized_weights(opt_weights)
                logger.info(f"Pesos optimizados aplicados: {list(opt_weights.keys())}")
            else:
                logger.info("Sin pesos optimizados aún — usando defaults del modelo")
        except Exception as e_ow:
            logger.warning(f"Pesos optimizados no críticos — continuando: {e_ow}")
        # ─────────────────────────────────────────────────────────────────────

        # ── GUARDAR CCL A GITHUB (para que persista entre redeploys) ───────────
        # FIX 28/07/2026 (auditoría externa, ver adendum de sesión): antes este
        # bloque nunca se ejecutaba en la práctica -- macro_auto.py calculaba el
        # CCL desde Ámbito pero lo descartaba, así que data/ccl_cache.json nunca
        # se creaba y el `if os.path.exists(...)` de abajo siempre era False.
        # Con macro_auto._persist_ccl_cache() ya escribiendo el archivo local
        # (ver fetch_argentina_macro), este push ahora sí corre, y se
        # reemplazó la lógica manual de GET-sha/PUT (sin reintentos, sin manejo
        # de 409) por github_persistence.push_file(), que ya tiene ambas cosas
        # y es el mismo mecanismo que usan portfolio.json, signals_history.json,
        # etc. -- una implementación menos de "push a GitHub" para mantener.
        try:
            ccl_cache_path = "data/ccl_cache.json"
            if os.path.exists(ccl_cache_path):
                from src.github_persistence import push_file
                push_file(ccl_cache_path, f"auto: ccl_cache update {datetime.now().strftime('%Y-%m-%d %H:%M')}")
                logger.info("CCL cache pusheado a GitHub")
        except Exception as e_ccl_push:
            logger.debug(f"CCL push no crítico: {e_ccl_push}")
        # ────────────────────────────────────────────────────────────────────────

        # ── CROSS-MARKET (Fase 1) ─────────────────────────────────────────────
        cross_market = {}
        try:
            cross_market = compute_cross_market_context(
                merval_df, bovespa_df, sp500_df, index_cols
            )
            # Aplicar ajuste al macro_score antes de analyze_market
            for mkt, adj in cross_market.get("score_adjustments", {}).items():
                if mkt in macro_scores and abs(adj) > 0.01:
                    old = macro_scores[mkt]
                    macro_scores[mkt] = round(max(0, min(100, old + adj)), 1)
                    logger.info(f"  Macro adj {mkt}: {old} → {macro_scores[mkt]} ({adj:+.2f} cross-market)")
            # Propagar macro_scores ajustados a xlsx_signals
            xlsx_signals["macro_scores"] = macro_scores
            logger.info(f"Cross-market: régimen={cross_market.get('regime')} | {cross_market.get('narrative','')[:80]}")
        except Exception as e_cm:
            logger.warning(f"Cross-market no crítico — continuando: {e_cm}")
        # ─────────────────────────────────────────────────────────────────────

        # ── VOLATILITY REGIME (Fase 5) ────────────────────────────────────────
        vol_regime = {}
        try:
            vol_regime = compute_volatility_regime(
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                index_cols=index_cols,
            )
            logger.info(
                f"Vol regime: {vol_regime.get('global_regime')} "
                f"(factor={vol_regime.get('regime_factor')}) "
                f"vol_score={vol_regime.get('global_vol_score')}"
            )
        except Exception as e_vr:
            logger.warning(f"Vol regime no crítico — continuando: {e_vr}")
        # ─────────────────────────────────────────────────────────────────────

        # 3. ANÁLISIS
        logger.info(f"Predictor ensemble: Random Forest {'ACTIVADO' if os.getenv('ENABLE_RF_PREDICTOR','false').lower()=='true' else 'DESACTIVADO'} (ENABLE_RF_PREDICTOR)")
        logger.info("3/8 Calculando señales...")

        signals_merval  = analyze_market(merval_df,  "MERVAL",  MERVAL_TICKERS,
                                         xlsx_signals=xlsx_signals, fund_scores=fund_scores,
                                         vol_regime=vol_regime, ohlc_extra=ohlc_extra.get("MERVAL"),
                                         fund_sector_medians=fund_sector_medians)
        signals_bovespa = analyze_market(bovespa_df, "BOVESPA", BOVESPA_TICKERS,
                                         xlsx_signals=xlsx_signals, fund_scores=fund_scores,
                                         vol_regime=vol_regime, ohlc_extra=ohlc_extra.get("BOVESPA"),
                                         fund_sector_medians=fund_sector_medians)
        signals_sp500   = analyze_market(sp500_df,   "SP500",   SP500_TICKERS,
                                         xlsx_signals=xlsx_signals, fund_scores=fund_scores,
                                         vol_regime=vol_regime, ohlc_extra=ohlc_extra.get("SP500"),
                                         cedear_close_extra=cedear_close_extra,
                                         fund_sector_medians=fund_sector_medians)
        all_signals = signals_merval + signals_bovespa + signals_sp500
        all_signals.sort(key=lambda x: x["score_final"], reverse=True)

        # ── Audit trail inmutable por señal (roadmap externo "Institucional
        # PRO", jul-2026): market_trends (regime detection por país, jul-2026)
        # se calculaba en cross_market.py pero nunca quedaba grabado en cada
        # señal individual -- solo se usaba de forma agregada. Sin esto, en 6
        # meses no hay forma de responder "¿el modelo funcionaba peor cuando
        # el mercado local estaba en tendencia bajista?" porque el contexto
        # de régimen en el momento de la señal no quedó registrado. Mismo
        # criterio que data_completeness/model_version: se graba en el
        # momento de emisión, no se puede reconstruir después.
        for _s in all_signals:
            _mt = cross_market.get("market_trends", {}).get(_s.get("mercado"), {})
            _s["market_trend"] = _mt.get("trend")
            _s["market_trend_score"] = _mt.get("score")
            _s["cross_market_regime"] = cross_market.get("regime", "NEUTRAL")
            # ── Instrumentación 24/08/2026 (shadow mode cross_market) ────
            # score_adjustments (el que SÍ se aplicó a macro_score arriba) y
            # score_adjustments_shadow_gate_local (el que se aplicaría si el
            # gate por tendencia local estuviera activo, calculado pero NO
            # aplicado) -- sin esto, medir el impacto real del gate antes de
            # activarlo requeriría reconstruirlo desde afuera con supuestos,
            # como pasó en la auditoría del 24/08 que motivó este campo.
            _mkt = _s.get("mercado")
            _s["cross_market_adjustment_applied"] = (
                cross_market.get("score_adjustments", {}).get(_mkt)
            )
            _s["cross_market_adjustment_shadow"] = (
                cross_market.get("score_adjustments_shadow_gate_local", {}).get(_mkt)
            )
            # ── Instrumentación 25/08/2026 (shadow mode, exposición por
            # mercado): multiplicador sugerido 0.20-1.00 según
            # market_trend_score, NO aplicado a Kelly/portfolio_optimizer
            # todavía -- ver compute_market_exposure_shadow() en
            # cross_market.py para la evidencia (paradoja de Simpson en
            # ranking_top_vs_rest global) y por qué no se pudo validar
            # retroactivamente antes de instrumentarlo.
            _s["market_exposure_shadow"] = (
                cross_market.get("market_exposure_shadow", {}).get(_mkt)
            )

        # ── Instrumentación 25/09/2026 (shadow mode, blackout pre-earnings,
        # auditoría con Claude): el alpha negativo de BOVESPA fue casi
        # entero HAPV3 (-33% el 13/08, 5/6 COMPRA en las 2 semanas previas).
        # Graba a cuántas ruedas está el próximo resultado, point-in-time.
        # NO modifica señales ni Kelly -- ver src/earnings_calendar.py.
        # Try/except propio: si Yahoo falla, el pipeline sigue y los campos
        # quedan en None (desconocido), nunca en False.
        # FIX 25/09 (primer run real, 0/84): Yahoo bloquea a Railway -- el
        # fetch lo hace GitHub Actions (scripts/download_data.py); acá solo
        # se trae la versión fresca del repo y se lee. Railway no escribe
        # earnings_calendar.json.
        try:
            from src.earnings_calendar import (
                sync_calendar_from_github, inject_earnings_shadow,
            )
            _ecal = sync_calendar_from_github()
            _ecov = inject_earnings_shadow(all_signals, _ecal)
            logger.info("Shadow(earnings) cobertura: " + " | ".join(
                f"{m} {c['conocido']}/{c['n']} (blackout {c['blackout']})"
                for m, c in sorted(_ecov.items())
            ))
        except Exception as e:
            logger.warning(f"Shadow earnings no disponible: {e}")

        # 4b. PREDICCIONES ENSEMBLE (5d / 10d / 21d)
        # 19/10/2026 (go de Bruno): predictor APAGADO por defecto. Validación
        # 20/09: acierto direccional 51%, correlación −0,016, reliability_weights
        # = 0 en los 4 modelos → devolvía pred_21d = 0 para todos los tickers
        # desde el 25/09, y el test walk-forward de 10 años (diagnostico_ic.py)
        # no encontró capacidad predictiva en factores de precio. Con el
        # predictor apagado, pred_* quedan ausentes (None): confidence_score usa
        # su contribución neutra fija, el override por predictor no aplica y el
        # dashboard oculta los elementos de predicción. Para reactivarlo:
        # ENABLE_PREDICTOR=true en Railway.
        _enable_pred = os.getenv("ENABLE_PREDICTOR", "false").lower() == "true"
        logger.info("4b/8 Generando predicciones ensemble..." if _enable_pred
                    else "4b/8 Predictor desactivado (ENABLE_PREDICTOR=false) — se omite")
        try:
            if not _enable_pred:
                raise _PredictorOff()
            from src.predictor import run_predictions
            # FIX 04/09/2026 (mismo hallazgo que el fix de contexto histórico
            # en predictor.py): "macro_score" acá siempre tomaba
            # macro_scores.get("SP500", ...) -- una acción de MERVAL recibía
            # el macro score de EEUU como fallback, nunca el de Argentina.
            # Se pasa el dict completo (macro_scores_by_market) para que
            # _build_features() pueda elegir el del mercado correcto; se
            # mantiene "macro_score" (SP500) solo por compatibilidad hacia
            # atrás si algo más lo llegara a leer.
            predictor_context = {
                "sp500_trend_score":     cross_market.get("sp500_trend_score", 50),
                "macro_score":           macro_scores.get("SP500", 50),
                "macro_scores_by_market": dict(macro_scores),
                "vol_regime":            vol_regime.get("global_regime", "NORMAL"),
                "cross_market_regime":   cross_market.get("regime", "NEUTRAL"),
            }
            all_signals = run_predictions(
                all_signals,
                {"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                ticker_cols=ticker_cols,
                context=predictor_context,
            )
        except _PredictorOff:
            pass
        except Exception as e:
            logger.warning(f"Predicciones no disponibles: {e}")

        # ── PREDICTOR HEALTH (Fase 6) ─────────────────────────────────────────
        try:
            predictor_health = compute_predictor_health()
            all_signals = apply_health_to_signals(all_signals, predictor_health)
        except Exception as e_ph:
            logger.warning(f"Predictor health no crítico — continuando: {e_ph}")
            predictor_health = {}
        # ─────────────────────────────────────────────────────────────────────

        # ── PREDICTION OVERRIDE (Prioridad 1, roadmap externo, 25/06/2026) ────
        # apply_prediction_override() existía en este archivo desde hacía
        # tiempo (docstring completo, lógica de 4 reglas, hasta un log de
        # resumen) pero NUNCA se llamaba desde ningún lado — confirmado con
        # grep en todo el repo. El tooltip del dashboard (generator.py,
        # columna pred21) afirma "Si negativo + señal COMPRA → override
        # automático degrada la señal" desde siempre; eso era falso hasta
        # esta línea. Se activa AHORA, gateada por predictor_health: si el
        # predictor está DEGRADED, se omite por completo (pred_health_override
        # ya se seteaba en apply_health_to_signals pero nada lo leía — tampoco
        # esto). Corre ANTES del portfolio optimizer a propósito: si una señal
        # se degrada de COMPRA a NEUTRAL acá, el optimizer no debe asignarle
        # capital como si siguiera siendo COMPRA.
        try:
            all_signals = apply_prediction_override(all_signals, predictor_health)
        except Exception as e_apo:
            logger.warning(f"Prediction override no crítico — continuando: {e_apo}")
        # ─────────────────────────────────────────────────────────────────────

        # ── PORTFOLIO OPTIMIZER (Fase 4) ──────────────────────────────────────
        try:
            backtest_results = {}
            if os.path.exists("data/backtest_results.json"):
                import json as _j
                with open("data/backtest_results.json") as _f:
                    backtest_results = _j.load(_f)
            all_signals = optimize_portfolio_allocation(
                all_signals, backtest_results,
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                ticker_cols=ticker_cols,
                regime_factor=vol_regime.get("regime_factor", 1.0),
            )
        except Exception as e_po:
            logger.warning(f"Portfolio optimizer no crítico — continuando: {e_po}")
        # ─────────────────────────────────────────────────────────────────────

        # ── QUALITY CHECK (Nivel 1+2 — validación cruzada + semáforo) ──────────
        # NOTA: este módulo existía en el repo pero nunca se llamaba desde
        # ningún lado (verificado jun/2026) — el campo quality_flag que lee
        # confidence_score.py por señal siempre caía al default 🟢. Se activa
        # acá porque el confidence score GLOBAL (más abajo) depende de tener
        # un quality_resumen real, no del default.
        quality_resumen = {}
        try:
            quality = validar_señales(all_signals)
            all_signals = inyectar_semaforo(all_signals, quality)
            quality_resumen = quality.get("resumen", {})
            logger.info(
                f"Quality check: {quality_resumen.get('nivel_global','?')} "
                f"({quality_resumen.get('criticas',0)} críticas, "
                f"{quality_resumen.get('advertencias',0)} advertencias, "
                f"{quality_resumen.get('ok',0)} OK)"
            )
        except Exception as e_qc:
            logger.warning(f"Quality check no crítico — continuando: {e_qc}")
        # ─────────────────────────────────────────────────────────────────────

        # ── CONFIDENCE SCORE (Fase 5) ────────────────────────────────────────
        try:
            all_signals = enrich_confidence_scores(all_signals, vol_regime)
        except Exception as e_cs:
            logger.warning(f"Confidence score no crítico — continuando: {e_cs}")
        # ─────────────────────────────────────────────────────────────────────

        # ── CONFIDENCE SCORE GLOBAL + KILL SWITCH (mejora 3.1 + 3.5) ──────────
        # Circuit breaker de sistema: si la calidad de datos, la salud del
        # predictor, la confianza macro o la integridad de los CSVs caen lo
        # suficiente (o si quality_check encuentra demasiadas contradicciones
        # críticas), se frena la asignación de capital NUEVO en todas las
        # señales. No toca posiciones ya abiertas.
        global_conf = {}
        sla_status_run = "OK"
        try:
            sla_now = check_sla(send_telegram=False)
            sla_status_run = sla_now.get("status", "OK")
            global_conf = compute_global_confidence(
                n_signals=len(all_signals),
                quality_resumen=quality_resumen,
                predictor_health=predictor_health,
                macro_confidence=(macro_auto.get("macro_confidence", {}) if isinstance(macro_auto, dict) else {}),
                validacion_nivel=nivel,
                sla_status=sla_status_run,
            )
            all_signals = apply_kill_switch(all_signals, global_conf)
            persist_global_confidence(global_conf, send_telegram=not _tg.activo())
            logger.info(
                f"Confidence global: {global_conf['global_score']} ({global_conf['label']}) | "
                f"kill_switch={'ACTIVO 🔴' if global_conf['kill_switch_active'] else 'inactivo'}"
            )
        except Exception as e_gc:
            logger.warning(f"Confidence global / kill switch no crítico — continuando: {e_gc}")
        # ─────────────────────────────────────────────────────────────────────

        # ── HISTORIAL DEL KILL SWITCH (Prioridad 2, roadmap externo) ──────────
        # Bitácora append-only, separada del confidence global de arriba a
        # propósito: system_confidence.json se pisa en cada corrida, esto no.
        # Sin esto no hay manera de calibrar los umbrales (35 / 5 críticas)
        # con datos reales más adelante -- solo con "a ojo".
        try:
            log_kill_switch_event(
                global_conf,
                quality_resumen=quality_resumen,
                validacion_nivel=nivel,
                sla_status=sla_status_run,
                n_signals=len(all_signals),
            )
        except Exception as e_ksl:
            logger.warning(f"Kill switch log no crítico — continuando: {e_ksl}")
        # ─────────────────────────────────────────────────────────────────────

        # ── EXPOSURE TOTAL — ACTIVADO (26/06/2026, a pedido explícito de Bruno) ──
        # Generaliza el escalón binario del kill switch (score<35 -> 0,
        # score>=35 -> full) a una rampa continua 35-70, × regime_factor.
        # Reusa los cortes ya existentes (70/50/35) del label de confidence
        # global -- cero números nuevos sin validar. Ver docstring de
        # compute_exposure_factor()/apply_exposure_factor() en
        # confidence_score.py para la advertencia completa: portfolio
        # optimizer sigue corriendo con pesos V1 100% sintéticos hoy.
        exposure = {}
        try:
            exposure = compute_exposure_factor(global_conf, regime_factor=vol_regime.get("regime_factor", 1.0))
            all_signals = apply_exposure_factor(all_signals, exposure)
            logger.info(
                f"[exposure_total] ACTIVO factor={exposure['exposure_factor']} "
                f"= confidence({exposure['confidence_component']}) × regime({exposure['regime_component']})"
            )
        except Exception as e_exp:
            logger.warning(f"Exposure total no crítico — continuando: {e_exp}")
        # ─────────────────────────────────────────────────────────────────────

        # ── EXIT MODEL (Fase 1) ───────────────────────────────────────────────
        try:
            regime = cross_market.get("regime", "NEUTRAL")
            all_signals = enrich_exit_levels(
                all_signals,
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                ticker_cols=ticker_cols,
                regime=regime,
            )
        except Exception as e_em:
            logger.warning(f"Exit model no crítico — continuando: {e_em}")
        # ─────────────────────────────────────────────────────────────────────

        # 4. ESTADÍSTICAS DE ÍNDICES
        logger.info("4/8 Calculando estadísticas...")
        index_stats = {
            "merval":  get_index_stats(merval_df,  index_cols["merval"]  or ""),
            "bovespa": get_index_stats(bovespa_df, index_cols["bovespa"] or ""),
            "sp500":   get_index_stats(sp500_df,   index_cols["sp500"]   or ""),
        }
 
        empty_markets = [k for k, v in index_stats.items() if not v or v.get("actual", 0) == 0]
        if len(empty_markets) == 3:
            raise RuntimeError(f"index_stats vacío para los 3 mercados {empty_markets}.")
        if empty_markets:
            logger.warning(f"index_stats vacío para: {empty_markets}")
 
        # Agregar info de validación a index_stats para el dashboard
        for key in ["merval", "bovespa", "sp500"]:
            if key in index_stats and index_stats[key]:
                res = validacion["mercados"].get(key, {})
                index_stats[key]["data_nivel"]    = res.get("nivel", "OK")
                index_stats[key]["data_warnings"] = res.get("warnings", [])
                index_stats[key]["data_errors"]   = res.get("errors", [])
                index_stats[key]["ultima_fecha"]  = res.get("ultima_fecha", "—")

        # Agregar contexto cross-market a index_stats (disponible para generator/dashboard)
        if cross_market:
            index_stats["cross_market"] = cross_market
        if predictor_health:
            index_stats["predictor_health"] = predictor_health
 
        # 5. CAMBIOS
        logger.info("5/8 Detectando cambios...")
        changes = detect_signal_changes(all_signals, f"{DATA_DIR}/signals_prev.json")
        save_signals(all_signals, f"{DATA_DIR}/signals_prev.json")
        history = update_history(all_signals)
        compute_accuracy(history)

        # ── BACKTEST (Fase 0) ──────────────────────────────────────────────────
        try:
            # FIX 10/08/2026 (auditoría externa v20, prioridad #1): refresca
            # los CSVs de precio desde GitHub justo antes de correr el
            # backtester, en vez de reusar los cargados en la Fase 1/8 --
            # ver docstring de reload_price_csvs_fresh() para el incidente
            # real que motivó esto (race condition entre este pipeline y
            # download_data.yml de GitHub Actions, corriendo en paralelo sin
            # sincronización). Si el refresh falla por cualquier motivo
            # (sin red, sin GH_TOKEN, CSV vacío), cae a los DataFrames de
            # siempre -- nunca bloquea la corrida por esto.
            _bt_price_data = reload_price_csvs_fresh(data_dir=DATA_DIR)
            if _bt_price_data is None:
                logger.info("Backtester: usando CSVs de la Fase 1/8 (refresh no disponible)")
                _bt_price_data = {"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df}
            else:
                logger.info("Backtester: CSVs refrescados desde GitHub justo antes de correr")

            bt_results = run_backtest(
                price_data=_bt_price_data,
                ticker_cols=ticker_cols,
            )
            from src.model_version import log_model_run
            log_model_run(bt_results)
        except Exception as e_bt:
            logger.warning(f"Backtester no crítico — continuando: {e_bt}")
        # ──────────────────────────────────────────────────────────────────────

        # ── EFECTIVIDAD DE OPORTUNIDADES MOSTRADAS (registro + evaluación) ─────
        try:
            from src.opportunities_log import evaluate_opportunities
            evaluate_opportunities(
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                ticker_cols=ticker_cols,
            )
        except Exception as e_opl:
            logger.warning(f"Evaluación de opportunities_log no crítica — continuando: {e_opl}")
        # ──────────────────────────────────────────────────────────────────────

        # ── HISTORICAL REPLAY (Fase 5) ── alimenta weight optimizer ─────────
        try:
            run_historical_replay(
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                ticker_cols=ticker_cols,
                macro_scores=macro_scores,
                fund_scores=fund_scores,
            )
        except Exception as e_hr:
            logger.warning(f"Historical replay no crítico — continuando: {e_hr}")
        # ─────────────────────────────────────────────────────────────────────

        # ── PREDICTOR VALIDATION (Prioridad 3, roadmap externo) ──────────────
        # 1x/semana (mismo gate por contenido que historical_replay, no por
        # mtime). Corre el predictor real retroactivamente sobre los 12 meses
        # de precios y lo compara contra 3 baselines simples (zero/momentum/
        # promedio histórico) -- NOTA: la semana que le toca correr, esto
        # agrega ~5 minutos a esa corrida puntual del pipeline (ensemble
        # completo × ~67 tickers × ~6-7 snapshots cada uno); el resto de las
        # semanas no hace nada porque el contenido sigue fresco.
        try:
            run_predictor_validation(
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                ticker_cols=ticker_cols,
            )
        except Exception as e_pv:
            logger.warning(f"Predictor validation no crítico — continuando: {e_pv}")
        # ─────────────────────────────────────────────────────────────────────

        # ── VALIDACIÓN RETROACTIVA DEL KILL SWITCH (Prioridad 2, roadmap externo) ─
        # 1x/semana (mismo gate por contenido que predictor_validation, arriba).
        # Mide si los días con kill switch activo estuvieron seguidos de una
        # baja del índice (kill switch "ayudó") vs. los días sin kill switch
        # activo, como baseline de contraste. Mientras haya pocas corridas
        # reales con kill switch activo (hoy: 0 casos válidos, el único caso
        # real fue un falso positivo ya corregido) esto va a devolver muestras
        # chicas a propósito -- es preferible ver "n=0" que inventar una
        # conclusión.
        try:
            evaluate_kill_switch_history(
                price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                index_cols=index_cols,
            )
        except Exception as e_ksv:
            logger.warning(f"Kill switch validation no crítica — continuando: {e_ksv}")
        # ─────────────────────────────────────────────────────────────────────

        # ── WEIGHT OPTIMIZER (Fase 2) ──────────────────────────────────────────
        # Corre solo 1 vez por día (la primera ejecución). Las siguientes usan
        # los pesos guardados en data/optimized_weights.json. Ver docstring de
        # _weight_optimizer_esta_stale() para el fix del 24/07/2026 (bug real
        # de mtime vs filesystem efímero de Railway).
        try:
            _opt_path = "data/optimized_weights.json"
            if _weight_optimizer_esta_stale(_opt_path):
                run_weight_optimization(
                    price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                    ticker_cols=ticker_cols,
                )
        except Exception as e_wo:
            logger.warning(f"Weight optimizer no crítico — continuando: {e_wo}")
        # ──────────────────────────────────────────────────────────────────────

        from src.tracker import check_portfolio_alerts, update_portfolio_usd, log_portfolio_value_history
        portfolio_alerts = check_portfolio_alerts(all_signals)
        # Actualizar precios USD del portfolio con precios vigentes + CCL
        try:
            # Obtener BRL/USD desde macro_auto que ya lo calculó
            _brl_usd = macro_auto.get("detalles", {}).get("BRA", {}).get("brl_usd", {}).get("valor", 0) if isinstance(macro_auto, dict) else 0
            if not _brl_usd or float(_brl_usd) < 3:
                _brl_usd = 0
            logger.info(f"BRL/USD pasado a portfolio: {_brl_usd}")
            update_portfolio_usd(all_signals, brl_usd_ext=float(_brl_usd) if _brl_usd else 0.0)
            logger.info("Portfolio USD actualizado correctamente")
            # Logging diario de valor total (roadmap externo #8): base para
            # un drawdown real del portfolio en el futuro -- ver docstring
            # de log_portfolio_value_history() en tracker.py.
            try:
                log_portfolio_value_history()
            except Exception as e_pvh:
                logger.warning(f"log_portfolio_value_history falló (no crítico): {e_pvh}")

            # Portfolio Risk Engine (roadmap "Institucional PRO", 24/07/2026):
            # correlaciones + VaR paramétrico + exposición por mercado/sector
            # del portfolio actual. VaR paramétrico (no histórico) a
            # propósito -- portfolio_value_history.json recién empieza a
            # acumularse, no alcanza todavía para un VaR histórico confiable.
            # Ver docstring de src/portfolio_risk.py para el detalle completo.
            try:
                from src.portfolio_risk import compute_portfolio_risk
                from src.analyzer import SECTOR_MAP
                from src.github_persistence import load_json as _pr_load, save_json as _pr_save
                with open("data/portfolio.json") as _pf:
                    _portfolio_fresh = json.load(_pf)
                _risk = compute_portfolio_risk(
                    _portfolio_fresh,
                    {"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                    ticker_cols,
                    sector_by_ticker=SECTOR_MAP,
                )
                _risk["generated"] = datetime.now().isoformat()
                _pr_save("data/portfolio_risk.json", _risk, message=f"auto: portfolio_risk {datetime.now().strftime('%Y-%m-%d')}")
                logger.info(
                    f"Portfolio Risk: VaR95%1d={_risk['var_parametrico'].get('var_pct')}% "
                    f"| correlaciones status={_risk['correlaciones'].get('status')}"
                )
            except Exception as e_risk:
                logger.warning(f"Portfolio Risk Engine falló (no crítico): {e_risk}")
        except Exception as e:
            import traceback
            logger.error(f"update_portfolio_usd falló: {e}\n{traceback.format_exc()}")
        # ── TRAILING STOPS (Fase 6) ───────────────────────────────────────────
        try:
            trail_events = apply_trailing_stops(all_signals)
            if trail_events:
                logger.info(f"Trailing stops: {len(trail_events)} posiciones ajustadas")
                # Enviar notificación Telegram si hay ajustes
                for ev in trail_events:
                    try:
                        from src.notifier import send_telegram
                        msg = (
                            f"📈 Trailing Stop — {ev['ticker']}"
                            + chr(10) + f"Nivel: {ev['nivel']} (R={ev['unrealized_R']:.1f}x)"
                            + chr(10) + f"Stop: {ev['stop_anterior']:.4f} → {ev['stop_nuevo']:.4f} USD"
                        )
                        send_telegram(msg)
                    except Exception:
                        pass
        except Exception as e_ts:
            logger.warning(f"Trailing stop no crítico — continuando: {e_ts}")
        # ───────────────────────────────────────────────────────────────────── 
        if portfolio_alerts:
            from src.notifier import send_portfolio_alerts
            criticas = [a for a in portfolio_alerts if a.get("tipo") not in ("📊 P&L",)]
            # 23/12/2026: con Telegram reducido solo se avisa el cruce NUEVO de
            # un stop u objetivo (src/telegram_simple.py), no en cada corrida.
            if criticas and not _tg.activo():
                send_portfolio_alerts(portfolio_alerts)
        # 5z. CAPA DE CARTERA POR RIESGO (camino A, SHADOW, 28/09/2026)
        # 19/10/2026: se movió ANTES del dashboard (antes era 8b) para que el
        # panel ⚖️ de Panorama muestre la corrida actual y no la anterior.
        # Pesos objetivo por mercado ∝ 1/vol 63d en USD, banda ±5 pp, contra la
        # cartera real (solo lectura) + seguimiento vs tercios y 100% S&P.
        # No toca señales, Kelly ni portfolio.json. Aviso a Telegram solo si la
        # cartera sale de banda, como máximo una vez por día.
        try:
            from src.capa_cartera import run_capa_cartera
            capa = run_capa_cartera(push=True)
            if capa.get("avisar_ahora"):
                from src.notifier import _send_message
                _send_message("\n".join(capa.get("telegram_lines", [])))
            logger.info(f"5z Capa de cartera: objetivo={capa.get('pesos_objetivo')} "
                        f"rebalancear={capa.get('rebalancear')}")
        except Exception as e_capa:
            logger.warning(f"Capa de cartera no crítica — continuando: {e_capa}")
 
        # 6. DASHBOARD
        logger.info("6/8 Generando dashboard...")

        # Procedencia de los pesos V1 (Prioridad 1, roadmap externo, 25/06/2026)
        # -- se mueve acá (antes vivía en la sección de Telegram) para que el
        # dashboard también pueda mostrarlo, no solo el mensaje de Telegram.
        try:
            from src.weight_optimizer import weights_provenance
            wp = weights_provenance()
            if wp.get("is_synthetic"):
                logger.warning(
                    f"⚠️ Pesos V1 sintéticos: modo={wp.get('mode')} "
                    f"días_historia={wp.get('days_history')} — "
                    f"mercados 100% replay: "
                    f"{[m for m, v in wp.get('markets', {}).items() if v.get('is_synthetic')]}"
                )
        except Exception as e_wp:
            logger.warning(f"weights_provenance no crítico — continuando: {e_wp}")
            wp = {}

        os.makedirs(OUTPUT_DIR, exist_ok=True)
        dashboard_name = datetime.now(tz).strftime("informe_inversiones_%m%Y.html")
        dashboard_path = f"{OUTPUT_DIR}/{dashboard_name}"
        generate_dashboard(
            signals=all_signals,
            index_stats=index_stats,
            output_path=dashboard_path,
            run_date=run_date,
            price_data={"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
            validacion=validacion,
            weights_provenance=wp,
            exposure=exposure,
        )
        logger.info(f"Dashboard generado: {dashboard_path}")

        # 6b. INDEX.HTML + PUBLICAR EN GITHUB PAGES
        index_path = f"{OUTPUT_DIR}/index.html"
        with open(index_path, 'w') as f:
            f.write(f'<!DOCTYPE html><html><head><meta http-equiv="refresh" content="0;url={dashboard_name}"></head><body></body></html>')
        logger.info(f"index.html generado -> {dashboard_name}")

        logger.info("6b/8 Publicando en GitHub Pages...")
        published = publish_dashboard(dashboard_path, dashboard_name)
        if published:
            publish_index_html(dashboard_name)
            logger.info("Dashboard + index.html publicados en GitHub Pages")
        else:
            logger.warning("No se pudo publicar en GitHub Pages (revisar GH_TOKEN)")

        # 6c. DASHBOARD PUBLICO — identico al privado con portfolio vaciado
        try:
            public_name = dashboard_name.replace(".html", "_publico.html")
            public_path = f"{OUTPUT_DIR}/{public_name}"
            with open(dashboard_path, "r", encoding="utf-8") as pf:
                html_pub = pf.read()
            # Vaciar datos privados del portfolio manteniendo layout
            marker_start = "var PORTFOLIO = {"
            marker_end   = "var PORTFOLIO_ALERTS ="
            if marker_start in html_pub and marker_end in html_pub:
                idx_s = html_pub.index(marker_start)
                idx_e = html_pub.index(marker_end)
                html_pub = html_pub[:idx_s] + "var PORTFOLIO = {};" + "\n" + html_pub[idx_e:]
            # 19/10/2026: el panel ⚖️ de Panorama marca la parte con la cartera
            # real (pesos, desvíos, montos en USD) entre estos comentarios.
            html_pub = re.sub(r"<!--CARTERA_PRIVADA_INI-->.*?<!--CARTERA_PRIVADA_FIN-->",
                              "", html_pub, flags=re.S)
            with open(public_path, "w", encoding="utf-8") as pf:
                f_write = pf.write(html_pub)
            pub_ok = publish_dashboard(public_path, public_name)
            logger.info(f"Dashboard publico publicado: {public_name} ok={pub_ok}")
        except Exception as e_pub:
            logger.warning(f"Error dashboard publico: {e_pub}")

        # 7. EXCEL
        excel_path = None
        if SEND_EXCEL:
            logger.info("7/8 Generando Excel...")
            excel_name = datetime.now(tz).strftime("fichas_inversion_%m%Y.xlsx")
            excel_path = f"{OUTPUT_DIR}/{excel_name}"
            generate_excel(all_signals, index_stats, excel_path)
 
        # 8. TELEGRAM
        logger.info("8/8 Enviando Telegram...")
        if _tg.activo():
            # Telegram reducido (23/12/2026): informe diario + novedades, sin
            # señales por acción. El Excel se sigue generando, no se envía.
            try:
                from src.notifier import DASH_URL
                _r_tg = _tg.enviar(
                    all_signals,
                    {"merval": merval_df, "bovespa": bovespa_df, "sp500": sp500_df},
                    validacion=validacion, link=f"{DASH_URL}/{dashboard_name}", run_date=run_date,
                )
                logger.info(f"Telegram reducido: {_r_tg}")
            except Exception as e_tg:
                logger.error(f"Telegram reducido falló: {e_tg}", exc_info=True)
                send_error_notification(f"No se pudo armar el informe de Telegram: {str(e_tg)[:200]}"
                                        .replace("<", "(").replace(">", ")").replace("&", "y"))
        else:
            if ALERT_CHANGE and changes:
                send_signal_change_alerts(changes)

            send_daily_report(
                all_signals=all_signals,
                index_stats=index_stats,
                dashboard_filename=dashboard_name,
                run_date=run_date,
                validacion=validacion,
                weights_provenance=wp,
                exposure=exposure,
            )
            if SEND_EXCEL and excel_path and os.path.exists(excel_path):
                send_excel(excel_path)

        duration = time.time() - start_ts
        _save_status(run_date=run_date, success=True, duration=duration, tz=tz,
                     validacion_nivel=nivel)
        # ── MONITOR (Fase 3) ──────────────────────────────────────────────
        try:
            update_health_metrics({
                "success":          True,
                "duration_sec":     duration,
                "all_signals":      all_signals,
                "cross_market":     cross_market,
                "validacion_nivel": nivel,
                "run_date":         run_date,
                "global_confidence": global_conf,
                "exposure_shadow":  exposure,
            })
        except Exception as e_mon:
            logger.warning(f"Monitor no crítico — continuando: {e_mon}")
        # ─────────────────────────────────────────────────────────────────
        logger.info(f"Pipeline completado en {duration:.1f}s — Validación: {nivel}")

    except Exception as e:
        duration = time.time() - start_ts
        logger.error(f"Pipeline ERROR: {e}", exc_info=True)
        _save_status(run_date=run_date, success=False, duration=duration, error=str(e), tz=tz)
        try:
            update_health_metrics({
                "success": False, "duration_sec": duration,
                "all_signals": [], "cross_market": {}, "validacion_nivel": "ERROR",
            })
        except Exception:
            pass
        send_error_notification(str(e))
        raise
 
 
def _save_status(run_date, success, duration, tz, error="", validacion_nivel="—"):
    run_time = os.getenv("RUN_TIME_UTC", "20:30")
    status = {
        "last_run":          run_date,
        "success":           success,
        "duration_sec":      round(duration, 1),
        "error":             error,
        "validacion_nivel":  validacion_nivel,
        "next_run":          f"Mañana a las {run_time} UTC",
    }
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(f"{DATA_DIR}/last_run_status.json", "w") as f:
        json.dump(status, f, ensure_ascii=False, indent=2)
 
