"""
src/notifier.py
Envía notificaciones a Telegram y publica el dashboard en GitHub Pages.
NUEVO: Bloque de validación de datos en el mensaje diario.
"""
 
import logging
import os
import json
import base64
import html as _html
from datetime import datetime
import pytz
import requests
 
logger = logging.getLogger(__name__)


def _esc(value) -> str:
    """
    Escapa texto de datos (nombres, motivos, mensajes de error) antes de
    insertarlo en un mensaje HTML de Telegram.

    Bug real (25/08/2026): pipeline.py generaba textos como "(<-5%)" para
    signal_override — el '<' suelto rompe TODO el mensaje con
    "can't parse entities", y el fallo queda silenciado (_send_message lo
    atrapa y devuelve False sin tumbar el pipeline). Esto blinda contra
    cualquier futuro campo de texto libre que cuele un '<', '>' o '&' —
    no solo el caso ya corregido en pipeline.py.

    NO usar sobre texto que ya contiene las etiquetas <b>/<code>/<a> que
    querés que Telegram interprete — solo sobre el contenido dinámico que
    va DENTRO de esas etiquetas.
    """
    if value is None:
        return ""
    return _html.escape(str(value), quote=False)
 
BOT_TOKEN  = os.getenv("TELEGRAM_BOT_TOKEN", "")
CHAT_ID    = os.getenv("TELEGRAM_CHAT_ID", "")
DASH_URL   = os.getenv("DASHBOARD_BASE_URL", "https://brunogatti79.github.io/inversiones-bursatiles/outputs")
TIMEZONE   = os.getenv("TIMEZONE", "America/Argentina/Buenos_Aires")
GH_TOKEN   = os.getenv("GH_TOKEN", "")
GH_USER    = os.getenv("GH_USER", "Brunogatti79")
GH_REPO    = os.getenv("GH_REPO", "inversiones-bursatiles")
 
FLAG    = {"MERVAL": "🇦🇷", "BOVESPA": "🇧🇷", "SP500": "🇺🇸"}
MARKETS = ["MERVAL", "BOVESPA", "SP500"]
 
 
def _send_message(text, parse_mode="HTML"):
    if not BOT_TOKEN or not CHAT_ID:
        logger.warning("TELEGRAM_BOT_TOKEN o TELEGRAM_CHAT_ID no configurados.")
        return False
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {"chat_id": CHAT_ID, "text": text, "parse_mode": parse_mode,
               "disable_web_page_preview": False}
    try:
        r = requests.post(url, json=payload, timeout=15)
        r.raise_for_status()
        return True
    except requests.exceptions.HTTPError as e:
        # El motivo REAL del rechazo lo manda Telegram en el body (campo
        # "description"), no en el status code — sin esto solo vemos
        # "400 Bad Request" y no sabemos si fue longitud, entidades HTML
        # mal formadas, chat_id inválido, etc.
        try:
            detail = r.json().get("description", r.text[:300])
        except Exception:
            detail = r.text[:300] if r is not None else str(e)
        logger.error(f"Error enviando mensaje Telegram: {e} | Detalle Telegram: {detail} | len(text)={len(text)}")
        return False
    except Exception as e:
        logger.error(f"Error enviando mensaje Telegram: {e}")
        return False
 
 
def _send_document(file_path, caption=""):
    if not BOT_TOKEN or not CHAT_ID:
        return False
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument"
    try:
        with open(file_path, "rb") as f:
            r = requests.post(url, data={"chat_id": CHAT_ID, "caption": caption},
                              files={"document": f}, timeout=30)
        r.raise_for_status()
        return True
    except Exception as e:
        logger.error(f"Error enviando archivo Telegram: {e}")
        return False
  
def publish_dashboard(local_path, filename):
    if not GH_TOKEN:
        logger.warning("GH_TOKEN no configurado — no se puede publicar dashboard.")
        return False
    try:
        with open(local_path, "r", encoding="utf-8") as f:
            content = f.read()
        content_b64 = base64.b64encode(content.encode("utf-8")).decode("utf-8")
        api_path = f"outputs/{filename}"
        api_url  = f"https://api.github.com/repos/{GH_USER}/{GH_REPO}/contents/{api_path}"
        headers  = {
            "Authorization": f"token {GH_TOKEN}",
            "Accept": "application/vnd.github.v3+json",
        }
        sha = None
        r = requests.get(api_url, headers=headers, timeout=15)
        if r.status_code == 200:
            sha = r.json().get("sha")
        tz  = pytz.timezone(TIMEZONE)
        now = datetime.now(tz).strftime("%d/%m/%Y %H:%M")
        payload = {"message": f"dashboard: actualizacion automatica {now}", "content": content_b64}
        if sha:
            payload["sha"] = sha
        r = requests.put(api_url, headers=headers, json=payload, timeout=30)
        r.raise_for_status()
        logger.info(f"Dashboard publicado en GitHub Pages: {api_path}")
        return True
    except Exception as e:
        logger.error(f"Error publicando dashboard: {e}")
        return False


def publish_index_html(dashboard_filename):
    """Publica index.html que redirige al último dashboard."""
    if not GH_TOKEN:
        return False
    try:
        content = f'<!DOCTYPE html><html><head><meta http-equiv="refresh" content="0;url={dashboard_filename}"></head><body></body></html>'
        content_b64 = base64.b64encode(content.encode("utf-8")).decode("utf-8")
        api_url = f"https://api.github.com/repos/{GH_USER}/{GH_REPO}/contents/outputs/index.html"
        headers = {
            "Authorization": f"token {GH_TOKEN}",
            "Accept": "application/vnd.github.v3+json",
        }
        sha = None
        r = requests.get(api_url, headers=headers, timeout=15)
        if r.status_code == 200:
            sha = r.json().get("sha")
        payload = {"message": "index.html: redirect al ultimo dashboard", "content": content_b64}
        if sha:
            payload["sha"] = sha
        r = requests.put(api_url, headers=headers, json=payload, timeout=30)
        r.raise_for_status()
        logger.info("index.html publicado en GitHub Pages")
        return True
    except Exception as e:
        logger.error(f"Error publicando index.html: {e}")
        return False
     
def _index_line(stats, market):
    flag  = FLAG.get(market, "")
    ret   = stats.get("ret_anual", 0)
    sign  = "+" if ret >= 0 else ""
    vol   = stats.get("volatilidad", 0)
    act   = stats.get("actual", 0)
    label = "S&P 500" if market == "SP500" else market
    return (f"{flag} <b>{label}</b> {act:,.0f}  "
            f"<code>{sign}{ret:.1f}%</code> 12m  |  Vol {vol:.1f}%")
 
 
def _exposure_shadow_section(exposure: dict) -> str:
    """
    Exposure Total (devolución externa, 25/06/2026 — ACTIVADO 25/06/2026
    a pedido explícito de Bruno). Muestra el recorte de capital REAL que
    se aplicó hoy a kelly_f/kelly_half/suggested_pct, no un hipotético.
    Solo se muestra cuando el factor es < 1.0 (a 1.0 no hay nada que
    decir: "se usó el 100% de lo normal" no aporta información).
    """
    if not exposure:
        return ""

    factor = exposure.get("exposure_factor")
    if factor is None or factor >= 1.0:
        return ""

    if exposure.get("kill_switch_active"):
        motivo = "kill switch activo"
    else:
        motivo = (
            f"confianza={exposure.get('confidence_component',0)*100:.0f}% × "
            f"régimen={exposure.get('regime_component',1)*100:.0f}%"
        )

    return (
        f"\n🧮 <b>Exposure Total aplicado</b>\n"
        f"  Kelly y % sugerido de hoy escalados al <code>{factor*100:.0f}%</code> "
        f"de lo normal ({motivo})."
    )


def _synthetic_weights_section(provenance: dict) -> str:
    """
    Prioridad 1 (roadmap externo, 25/06/2026) — "conciencia operativa":
    si los pesos V1 que está usando el modelo HOY vienen 100% de replay
    sintético (historical_replay.py), eso tiene que decirlo el mensaje que
    Bruno lee todos los días, no quedar enterrado en un JSON. El riesgo
    que esto previene: "sé que es sintético... pero igual lo uso como si
    fuera real" porque nada lo recuerda en el momento de leer las señales.
    """
    if not provenance or not provenance.get("available") or not provenance.get("is_synthetic"):
        return ""

    synth_markets = [m for m, v in provenance.get("markets", {}).items() if v.get("is_synthetic")]
    if not synth_markets:
        return ""

    mode = provenance.get("mode", "?")
    days = provenance.get("days_history", "?")
    return (
        f"\n🧪 <b>Pesos V1 100% sintéticos</b> (modo <code>{mode}</code>, {days}d de historia real)\n"
        f"  {', '.join(synth_markets)} — 0 entradas reales, solo historical_replay.\n"
        f"  Los scores de hoy NO están validados contra resultados propios."
    )


def _validacion_section(validacion: dict) -> str:
    """
    Bloque de validación de datos para el mensaje Telegram.
    Muestra nivel global + detalle por mercado.
    """
    if not validacion:
        return ""
 
    nivel = validacion.get("nivel_global", "OK")
    ts    = validacion.get("timestamp", "")
 
    # Icono según nivel
    if nivel == "ERROR":
        icono_global = "🔴"
        titulo = "ALERTA — Datos con problemas"
    elif nivel == "WARNING":
        icono_global = "🟡"
        titulo = "Advertencia de datos"
    else:
        icono_global = "🟢"
        titulo = "Datos OK"
 
    lines = [f"\n{icono_global} <b>{titulo}</b>"]
 
    market_map = {"merval": "MERVAL", "bovespa": "BOVESPA", "sp500": "SP500"}
    for key, market in market_map.items():
        res = validacion.get("mercados", {}).get(key, {})
        if not res:
            continue
        flag         = FLAG.get(market, "")
        nivel_m      = res.get("nivel", "OK")
        ultima_fecha = res.get("ultima_fecha", "—")
        icono_m      = "🟢" if nivel_m == "OK" else "🟡" if nivel_m == "WARNING" else "🔴"
        label        = "S&P 500" if market == "SP500" else market
 
        lines.append(f"  {icono_m} {flag} <b>{label}</b> — último cierre: <code>{ultima_fecha}</code>")
 
        # Mostrar errores críticos
        for err in res.get("errors", []):
            # Extraer solo el mensaje sin el prefijo [MARKET]
            msg = err.split("]")[-1].strip() if "]" in err else err
            lines.append(f"    ⚠️ {_esc(msg[:80])}")
 
    return "\n".join(lines)
 
 
def _radar_section(signals):
    """Top 5 del Radar por score compuesto."""
    def radar_score(s):
        score = min(s.get("score_final", 0) / 100, 1) * 35
        rsi = s.get("rsi", 50)
        if 28 <= rsi <= 45:   score += 20
        elif 45 < rsi <= 55:  score += 12
        elif 55 < rsi <= 65:  score += 6
        rs, rm = s.get("ret_sem", 0), s.get("ret_mes", 0)
        if rs > 0 and rm < 5:          score += 20
        elif rs > 0 and rm < 15:       score += 12
        elif rs > 0:                   score += 6
        if s.get("ma_cross"):          score += 15
        pa, mx = s.get("precio_actual", 0), s.get("max_12m", 0)
        if pa and mx > 0:
            p = (mx - pa) / mx
            if p > 0.35:   score += 10
            elif p > 0.20: score += 7
            elif p > 0.10: score += 4
        return min(round(score), 100)
 
    universe = [s for s in signals if "VENTA" not in s.get("signal", "")]
    ranked   = sorted(universe, key=radar_score, reverse=True)[:5]
 
    lines = ["\n🔭 <b>Radar de Oportunidades</b>"]
    for market in MARKETS:
        market_ranked = [s for s in ranked if s["mercado"] == market]
        if not market_ranked:
            continue
        flag  = FLAG.get(market, "")
        label = "S&P 500" if market == "SP500" else market
        lines.append(f"  {flag} <b>{label}</b>")
        for s in market_ranked:
            sc = radar_score(s)
            lines.append(f"  #{ranked.index(s)+1} <code>{_esc(s.get('ticker','?'))}</code> {_esc(s.get('empresa','?'))[:18]} "
                         f"— Radar {sc} | RSI {s.get('rsi', 50):.0f}")
    return "\n".join(lines)
 
 
def _gate_estados():
    """Estado del gate por mercado (src/gate_mercado.py). Ante cualquier
    error devuelve {} → todos los mercados quedan cerrados (precaución)."""
    try:
        from src.gate_mercado import cargar_backtest, estado_por_mercado
        return estado_por_mercado(cargar_backtest())
    except Exception as e:
        logger.warning(f"Gate por mercado no disponible en Telegram: {e}")
        return {}


def _compras_section(signals, estados=None):
    # 19/10/2026 (go de Bruno): mismo gate por mercado que el dashboard. Si
    # las compras de un mercado no le ganan a su canasta (alpha neto,
    # significativo), Telegram no lista compras de ese mercado.
    estados = _gate_estados() if estados is None else estados
    lines = ["\n✅ <b>Compras</b>"]
    for market in MARKETS:
        flag    = FLAG.get(market, "")
        label   = "S&P 500" if market == "SP500" else market
        compras = [s for s in signals if s["mercado"] == market and "COMPRA" in s.get("signal", "")]
        lines.append(f"  {flag} <b>{label}</b>")
        e = estados.get(market) or {}
        if not e.get("habilitado"):
            a = e.get("alpha_pp")
            lines.append("  🔵 Sin compras confirmadas — "
                         + (f"las compras rinden {a:+.1f} pp vs la canasta" if a is not None
                            else "sin medición contra la canasta"))
            continue
        if compras:
            for s in compras[:4]:
                lines.append(f"  {_esc(s.get('signal',''))} <code>{_esc(s.get('ticker','?'))}</code> {_esc(s.get('empresa','?'))[:18]} "
                             f"— Score {s.get('score_final', 0):.0f} | Sem {s.get('ret_sem', 0):+.1f}%")
        else:
            lines.append("  🟡 Sin señales de compra")
    return "\n".join(lines)
 
 
def _reducciones_section(signals):
    lines = ["\n🔴 <b>Reducciones</b>"]
    for market in MARKETS:
        flag   = FLAG.get(market, "")
        label  = "S&P 500" if market == "SP500" else market
        ventas = [s for s in signals if s["mercado"] == market and "VENTA" in s.get("signal", "")]
        lines.append(f"  {flag} <b>{label}</b>")
        if ventas:
            for s in ventas[:3]:
                lines.append(f"  {_esc(s.get('signal',''))} <code>{_esc(s.get('ticker','?'))}</code> {_esc(s.get('empresa','?'))[:18]}")
        else:
            lines.append("  🟡 Sin señales de reducción")
    return "\n".join(lines)
 
 
def _cartera_section(path="data/capa_cartera.json"):
    """Resumen corto de la capa de cartera por riesgo (src/capa_cartera.py)."""
    try:
        with open(path, encoding="utf-8") as f:
            o = json.load(f)
    except Exception:
        return ""
    obj = o.get("pesos_objetivo") or {}
    if not obj:
        return ""
    real = (o.get("cartera_real") or {}).get("pesos") or {}
    total = (o.get("cartera_real") or {}).get("total_usd") or 0
    parts = []
    for mk in MARKETS:
        r = real.get(mk) if total > 0 else None
        parts.append(f"{FLAG.get(mk, '')} {obj.get(mk, 0):.0%}" + (f" (vos {r:.0%})" if r is not None else ""))
    estado = ("🔁 fuera de banda: ver /cartera_riesgo" if o.get("rebalancear")
              else "✅ dentro de banda" if total > 0 else "")
    return "\n<b>⚖️ Cartera por riesgo</b>\n  " + " · ".join(parts) + (f"\n  {estado}" if estado else "")


def send_daily_report(all_signals, index_stats, dashboard_filename,
                      run_date=None, validacion=None, weights_provenance=None,
                      exposure=None):
    tz       = pytz.timezone(TIMEZONE)
    now      = datetime.now(tz)
    run_date = run_date or now.strftime("%d/%m/%Y %H:%M")
    dash_url = f"{DASH_URL}/{dashboard_filename}"
 
    sep = "─" * 32
 
    header = f"📊 <b>Inversiones Bursátiles — {run_date}</b>\n{sep}\n"
 
    indices_block = "<b>Índices (12 meses)</b>\n"
    for market_key, display in [("merval","MERVAL"),("bovespa","BOVESPA"),("sp500","SP500")]:
        stats = index_stats.get(market_key, {})
        if stats:
            indices_block += _index_line(stats, display) + "\n"
 
    # Bloque de validación — va inmediatamente después de los índices
    validacion_block = _validacion_section(validacion) if validacion else ""

    # Pesos sintéticos — alta visibilidad a propósito, junto a validación
    # (Prioridad 1, roadmap externo, 25/06/2026)
    synthetic_block = _synthetic_weights_section(weights_provenance) if weights_provenance else ""

    # Exposure Total — ACTIVO (25/06/2026): escala kelly_f/kelly_half/
    # suggested_pct de verdad, no es solo informativo.
    exposure_block = _exposure_shadow_section(exposure) if exposure else ""
 
    # 19/10/2026: se saca el Radar del reporte (ordenaba con un ranking que
    # en BOVESPA y S&P ordena al revés) y se suma la capa de cartera por
    # riesgo, que es lo único validado en 10 años.
    senales_block  = _cartera_section()
    senales_block += "\n<b>Señales por acción</b>"
    senales_block += _compras_section(all_signals)
    senales_block += _reducciones_section(all_signals)
 
    # Bloque de overrides por predictor
    overrides = [s for s in all_signals if s.get("signal_override")]
    override_block = ""
    if overrides:
        override_block = f"\n{sep}\n⚡ <b>Ajustados por predictor/tendencia</b>\n"
        for s in sorted(overrides, key=lambda x: x.get("mercado",""))[:10]:
            flag = "🇦🇷" if s.get("mercado")=="MERVAL" else "🇧🇷" if s.get("mercado")=="BOVESPA" else "🇺🇸"
            override_block += f"  {flag} <code>{_esc(s.get('ticker','?'))}</code> {_esc(s.get('signal',''))} — {_esc(s.get('signal_override',''))}\n"

    footer = (
        f"\n{sep}\n"
        f"🔗 <a href='{dash_url}'>Ver dashboard completo</a>\n"
        f"⏱ Próxima actualización: mañana al cierre"
    )

    # Si hace falta recortar por longitud, se descartan bloques ENTEROS de
    # menor prioridad (nunca un fragmento a mitad de un tag HTML — eso
    # rompe el tag y Telegram rechaza el mensaje COMPLETO con
    # "can't parse entities", indistinguible de "no llegó nada"). El
    # footer con el link al dashboard nunca se toca hasta el último caso.
    validacion_b, synthetic_b, override_b = validacion_block, synthetic_block, override_block
    full_msg = (header + indices_block + validacion_b + synthetic_b +
                exposure_block + senales_block + override_b + footer)

    if len(full_msg) > 3900:
        # Se descartan bloques enteros de menor prioridad hasta entrar en
        # el límite. El footer (con el link al dashboard) NUNCA se toca.
        override_b = ""
        full_msg = (header + indices_block + validacion_b + synthetic_b +
                    exposure_block + senales_block + override_b + footer)
    if len(full_msg) > 3900:
        validacion_b = ""
        full_msg = (header + indices_block + validacion_b + synthetic_b +
                    exposure_block + senales_block + override_b + footer)
    if len(full_msg) > 3900:
        synthetic_b = ""
        full_msg = (header + indices_block + validacion_b + synthetic_b +
                    exposure_block + senales_block + override_b + footer)
    if len(full_msg) > 3900:
        # Último recurso: recortar señales pero preservando el footer entero.
        max_body = 3900 - len(footer)
        body = (header + indices_block + validacion_b + synthetic_b +
                exposure_block + senales_block + override_b)
        full_msg = body[:max_body] + "\n…" + footer
        logger.warning("send_daily_report: mensaje recortado por longitud incluso tras dropear bloques opcionales.")

    ok = _send_message(full_msg)
    if not ok:
        logger.error("send_daily_report: _send_message devolvió False — el reporte diario NO llegó a Telegram.")
    return ok
 
 
def send_signal_change_alerts(changes):
    if not changes:
        return True
    estados = _gate_estados()
    lines = ["🚨 <b>Cambios de señal detectados</b>\n"]
    for c in changes:
        flag = FLAG.get(c["mercado"], "")
        nota = ""
        if "COMPRA" in (c.get("new_signal") or "") and not (estados.get(c["mercado"]) or {}).get("habilitado"):
            nota = "  <i>🔵 sin confirmar: las compras de este mercado no le ganan a la canasta</i>"
        lines.append(
            f"{flag} <code>{c['ticker']}</code> <b>{c['empresa'][:22]}</b>\n"
            f"   {c['prev_signal']} → {c['new_signal']}{nota}"
        )
    return _send_message("\n".join(lines))
 
 
def send_excel(file_path, market=""):
    caption = f"📁 Fichas de inversión {market} — {datetime.now().strftime('%d/%m/%Y')}"
    return _send_document(file_path, caption)
 
 
def send_error_notification(error_msg):
    text = f"❌ <b>Error en pipeline Inversiones</b>\n<code>{error_msg[:500]}</code>"
    return _send_message(text)
 
def send_portfolio_alerts(alerts):
    """Envía alertas críticas del portfolio por Telegram."""
    if not alerts:
        return True
    # Filtrar solo alertas críticas (no P&L)
    criticas = [a for a in alerts if a.get("tipo") not in ("📊 P&L", "🟢 HOLD")]
    if not criticas:
        return True
    lines = ["💼 <b>Alertas de Portfolio</b>\n"]
    for a in criticas:
        lines.append(f"<b>{a['tipo']}</b> {a['mensaje']}")
    return _send_message("\n".join(lines))
 
def send_startup_message():
    tz  = pytz.timezone(TIMEZONE)
    now = datetime.now(tz).strftime("%d/%m/%Y %H:%M")
    from src import telegram_simple as tg
    if tg.activo():
        return _send_message(f"<b>Bot activo</b> desde {now}. /help para ver los comandos.")
    text = (
        f"✅ <b>Bot Inversiones Bursátiles activo</b>\n"
        f"Inicio: {now} ({TIMEZONE})\n"
        f"Comandos disponibles:\n"
        f"  /run — Ejecutar análisis ahora\n"
        f"  /status — Ver estado del sistema\n"
        f"  /señales — Ver señales actuales\n"
        f"  /help — Ayuda"
    )
    return _send_message(text)
 
