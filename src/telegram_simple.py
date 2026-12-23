"""
src/telegram_simple.py — Telegram reducido (23/12/2026, go de Bruno)
====================================================================

Mismo criterio que la pestaña Inicio (src/inicio.py): sin señales por acción
ni pronósticos. Reemplaza lo que salía en CADA corrida del pipeline (el
22/12/2026 fueron 8): informe largo, cambios de señal, 11 avisos de "SALIR"
repetidos, kill switch y Excel con fichas.

Ahora hay dos mensajes:
  1. INFORME: una vez por día hábil, en la primera corrida desde las 18 h, o
     cuando se pide con /run.
  2. NOVEDADES: en el resto de las corridas, solo si pasó algo nuevo (una
     posición cruzó su stop u objetivo, un mercado quedó con datos malos, un
     mercado aprobó el examen de señales). Si no hay nada nuevo, silencio.

Las fallas del pipeline se siguen avisando siempre (send_error_notification y
la alerta de monitor.py). DASHBOARD_COMPLETO=true vuelve a los mensajes viejos.
"""

from __future__ import annotations

import html as _h
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
import pytz

from src import inicio as ini

logger = logging.getLogger(__name__)

ESTADO_PATH = "data/telegram_estado.json"
HISTORIA_PATH = "data/portfolio_value_history.json"
HORA_INFORME = 18
DIAS_SIN_REPETIR = 7      # un precio que oscila alrededor del stop avisa una vez

_forzar = False


def forzar_proximo(valor: bool = True) -> None:
    """/run pide el informe completo aunque ya haya salido el del día."""
    global _forzar
    _forzar = valor


def activo() -> bool:
    return not ini.modo_completo()


def _e(x) -> str:
    return _h.escape(str(x), quote=False)


def _ahora() -> datetime:
    return datetime.now(pytz.timezone(os.getenv("TIMEZONE", "America/Argentina/Buenos_Aires")))


def _positivo(v):
    try:
        return float(v) if v is not None and float(v) > 0 else None
    except (TypeError, ValueError):
        return None


# ── cálculos ───────────────────────────────────────────────────────────────
def stops_y_objetivos(posiciones: list) -> tuple[list, list, int]:
    """(abajo del stop, arriba del objetivo, cuántas tienen stop). Precios en
    USD. Un objetivo por debajo del precio de compra no es una ganancia
    (GLOB: objetivo 1,97 con compra a 9,34) y no se informa."""
    abajo, arriba, con_stop = [], [], 0
    for p in posiciones:
        px, st, ob, co = (_positivo(p.get(k)) for k in
                          ("precio_actual_usd", "stop_loss", "target", "precio_compra_usd"))
        if co is None:
            co = _positivo(p.get("precio_compra"))
        if st:
            con_stop += 1
        if px and st and px <= st:
            abajo.append((p["ticker"], px, st))
        if px and ob and px >= ob and (co is None or ob > co):
            arriba.append((p["ticker"], px, ob))
    return abajo, arriba, con_stop


def variacion_desde_anterior(historia: list) -> dict | None:
    """Último valor contra el último de una fecha anterior. None si entre
    medio cambió lo invertido (una compra o venta no es una variación)."""
    h = [x for x in (historia or []) if x.get("date") and x.get("valor_total_usd")]
    if len(h) < 2:
        return None
    ult = h[-1]
    prev = next((x for x in reversed(h[:-1]) if x["date"] < ult["date"]), None)
    if not prev or abs((prev.get("valor_inicial_usd") or 0) - (ult.get("valor_inicial_usd") or 0)) > 0.01:
        return None
    d = ult["valor_total_usd"] - prev["valor_total_usd"]
    return {"desde": prev["date"], "usd": d, "pct": d / prev["valor_total_usd"] * 100}


def situacion(portfolio, price_data, signals, validacion, estados, historia=None, hoy=None) -> dict:
    """Todo lo que usan los dos mensajes, calculado una sola vez."""
    pos = [p for p in ((portfolio or {}).get("positions") or []) if p.get("ticker")]
    df = (price_data or {}).get("sp500")
    idx = (df["INDICE S&P 500"].dropna() if df is not None and "INDICE S&P 500" in getattr(df, "columns", [])
           else pd.Series(dtype=float))
    abajo, arriba, con_stop = stops_y_objetivos(pos)
    datos = ini.estado_datos(price_data, hoy)
    problemas = {f["mercado"]: f["motivo"] for f in datos if not f["ok"]}
    nombres = {k: n for k, _, n, _ in ini.MERCADOS}
    for k, r in ((validacion or {}).get("mercados") or {}).items():
        if (r or {}).get("nivel") == "ERROR" and nombres.get(k) not in problemas:
            err = (r.get("errors") or ["error de validación"])[0]
            problemas[nombres.get(k, k)] = err.split("]")[-1].strip()[:120]
    sectores = {s.get("ticker"): s.get("sector") for s in (signals or [])}
    return {
        "pos": pos, "comp": ini.comparar_con_indice(pos, idx), "datos": datos, "problemas": problemas,
        "limites": [f for f in ini.concentracion(pos, sectores, (portfolio or {}).get("reglas")) if f["pasado"]],
        "abajo": abajo, "arriba": arriba, "con_stop": con_stop, "var": variacion_desde_anterior(historia),
        "habilitados": [n for _, mk, n, _ in ini.MERCADOS if ((estados or {}).get(mk) or {}).get("habilitado")],
    }


# ── textos ─────────────────────────────────────────────────────────────────
def texto_informe(s: dict, cuando: str, link: str) -> str:
    n, pc = ini._n, ini._pct
    out = [f"<b>Inversiones, {_e(cuando)}</b>"]
    val = [p for p in s["pos"] if p.get("valor_inicial_usd") and p.get("valor_actual_usd") is not None]
    if val:
        i0, i1 = sum(p["valor_inicial_usd"] for p in val), sum(p["valor_actual_usd"] for p in val)
        out += ["", "<b>Tu cartera</b>",
                f"Vale USD {n(i1)}, sobre USD {n(i0)} invertidos: <b>{pc((i1 / i0 - 1) * 100)}</b>"]
        if s["var"]:
            v = s["var"]
            out.append(f"Desde el {pd.Timestamp(v['desde']).strftime('%d/%m')}: {pc(v['pct'])} (USD {n(v['usd'])})")
        if s["comp"]:
            c = s["comp"]
            sin = f", sin {_e(', '.join(c['afuera']))}" if c["afuera"] else ""
            out.append(f"Mismas fechas{sin}: vos {pc(c['real_pct'])}, S&amp;P 500 {pc(c['indice_pct'])}")
    out += ["", "<b>Índices</b> (última rueda y 12 meses)"]
    for f in s["datos"]:
        if f.get("nivel") is not None:
            out.append(f"{_e(f['mercado'])}: {pc(f['dia'])} y {pc(f['anio'])}")
    if s["pos"]:
        out += ["", "<b>Límites</b>"]
        if s["limites"]:
            out += [f"{_e(f['nombre'])}: {n(f['peso'], 1)}% (límite {n(f['limite'])}%)" for f in s["limites"]]
        else:
            out.append("Ninguno pasado.")
        if s["abajo"]:
            out.append(f"Debajo del stop cargado: {len(s['abajo'])} de {s['con_stop']} posiciones")
        if s["arriba"]:
            out.append("Llegaron al objetivo: " + _e(", ".join(t for t, _, _ in s["arriba"])))
    out += ["", "<b>Datos</b>"]
    out += ([f"{_e(m)}: {_e(mot)}" for m, mot in s["problemas"].items()]
            or ["Los tres mercados están al día."])
    out += ["", "Señales de compra: " + ("habilitadas en " + _e(", ".join(s["habilitados"]))
                                        if s["habilitados"] else "apagadas") + ".",
            f'<a href="{_h.escape(link)}">Abrir el dashboard</a>']
    return "\n".join(out)


def claves_activas(s: dict) -> dict:
    """Lo que hoy está fuera de lo normal: clave estable → renglón del aviso."""
    n, k = ini._n, {}
    for t, px, st in s["abajo"]:
        k[f"stop:{t}"] = f"<b>{_e(t)}</b> bajó de su stop: USD {n(px, 2)} (stop {n(st, 2)})"
    for t, px, ob in s["arriba"]:
        k[f"objetivo:{t}"] = f"<b>{_e(t)}</b> llegó a su objetivo: USD {n(px, 2)} (objetivo {n(ob, 2)})"
    for m, mot in s["problemas"].items():
        k[f"datos:{m}"] = f"Datos de <b>{_e(m)}</b>: {_e(mot)}"
    for m in s["habilitados"]:
        k[f"examen:{m}"] = f"<b>{_e(m)}</b> aprobó el examen: vuelve a mostrar señales de compra"
    return k


def novedades(claves: dict, vistas: dict | None, hoy: str) -> tuple[list, dict]:
    """(renglones nuevos, vistas actualizadas). `vistas` guarda el último día
    en que cada clave estuvo activa. Sin estado previo no avisa nada: lo ya
    existente figura en el informe."""
    corte = (datetime.strptime(hoy, "%Y-%m-%d") - timedelta(days=DIAS_SIN_REPETIR)).strftime("%Y-%m-%d")
    recientes = {k: d for k, d in (vistas or {}).items() if d >= corte}
    nuevas = [] if vistas is None else [txt for k, txt in claves.items() if k not in recientes]
    return nuevas, {**recientes, **{k: hoy for k in claves}}


def toca_informe(ahora: datetime, ultimo: str | None, forzado: bool) -> bool:
    if forzado:
        return True
    return ahora.weekday() < 5 and ahora.hour >= HORA_INFORME and ultimo != ahora.strftime("%Y-%m-%d")


# ── envío ──────────────────────────────────────────────────────────────────
def enviar(signals, price_data, validacion=None, link: str = "", run_date: str | None = None,
           ahora: datetime | None = None) -> str:
    """Llamado por el pipeline al final de cada corrida. Devuelve "informe",
    "novedades", "nada" o "error"."""
    from src import notifier as nt
    from src.github_persistence import load_json, pull_file, save_json
    global _forzar
    ahora = ahora or _ahora()
    hoy = ahora.strftime("%Y-%m-%d")
    forzado, _forzar = _forzar, False
    try:
        pull_file(ESTADO_PATH)       # sobrevive a los redeploys de Railway
    except Exception as e:
        logger.warning(f"[telegram] no se pudo traer el estado: {e}")
    estado = load_json(ESTADO_PATH, default=None) or {}
    s = situacion(load_json("data/portfolio.json", default={}), price_data, signals, validacion,
                  nt._gate_estados(), load_json(HISTORIA_PATH, default=[]), hoy=hoy)
    nuevas, vistas = novedades(claves_activas(s), estado.get("vistas"), hoy)

    informe = toca_informe(ahora, estado.get("ultimo_informe"), forzado)
    if informe:
        texto = texto_informe(s, run_date or ahora.strftime("%d/%m/%Y %H:%M"), link)
        if nuevas:
            cab, resto = texto.split("\n", 1)
            texto = "\n".join([cab, "", "<b>Novedades</b>", *nuevas]) + "\n" + resto
    elif nuevas:
        texto = "\n".join(["<b>Novedades</b>", *nuevas])
        if link:
            texto += f'\n<a href="{_h.escape(link)}">Abrir el dashboard</a>'
    else:
        texto = ""

    if texto and not nt._send_message(texto):
        logger.error("[telegram] el mensaje NO llegó; se reintenta en la próxima corrida")
        return "error"               # no se guarda el estado: lo nuevo sigue siendo nuevo
    nuevo = {"ultimo_informe": hoy if informe and ahora.hour >= HORA_INFORME else estado.get("ultimo_informe"),
             "vistas": vistas}
    if nuevo != estado:
        save_json(ESTADO_PATH, nuevo, message=f"auto: telegram_estado {hoy}")
    return "informe" if informe else "novedades" if nuevas else "nada"


# ── respuestas de comandos ─────────────────────────────────────────────────
def texto_senales(estados: dict) -> str:
    """/senales: estado del examen, sin listar acciones de mercados cerrados."""
    from src.gate_mercado import MIN_VENTANAS
    out = ["<b>Señales de compra</b>", "Un mercado las muestra solo si le ganan al promedio de sus acciones, "
           f"después de costos, en al menos {ini._n(MIN_VENTANAS)} períodos independientes.", ""]
    for _, mk, nombre, _ in ini.MERCADOS:
        e = (estados or {}).get(mk) or {}
        a = e.get("alpha_pp")
        det = "sin medición" if a is None else (f"{'+' if a > 0 else ''}{ini._n(a, 1)} puntos contra el promedio, "
                                                f"{ini._n(e.get('ventanas') or 0, 1)} períodos")
        out.append(f"{_e(nombre)}: {'habilitadas' if e.get('habilitado') else 'apagadas'} ({det})")
    return "\n".join(out)


AYUDA = (
    "<b>Bot Inversiones Bursátiles</b>\n\n"
    "/run: actualizar ahora y recibir el informe\n"
    "/portfolio: tus posiciones\n"
    "/compra TICKER PRECIO_USD CANTIDAD: registrar una compra\n"
    "/venta TICKER PRECIO_USD CANTIDAD: registrar una venta\n"
    "/senales: estado del examen de señales\n"
    "/status: estado del sistema\n\n"
    "Ejemplo: <code>/compra GGAL.BA 3.25 100</code> (precio en USD por acción)\n\n"
    f"El informe llega una vez por día hábil, después de las {HORA_INFORME}. En el resto del día solo escribo si "
    "hay una novedad o una falla.\n\n"
    "Diagnóstico: /diagnostico_ic, /diagnostico_racha, /cartera_riesgo, /backfill_precios, /backfill_stops, "
    "/fundamentals_fmp, /fundamentals_av, /bootstrap_macro"
)
