"""
src/inicio.py — Pestaña "Inicio" del dashboard reducido (22/12/2026)
====================================================================

Decisión de Bruno (22/12/2026): el dashboard deja de predecir acciones y se
reduce a cuatro cosas: parte indexada, posiciones, límites y calidad de datos.
Motivo: en 10 años de datos ninguna regla de selección probada le ganó a
comprar todo el mercado (claude/analisis_integral_2026-12-22.md).

Acá no hay señales ni pronósticos. Todo es medición de lo que ya pasó.
Lo que muestra dinero de Bruno va entre marcadores CARTERA_PRIVADA: el
dashboard público lo recorta (pipeline 6c).

Las pestañas anteriores (Panorama, mercados, Oportunidades, Conclusiones)
siguen generándose, ocultas. Para volver a verlas: DASHBOARD_COMPLETO=true en
Railway.
"""

from __future__ import annotations

import html as _h
import json
import logging
import os
from datetime import datetime

import pandas as pd

logger = logging.getLogger(__name__)

SP500_10Y = "data/research/sp500_10y.csv"
DOWNLOAD_STATUS = "data/download_status.json"
COSTO_IDA_VUELTA = 0.0121            # Balanz: 0,605% por pata
HORIZONTES = ((21, "1 mes"), (63, "3 meses"), (126, "6 meses"),
              (252, "12 meses"), (504, "24 meses"))
MERCADOS = (("merval", "MERVAL", "Merval", "INDICE MERVAL"),
            ("bovespa", "BOVESPA", "Bovespa", "INDICE BOVESPA"),
            ("sp500", "SP500", "S&P 500", "INDICE S&P 500"))
LIMITES_DEFAULT = {"max_por_accion_pct": 10, "max_por_sector_pct": 30, "max_por_pais_pct": 50}
# La fecha de compra cargada no es la real (16/05/2026 es el día de carga): no
# se puede comparar contra el S&P desde esa fecha.
FECHA_NO_CONFIABLE = ("GLOB",)
TESIS_VIGENCIA_DIAS = 100            # ~un ciclo de balances
ATRASO_MAX_DIAS_HABILES = 2          # tolera un feriado local

INI, FIN = "<!--CARTERA_PRIVADA_INI-->", "<!--CARTERA_PRIVADA_FIN-->"

CSS = """
.ini{max-width:1080px;margin:0 auto;font-size:14px;line-height:1.5;color:#c9cdd6}
.ini h2{font-size:17px;font-weight:600;color:#fff;margin:0 0 4px}
.ini .sub{color:#9aa1ae;font-size:13px;margin-bottom:14px;max-width:760px}
.ini section{padding:22px 0;border-top:1px solid #23252f}
.ini section:first-child{border-top:none;padding-top:4px}
.ini .kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:20px}
.ini .kpi .l{font-size:13px;color:#9aa1ae}
.ini .kpi .v{font-size:26px;font-weight:600;color:#fff;font-variant-numeric:tabular-nums;white-space:nowrap}
.ini .kpi .n{font-size:13px;color:#9aa1ae}
.ini .scroll{overflow-x:auto}
.ini table{width:100%;border-collapse:collapse}
.ini th{font-size:12px;font-weight:500;color:#9aa1ae;text-align:left;padding:6px 12px 6px 0;border-bottom:1px solid #2c2f3a;white-space:nowrap}
.ini td{padding:9px 12px 9px 0;border-bottom:1px solid #1b1d25;vertical-align:middle}
.ini .num{text-align:right;padding-right:26px;font-variant-numeric:tabular-nums;white-space:nowrap}
.ini td b{color:#fff;font-weight:600}
.ini .bar{height:12px;background:#1b1d25;border-radius:0 4px 4px 0;min-width:120px;position:relative}
.ini .bar i{display:block;height:12px;background:#3987e5;border-radius:0 4px 4px 0}
.ini .bar u{position:absolute;top:-3px;bottom:-3px;width:1px;background:#c9cdd6}
.ini .ok{color:#4ade80}.ini .mal{color:#f87171}.ini .ojo{color:#fbbf24}
.ini .tpos td{vertical-align:top}.ini .tpos .mot{min-width:280px;font-size:13px}
.ini .vig{font-size:12px;color:#8b92a0}
.ini .nota{font-size:12.5px;color:#8b92a0;margin-top:10px;max-width:760px}
@media(max-width:700px){.ini .kpis{grid-template-columns:repeat(2,minmax(0,1fr))}.ini .kpi .v{font-size:21px}.ini .bar{min-width:44px}
.ini th{white-space:normal;vertical-align:bottom}.ini th,.ini td,.ini .num{padding-right:10px}
.ini .tpos tr{display:grid;grid-template-columns:1.5fr 1fr 1fr 1.1fr;border-bottom:1px solid #1b1d25;padding:6px 0}
.ini .tpos th,.ini .tpos td{border-bottom:none;padding-top:3px;padding-bottom:3px}
.ini .tpos th:nth-child(n+5),.ini .tpos td:nth-child(5){display:none}
.ini .tpos td:nth-child(n+6){grid-column:1/-1}}
"""


# ── formato ────────────────────────────────────────────────────────────────
def _n(v, d=0):
    if v is None or pd.isna(v):
        return "—"
    s = f"{abs(v):,.{d}f}".replace(",", "@").replace(".", ",").replace("@", ".")
    return ("−" if v < 0 and float(f"{v:.{d}f}") != 0 else "") + s


def _pct(v, d=1, signo=True):
    if v is None or pd.isna(v):
        return "—"
    return ("+" if signo and v > 0 else "") + _n(v, d) + "%"


def _clase(v):
    return "" if v is None or pd.isna(v) else ("ok" if v >= 0 else "mal")


def _fecha(ts):
    return pd.Timestamp(ts).strftime("%d/%m/%Y")


# ── cálculos ───────────────────────────────────────────────────────────────
def leer_sp500_10y(path: str = SP500_10Y) -> pd.Series:
    try:
        df = pd.read_csv(path, sep=";", decimal=",", encoding="utf-8-sig", index_col=0)
        df.index = pd.to_datetime(df.index, errors="coerce")
        s = pd.to_numeric(df["INDICE"], errors="coerce")
        return s[s.index.notna()].dropna().sort_index()
    except Exception as e:
        logger.warning(f"[inicio] sin serie de 10 años del S&P 500: {e}")
        return pd.Series(dtype=float)


def tasas_base(serie: pd.Series, costo: float = COSTO_IDA_VUELTA) -> list[dict]:
    """Para cada plazo: en qué proporción de las fechas de compra posibles el
    índice terminó en ganancia después de costos, mediana y peor caso.
    Las ventanas se superponen: es descripción histórica, no probabilidad."""
    out = []
    for h, nombre in HORIZONTES:
        r = (serie.shift(-h) / serie - 1).dropna() - costo
        if len(r) < 252:
            continue
        out.append({"plazo": nombre, "ruedas": h, "gano_pct": float((r > 0).mean() * 100),
                    "mediana_pct": float(r.median() * 100), "peor_pct": float(r.min() * 100)})
    return out


def comparar_con_indice(posiciones: list, indice: pd.Series) -> dict | None:
    """Mismo dinero, mismas fechas, en el índice S&P 500 (sin dividendos ni
    costos). Solo posiciones con fecha confiable y dentro de la serie."""
    if indice is None or len(indice) == 0:
        return None
    ini = act = ref = 0.0
    n, afuera = 0, []
    for p in posiciones:
        v0, v1 = p.get("valor_inicial_usd"), p.get("valor_actual_usd")
        if not v0 or v1 is None:
            continue
        f = pd.to_datetime(p.get("fecha_compra"), errors="coerce")
        if p.get("ticker") in FECHA_NO_CONFIABLE or pd.isna(f) or f < indice.index[0]:
            afuera.append(p.get("ticker"))
            continue
        ini, act, n = ini + v0, act + v1, n + 1
        ref += v0 * float(indice.iloc[-1]) / float(indice.asof(f))
    if n == 0:
        return None
    return {"n": n, "afuera": afuera, "invertido": ini, "real_pct": (act / ini - 1) * 100,
            "indice_pct": (ref / ini - 1) * 100, "indice_usd": ref, "actual": act}


def concentracion(posiciones: list, sectores: dict, reglas: dict | None) -> list[dict]:
    """Peso por acción, sector y mercado contra los límites de portfolio.json."""
    lim = {**LIMITES_DEFAULT, **(reglas or {})}
    val = {p["ticker"]: float(p.get("valor_actual_usd") or 0) for p in posiciones if p.get("ticker")}
    total = sum(val.values())
    if total <= 0:
        return []
    nombre_mk = {"MERVAL": "Argentina (Merval)", "BOVESPA": "Brasil (Bovespa)",
                 "SP500": "CEDEARs y ETFs"}
    grupos = {"Acción": {}, "Sector": {}, "Mercado": {}}
    for p in posiciones:
        t = p.get("ticker")
        if not t:
            continue
        for g, k in (("Acción", t), ("Sector", (sectores.get(t) or "sin sector").capitalize()),
                     ("Mercado", nombre_mk.get(p.get("mercado"), p.get("mercado") or "—"))):
            grupos[g][k] = grupos[g].get(k, 0) + val[t]
    out = []
    for g, clave in (("Mercado", "max_por_pais_pct"), ("Sector", "max_por_sector_pct"),
                     ("Acción", "max_por_accion_pct")):
        for k, v in sorted(grupos[g].items(), key=lambda x: -x[1]):
            w = v / total * 100
            out.append({"tipo": g, "nombre": k, "peso": w, "limite": float(lim[clave]),
                        "pasado": w > float(lim[clave])})
    return out


def estado_datos(price_data: dict, hoy=None) -> list[dict]:
    hoy = pd.Timestamp(hoy or datetime.now()).normalize()
    out = []
    for key, mk, nombre, col in MERCADOS:
        df = (price_data or {}).get(key)
        if df is None or getattr(df, "empty", True):
            out.append({"mercado": nombre, "ok": False, "motivo": "sin datos"})
            continue
        s = df[col].dropna() if col in df.columns else pd.Series(dtype=float)
        ult = pd.Timestamp(df.index[-1]).normalize()
        fila = {"mercado": nombre, "fecha": ult, "nivel": None, "dia": None, "anio": None,
                "series": int(df.iloc[-1].notna().sum()), "series_total": int(df.shape[1])}
        if len(s) >= 2:
            base = s[s.index >= s.index[-1] - pd.DateOffset(months=12)]
            fila.update(nivel=float(s.iloc[-1]), dia=float(s.iloc[-1] / s.iloc[-2] - 1) * 100,
                        anio=float(s.iloc[-1] / base.iloc[0] - 1) * 100)
        atraso = max(0, len(pd.bdate_range(ult, hoy)) - 1)
        if atraso > ATRASO_MAX_DIAS_HABILES:
            fila.update(ok=False, motivo=f"{atraso} días hábiles de atraso")
        elif fila["nivel"] is None or pd.isna(df[col].iloc[-1]):
            fila.update(ok=False, motivo="falta el índice")
        elif fila["series"] < fila["series_total"] * 0.8:
            fila.update(ok=False, motivo="faltan acciones")
        else:
            fila.update(ok=True, motivo="al día")
        out.append(fila)
    return out


# ── secciones ──────────────────────────────────────────────────────────────
def _sec_cartera(posiciones, comp):
    pos = [p for p in posiciones if p.get("valor_inicial_usd") and p.get("valor_actual_usd") is not None]
    if not pos:
        return ""
    ini = sum(p["valor_inicial_usd"] for p in pos)
    act = sum(p["valor_actual_usd"] for p in pos)
    dif = act - ini
    k = lambda l, v, n, c="": (f'<div class="kpi"><div class="l">{l}</div>'
                               f'<div class="v {c}">{v}</div><div class="n">{n}</div></div>')
    out = [INI, '<section><h2>Tu cartera</h2><div class="sub">Posiciones abiertas, en dólares.</div><div class="kpis">',
           k("Invertido", f"USD {_n(ini)}", f"{len(pos)} posiciones"),
           k("Vale hoy", f"USD {_n(act)}", "a precio de mercado"),
           k("Resultado", _pct(dif / ini * 100), f"USD {_n(dif)}", _clase(dif))]
    if comp:
        out.append(k("El S&amp;P 500, mismas fechas", _pct(comp["indice_pct"]),
                     f'contra {_pct(comp["real_pct"])} tuyo', _clase(comp["indice_pct"])))
    out.append("</div>")
    if comp:
        nota = "La comparación usa el índice sin dividendos ni costos y la fecha de compra cargada."
        if comp["afuera"]:
            nota += (" Deja afuera " + _h.escape(", ".join(comp["afuera"]))
                     + ", sin fecha de compra confiable.")
        out.append(f'<div class="nota">{nota}</div>')
    out += ["</section>", FIN]
    return "".join(out)


def _sec_indexada(serie, tasas):
    out = ['<section><h2>Parte indexada: lo que pesa es el plazo</h2>']
    if not tasas:
        return "".join(out) + '<div class="sub">Falta la serie de 10 años del S&amp;P 500 (data/research).</div></section>'
    caida = (serie.iloc[-1] / serie.max() - 1) * 100
    donde = "en su máximo" if caida > -0.5 else f"{_n(abs(caida), 1)}% abajo de su máximo"
    out.append(
        f'<div class="sub">De todas las fechas de compra posibles del S&amp;P 500 entre {serie.index[0].year} y '
        f'{serie.index[-1].year}, cuántas terminaron en ganancia después de costos. Al {_fecha(serie.index[-1])} '
        f'el índice está {donde}.</div>'
        '<div class="scroll"><table><tr><th>Tiempo invertido</th><th style="width:45%">Terminó en ganancia</th>'
        '<th class="num"></th><th class="num">Resultado típico</th><th class="num">Peor caso</th></tr>')
    for t in tasas:
        g = t["gano_pct"]
        out.append(f'<tr><td><b>{t["plazo"]}</b></td><td><div class="bar" title="{_n(g)}% de las veces">'
                   f'<i style="width:{g:.1f}%"></i><u style="left:50%"></u></div></td>'
                   f'<td class="num"><b>{_n(g)}%</b></td><td class="num">{_pct(t["mediana_pct"])}</td>'
                   f'<td class="num">{_pct(t["peor_pct"])}</td></tr>')
    out.append('</table></div><div class="nota">La línea vertical marca el 50%: una moneda al aire. Fueron años '
               'muy buenos para el índice y las ventanas se superponen, así que esto describe lo que pasó, no lo '
               'que va a pasar. No incluye dividendos. El QQQ y las ONs no están medidos.</div></section>')
    return "".join(out)


def _sec_posiciones(posiciones, tesis, hoy=None):
    """Costo, valor y tesis (veredicto cargado a mano en
    data/tesis_posiciones.json). Las que hay que revisar van primero."""
    if not posiciones:
        return ""
    tesis = tesis or {}
    detalle = tesis.get("posiciones") or {}
    rev = pd.to_datetime(tesis.get("revisado"), errors="coerce")
    hoy = pd.Timestamp(hoy or datetime.now())
    sub = ("Mantener: el negocio sigue bien y la caída es de mercado. Revisar: algo del negocio cambió desde "
           "la compra.")
    if not pd.isna(rev):
        vencida = (hoy - rev).days > TESIS_VIGENCIA_DIAS
        sub += f" Última revisión: {_fecha(rev)}" + (' <span class="ojo">(vencida)</span>.' if vencida else ".")
    filas = []
    for p in posiciones:
        t = detalle.get(p["ticker"]) or {}
        v0, v1 = p.get("valor_inicial_usd"), p.get("valor_actual_usd")
        r = v1 / v0 - 1 if v0 and v1 is not None else None
        ver = (t.get("veredicto") or "").lower()
        filas.append(({"revisar": 0, "mantener": 1}.get(ver, 2), r if r is not None else 0, p, t, ver, r))
    filas.sort(key=lambda x: (x[0], x[1]))
    out = [INI, f'<section><h2>Tus posiciones</h2><div class="sub">{sub}</div>'
           '<div class="scroll"><table class="tpos"><tr><th>Posición</th><th class="num">Costo USD</th>'
           '<th class="num">Hoy USD</th><th class="num">Resultado</th><th class="num">Para volver a cero</th>'
           '<th>Tesis</th><th>Por qué y qué vigilar</th></tr>']
    for _, _, p, t, ver, r in filas:
        cero = "—" if r is None or r <= -0.999 else ("en ganancia" if r >= 0 else _pct((1 / (1 + r) - 1) * 100, 0))
        est = {"mantener": '<span class="ok">Mantener</span>', "revisar": '<span class="ojo">Revisar</span>'}.get(
            ver, "Sin revisar")
        mot = _h.escape(t.get("motivo") or "")
        vig = f'<div class="vig">Vigilar: {_h.escape(t["vigilar"])}</div>' if t.get("vigilar") else ""
        out.append(f'<tr><td><b>{_h.escape(p["ticker"])}</b><div class="vig">{_h.escape(p.get("nombre") or "")}</div></td>'
                   f'<td class="num">{_n(p.get("valor_inicial_usd"))}</td><td class="num">{_n(p.get("valor_actual_usd"))}</td>'
                   f'<td class="num {_clase(r)}">{_pct(None if r is None else r * 100)}</td><td class="num">{cero}</td>'
                   f'<td>{est}</td><td class="mot">{mot}{vig}</td></tr>')
    out += ["</table></div></section>", FIN]
    return "".join(out)


def _sec_limites(filas):
    if not filas:
        return ""
    pas = [f for f in filas if f["pasado"]]
    out = [INI, '<section><h2>Límites</h2>']
    if pas:
        out.append(f'<div class="sub">{len(pas)} concentraciones pasan los límites que definiste. No obliga a '
                   'vender: indica dónde una compra nueva suma más riesgo.</div>')
    else:
        out.append('<div class="sub">Ninguna concentración pasa los límites que definiste.</div>')
    ver = pas + [f for t in ("Mercado", "Sector", "Acción")
                 for f in [x for x in filas if x["tipo"] == t and not x["pasado"]][:1]]
    ver.sort(key=lambda f: (("Mercado", "Sector", "Acción").index(f["tipo"]), -f["peso"]))
    out.append('<div class="scroll"><table><tr><th>Tipo</th><th>Concentración</th><th class="num">Peso</th>'
               '<th class="num">Límite</th><th>Estado</th></tr>')
    for f in ver:
        est = '<span class="ojo">Pasado</span>' if f["pasado"] else '<span class="ok">Dentro</span>'
        out.append(f'<tr><td>{f["tipo"]}</td><td><b>{_h.escape(f["nombre"])}</b></td>'
                   f'<td class="num">{_n(f["peso"], 1)}%</td><td class="num">{_n(f["limite"])}%</td><td>{est}</td></tr>')
    out.append('</table></div><div class="nota">Muestra todo lo que pasa el límite y el mayor de cada tipo que '
               'está dentro. Los límites están en "reglas" de data/portfolio.json.</div></section>')
    out.append(FIN)
    return "".join(out)


def _sec_datos(filas, cambios):
    mal = [f for f in filas if not f["ok"]]
    out = ['<section><h2>Mercados y calidad de datos</h2>'
           + (f'<div class="sub ojo">Revisar: {_h.escape("; ".join(f["mercado"] + ", " + f["motivo"] for f in mal))}.</div>'
              if mal else '<div class="sub">Los tres mercados están al día.</div>')
           + '<div class="scroll"><table><tr><th>Índice</th><th class="num">Nivel</th><th class="num">Última rueda</th>'
           '<th class="num">12 meses</th><th>Datos al</th><th>Estado</th></tr>']
    for f in filas:
        est = f'<span class="{"ok" if f["ok"] else "ojo"}">{_h.escape(f["motivo"]).capitalize()}</span>'
        out.append(f'<tr><td><b>{_h.escape(f["mercado"])}</b></td><td class="num">{_n(f.get("nivel"))}</td>'
                   f'<td class="num {_clase(f.get("dia"))}">{_pct(f.get("dia"), 2)}</td>'
                   f'<td class="num {_clase(f.get("anio"))}">{_pct(f.get("anio"))}</td>'
                   f'<td>{_fecha(f["fecha"]) if f.get("fecha") is not None else "—"}</td><td>{est}</td></tr>')
    out.append('</table></div><div class="nota">Cada índice en su moneda.')
    if cambios:
        det = "; ".join(f'{e.get("serie")} ({_fecha(e.get("fecha"))}, '
                        + ("reescalado" if e.get("accion") == "reescalado" else "historia anterior descartada") + ")"
                        for e in cambios)
        out.append(f" Cambios de escala corregidos: {_h.escape(det)}.")
    out.append("</div></section>")
    return "".join(out)


def _sec_examen(estados):
    try:
        from src.gate_mercado import MIN_VENTANAS
    except Exception:
        MIN_VENTANAS = 6.0
    ab = [n for _, mk, n, _ in MERCADOS if (estados.get(mk) or {}).get("habilitado")]
    out = ['<section><h2>Señales de compra: ' + ("habilitadas en " + _h.escape(", ".join(ab)) if ab else "apagadas")
           + '</h2><div class="sub">El modelo se sigue midiendo en segundo plano. Un mercado vuelve a mostrar compras '
           'solo si le ganan a comprar todas sus acciones por igual, después de costos, con significancia estadística '
           f'y en al menos {_n(MIN_VENTANAS)} períodos independientes de un mes.</div>'
           '<div class="scroll"><table><tr><th>Mercado</th><th class="num">Compras contra el promedio</th>'
           '<th class="num">Períodos</th><th>Resultado</th></tr>']
    for _, mk, nombre, _ in MERCADOS:
        e = estados.get(mk) or {}
        a, v = e.get("alpha_pp"), e.get("ventanas") or 0
        if e.get("habilitado"):
            r = '<span class="ok">Aprobó</span>'
        elif a is None:
            r = "Sin medición"
        elif a <= 0:
            r = "No aprueba: no les gana"
        elif v < MIN_VENTANAS:
            r = "No aprueba: faltan períodos"
        else:
            r = "No aprueba: puede ser azar"
        out.append(f'<tr><td><b>{_h.escape(nombre)}</b></td><td class="num {_clase(a)}">'
                   + ("—" if a is None else f'{"+" if a > 0 else ""}{_n(a, 1)} puntos')
                   + f'</td><td class="num">{_n(v, 1)} de {_n(MIN_VENTANAS)}</td><td>{r}</td></tr>')
    out.append('</table></div></section>')
    return "".join(out)


def modo_completo() -> bool:
    return os.environ.get("DASHBOARD_COMPLETO", "false").strip().lower() in ("1", "true", "yes", "si")


def render_inicio(portfolio: dict, price_data: dict, signals: list, estados: dict,
                  tesis: dict | None = None, hoy=None, sp500_path: str = SP500_10Y,
                  status_path: str = DOWNLOAD_STATUS) -> str:
    """HTML de la pestaña Inicio. Cada sección se arma por separado: si una
    falla se omite y se registra, las demás se muestran igual."""
    portfolio = portfolio or {}
    pos = [p for p in (portfolio.get("positions") or []) if p.get("ticker")]
    serie = leer_sp500_10y(sp500_path)
    cambios = []
    try:
        with open(status_path, encoding="utf-8") as f:
            for m in (json.load(f).get("markets") or {}).values():
                cambios += m.get("cambios_escala") or []
    except Exception:
        pass
    sectores = {s.get("ticker"): s.get("sector") for s in (signals or [])}

    def indice_diario():
        df = (price_data or {}).get("sp500")
        if df is not None and "INDICE S&P 500" in getattr(df, "columns", []):
            return df["INDICE S&P 500"].dropna()
        return serie

    partes = []
    for nombre, fn in (
        ("cartera", lambda: _sec_cartera(pos, comparar_con_indice(pos, indice_diario()))),
        ("indexada", lambda: _sec_indexada(serie, tasas_base(serie))),
        ("posiciones", lambda: _sec_posiciones(pos, tesis, hoy)),
        ("limites", lambda: _sec_limites(concentracion(pos, sectores, portfolio.get("reglas")))),
        ("datos", lambda: _sec_datos(estado_datos(price_data, hoy), cambios)),
        ("examen", lambda: _sec_examen(estados or {})),
    ):
        try:
            partes.append(fn())
        except Exception as e:
            logger.warning(f"[inicio] sección {nombre} no disponible: {e}")
    return (f"<style>{CSS}</style><div class=\"ini\">" + "".join(partes)
            + '<div class="nota">Análisis de datos, no asesoramiento financiero.</div></div>')
