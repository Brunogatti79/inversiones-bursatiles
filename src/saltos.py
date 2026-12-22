"""
src/saltos.py — Saltos de precio: cuáles son error y cuáles son mercado
=======================================================================

22/12/2026. Una sola regla para todo el proyecto (antes cada módulo tenía la
suya: 45% en research/capa_cartera, 60% en backtester, nada en la descarga).

Dos problemas reales que la motivaron:
  1. RAIZ4.SA cambió a RAIZ55 el 03/11/2026 y pasó a cotizar por 100 acciones:
     el CSV saltaba de 0,30 a 10,83 y el modelo leía "+4.658% en 12 meses".
     MIRG.BA (división 10:1 del 03/08/2026, sin ajustar en Yahoo) mostraba −94%.
  2. El filtro de ±45% de los scripts de investigación tomaba como error de
     dato caídas verdaderas: HAPV3 −55% y MGLU3 −58% el 26/10/2026, y las del
     Merval del 12/08/2019. Borrarlas hacía ver todo menos riesgoso.

Regla: en UNA rueda, una suba de más de 100% o una baja de más de 75% es
cambio de escala o error; cualquier otra cosa es mercado y NO se toca.
Límite conocido: una división 2:1 o 3:1 que Yahoo no ajuste (−50%, −67%) no se
distingue de una caída real con el precio solo y queda como caída.
"""

from __future__ import annotations

import pandas as pd

SUBA_MAX = 1.00
BAJA_MAX = -0.75
RATIOS = (5, 10, 20, 25, 50, 100, 1000)
TOLERANCIA_RATIO = 0.05


def es_salto_falso(r):
    """Máscara booleana sobre retornos diarios (Series, DataFrame o escalar)."""
    return (r > SUBA_MAX) | (r < BAJA_MAX)


def _ratio_exacto(factor: float):
    """Proporción entera conocida (1:10, 100:1...) más cercana a precio
    nuevo / precio viejo, o None si no se parece a ninguna."""
    for n in RATIOS:
        for f in (float(n), 1.0 / n):
            if abs(factor / f - 1) <= TOLERANCIA_RATIO:
                return f
    return None


def normalizar_escala(close: pd.DataFrame, high: pd.DataFrame | None = None,
                      low: pd.DataFrame | None = None):
    """
    Deja cada serie en una única escala (la de hoy). Para cada salto falso:
      - si es una proporción conocida (división/agrupamiento 1:5, 1:10, ...),
        se reescala la historia anterior;
      - si no, se descarta la historia anterior (queda vacía): es preferible
        tener menos historia que una historia inventada.
    High y Low reciben el mismo tratamiento que Close. No modifica las
    entradas. Devuelve (close, high, low, eventos).
    """
    c = close.astype(float).copy()
    otros = [None if d is None else d.astype(float).copy() for d in (high, low)]
    eventos = []
    for col in c.columns:
        while True:
            s = c[col].dropna()
            s = s[s > 0]
            falsos = s.index[es_salto_falso(s.pct_change(fill_method=None))]
            if len(falsos) == 0:
                break
            d = falsos[-1]
            factor = float(s.loc[d] / s.shift(1).loc[d])
            f = _ratio_exacto(factor)
            for df in [c] + otros:
                if df is None or col not in df.columns:
                    continue
                antes = df.index < d
                df.loc[antes, col] = df.loc[antes, col] * f if f else float("nan")
            eventos.append({"serie": str(col), "fecha": str(pd.Timestamp(d).date()),
                            "factor": round(factor, 4),
                            "accion": "reescalado" if f else "historia_descartada"})
    return c, otros[0], otros[1], eventos
