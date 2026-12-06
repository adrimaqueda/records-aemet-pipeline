"""Control de calidad de las observaciones antes de calcular récords.

AEMET publica de vez en cuando lecturas erróneas: un sensor que se cuelga, un
valor centinela (−50 / 50), un dígito mal tecleado en las series antiguas…
Un solo valor así basta para fijar un récord falso que, además, impide que
cuenten como récords los valores reales que vienen detrás. Este módulo
genera la tabla `obs_descartes` con las lecturas que no entran en el cálculo
de récords (records.py las trata como si faltasen). Las observaciones no se
tocan: el dato original sigue en `observations`.

Se descarta una lectura (tmin o tmax de un día) si cumple alguna regla:

  1. `fisico`: fuera de rango físico (tmax ∉ [−35, 50], tmin ∉ [−40, 40]) o
     con la mínima por encima de la máxima (se descartan las dos).
  2. `aislado`: un pico de un solo día, en el sentido en que podría fijar un
     récord (TMAX hacia arriba, TMIN hacia arriba o hacia abajo), que ninguna
     estación vecina acompaña. Las tres condiciones a la vez:
       - pico: se aparta ≥ QC_PICO_C °C de la media del día anterior y el
         siguiente en la propia estación;
       - vecinos: hay ≥ QC_MIN_VECINOS estaciones a ≤ QC_RADIO_KM km y con
         ≤ QC_DESNIVEL_M m de diferencia de altitud con dato ese día;
       - desacuerdo: su anomalía (frente a la media de la estación en ese mes)
         supera a la de la vecina más extrema en el mismo sentido por
         ≥ QC_VECINOS_BAJADA_C °C (picos hacia abajo) o ≥ QC_VECINOS_SUBIDA_C °C
         (hacia arriba). Basta con que una vecina acompañe el pico para que el
         dato se quede. El umbral de subida es más alto porque hay calor real
         muy local de un solo día (foehn en Liébana o Arán, terral, calima en
         Canarias); un desplome de la mínima así de aislado es casi siempre un
         fallo del sensor.
  3. `manual`: listado a mano en DESCARTAR.

MANTENER rescata lecturas que una regla automática marca pero que son
reales (con su motivo). Lo descartado se publica en `descartes.json`.

Sin vecinas suficientes (series antiguas, islas pequeñas) no se aplica la
regla 2: un pico aislado sin con quién compararlo puede ser real.
"""
from __future__ import annotations

import logging

import duckdb

log = logging.getLogger("extremos.calidad")

QC_PICO_C = 8.0
QC_VECINOS_BAJADA_C = 8.0
QC_VECINOS_SUBIDA_C = 12.0
QC_RADIO_KM = 75
QC_DESNIVEL_M = 400
QC_MIN_VECINOS = 3

# (indicativo, "AAAA-MM-DD", "tmin" | "tmax", motivo)
DESCARTAR: list[tuple[str, str, str, str]] = []
MANTENER: list[tuple[str, str, str, str]] = []

QC_SQL = f"""
CREATE OR REPLACE TEMP TABLE _qc_pares AS
SELECT a.indicativo AS a, b.indicativo AS b
FROM stations a JOIN stations b ON a.indicativo <> b.indicativo
WHERE abs(a.altitud - b.altitud) <= {QC_DESNIVEL_M}
  AND abs(a.latitud - b.latitud) < 1 AND abs(a.longitud - b.longitud) < 1.3
  AND 2 * 6371 * asin(sqrt(
        pow(sin(radians(b.latitud - a.latitud) / 2), 2)
        + cos(radians(a.latitud)) * cos(radians(b.latitud))
          * pow(sin(radians(b.longitud - a.longitud) / 2), 2)
      )) <= {QC_RADIO_KM};

CREATE OR REPLACE TEMP TABLE _qc_clim AS
SELECT indicativo, month(fecha) AS m, avg(tmin) AS cmin, avg(tmax) AS cmax
FROM observations WHERE NOT provisional
GROUP BY ALL;

-- Lecturas en formato largo con su anomalía y su pico de un día.
CREATE OR REPLACE TEMP TABLE _qc_obs AS
WITH o AS (
    SELECT indicativo, fecha, month(fecha) AS m, tmin, tmax,
           lag(fecha) OVER w AS f_ant, lead(fecha) OVER w AS f_sig,
           lag(tmin) OVER w AS tmin_ant, lead(tmin) OVER w AS tmin_sig,
           lag(tmax) OVER w AS tmax_ant, lead(tmax) OVER w AS tmax_sig
    FROM observations
    WINDOW w AS (PARTITION BY indicativo ORDER BY fecha)
)
SELECT o.indicativo, o.fecha, 'tmin' AS var, o.tmin AS valor, o.tmin - c.cmin AS anom,
       CASE WHEN o.f_ant = o.fecha - 1 AND o.f_sig = o.fecha + 1
            THEN o.tmin - (o.tmin_ant + o.tmin_sig) / 2 END AS pico
FROM o JOIN _qc_clim c USING (indicativo, m) WHERE o.tmin IS NOT NULL
UNION ALL
SELECT o.indicativo, o.fecha, 'tmax', o.tmax, o.tmax - c.cmax,
       CASE WHEN o.f_ant = o.fecha - 1 AND o.f_sig = o.fecha + 1
            THEN o.tmax - (o.tmax_ant + o.tmax_sig) / 2 END
FROM o JOIN _qc_clim c USING (indicativo, m) WHERE o.tmax IS NOT NULL;

CREATE OR REPLACE TABLE obs_descartes AS
WITH fisico AS (
    SELECT indicativo, fecha, 'tmin' AS var, tmin AS valor
    FROM observations
    WHERE tmin < -40 OR tmin > 40 OR tmin > tmax
    UNION ALL
    SELECT indicativo, fecha, 'tmax', tmax
    FROM observations
    WHERE tmax < -35 OR tmax > 50 OR tmin > tmax
),
candidatos AS (
    -- Una TMAX que se hunde no puede fijar ningún récord: no se mira.
    SELECT * FROM _qc_obs
    WHERE abs(pico) >= {QC_PICO_C} AND NOT (var = 'tmax' AND pico < 0)
),
vecinos AS (
    SELECT c.indicativo, c.fecha, c.var, c.valor, sign(c.pico) AS dir, c.anom,
           list(v.anom) AS va
    FROM candidatos c
    JOIN _qc_pares p ON p.a = c.indicativo
    JOIN _qc_obs v ON v.indicativo = p.b AND v.fecha = c.fecha AND v.var = c.var
    GROUP BY ALL
),
aislado AS (
    SELECT indicativo, fecha, var, valor
    FROM vecinos
    WHERE len(va) >= {QC_MIN_VECINOS}
      AND dir * (anom - CASE WHEN dir > 0 THEN list_max(va) ELSE list_min(va) END)
          >= CASE WHEN dir > 0 THEN {QC_VECINOS_SUBIDA_C} ELSE {QC_VECINOS_BAJADA_C} END
)
SELECT DISTINCT indicativo, fecha, var, valor, 'fisico' AS motivo FROM fisico
UNION ALL
SELECT indicativo, fecha, var, valor, 'aislado' FROM aislado
WHERE (indicativo, fecha, var) NOT IN (SELECT indicativo, fecha, var FROM fisico);
"""


def compute(con: duckdb.DuckDBPyConnection) -> None:
    """(Re)crea `obs_descartes(indicativo, fecha, var, valor, motivo)`."""
    con.execute(QC_SQL)
    for ind, fecha, var, _motivo in DESCARTAR:
        con.execute(
            """
            INSERT INTO obs_descartes
            SELECT indicativo, fecha, ?, CASE ? WHEN 'tmin' THEN tmin ELSE tmax END, 'manual'
            FROM observations
            WHERE indicativo = ? AND fecha = ?::DATE
              AND (indicativo, fecha, ?) NOT IN (SELECT indicativo, fecha, var FROM obs_descartes)
            """,
            [var, var, ind, fecha, var],
        )
    for ind, fecha, var, _motivo in MANTENER:
        con.execute(
            "DELETE FROM obs_descartes WHERE indicativo = ? AND fecha = ?::DATE AND var = ?",
            [ind, fecha, var],
        )
    resumen = con.execute(
        "SELECT motivo, COUNT(*) FROM obs_descartes GROUP BY 1 ORDER BY 1"
    ).fetchall()
    log.info(
        "Control de calidad: %s lecturas descartadas (%s)",
        sum(n for _, n in resumen),
        ", ".join(f"{m} {n}" for m, n in resumen) or "ninguna",
    )
