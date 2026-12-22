"""Incremental: descarga datos nuevos desde la API de AEMET y los inserta en DuckDB.

Lógica:
1. Calcula la ventana [start, end]:
   - start = último día DEFINITIVO en observations + 1d (o un default si está vacía)
   - end   = hoy - INGEST_LAG_DAYS  (AEMET publica con retraso)
2. Trocea la ventana en chunks de máx CHUNK_DAYS días (límite de la API para
   todasestaciones).
3. Para cada chunk: AEMET → normalize → INSERT OR REPLACE en observations.
4. Opcionalmente refresca la tabla stations con el inventario actual y vuelve a
   bajar los últimos `--review-days` días ya definitivos: AEMET sigue añadiendo
   estaciones y corrigiendo valores después de publicar un día.

La ventana ignora los provisionales a propósito: si los contara, `start` saltaría
por delante de `end` y nunca bajaríamos el diario definitivo que los reemplaza.
"""
from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta

import duckdb
import httpx

from extremos.aemet import AemetClient, AemetError, AemetNoData
from extremos.config import INGEST_LAG_DAYS
from extremos.db import connect, last_definitive_date
from extremos.ingest import insert_observations, insert_stations
from extremos.logconf import primera_linea, setup_logging
from extremos.parsing import normalize_observations, normalize_station

log = logging.getLogger("extremos.fetch")

DEFAULT_BACKSTOP = date(2024, 1, 1)  # solo se usa si la DB está vacía
CHUNK_DAYS = 15  # límite real de la API AEMET para todasestaciones (documenta 31)


def _chunk_ranges(start: date, end: date) -> list[tuple[date, date]]:
    chunks: list[tuple[date, date]] = []
    cur = start
    while cur <= end:
        nxt = min(cur + timedelta(days=CHUNK_DAYS - 1), end)
        chunks.append((cur, nxt))
        cur = nxt + timedelta(days=1)
    return chunks


def fetch_range(con: duckdb.DuckDBPyConnection, client: AemetClient,
                start: date, end: date) -> int:
    total = 0
    for ini, fin in _chunk_ranges(start, end):
        log.info("AEMET %s → %s", ini, fin)
        try:
            raw = client.daily_observations(ini, fin)
        except AemetNoData:
            # AEMET aún no ha publicado el definitivo de ese día. Normal.
            log.info("  · sin datos definitivos todavía para %s..%s; sigo", ini, fin)
            continue
        except (AemetError, httpx.HTTPError) as e:
            # 429 tras agotar reintentos, 401/500 de AEMET, red…: el mensaje ya lo
            # explica y no hace falta traceback.
            # Se corta aquí: si un chunk posterior entrase, MAX(fecha) avanzaría y
            # este hueco no se volvería a pedir nunca. La siguiente pasada reintenta.
            log.warning("  · fallo AEMET en %s..%s: %s; lo reintenta la siguiente pasada", ini, fin, primera_linea(e))
            break
        except Exception:
            log.exception("Fallo inesperado en chunk %s..%s; lo reintenta la siguiente pasada", ini, fin)
            break
        n = insert_observations(con, normalize_observations(raw))
        total += n
        log.info("  ✓ %d observaciones", n)
    return total


def main(argv: list[str] | None = None) -> None:
    setup_logging()
    p = argparse.ArgumentParser(description="Incremental fetch desde la API de AEMET")
    p.add_argument("--from", dest="from_date", type=date.fromisoformat,
                   help="Fecha inicio YYYY-MM-DD (por defecto: último día en DB + 1)")
    p.add_argument("--to", dest="to_date", type=date.fromisoformat,
                   help="Fecha fin YYYY-MM-DD (por defecto: hoy - lag)")
    p.add_argument("--refresh-stations", action="store_true",
                   help="Actualiza el inventario de estaciones antes de bajar observaciones")
    p.add_argument("--review-days", type=int, default=0, metavar="N",
                   help="Vuelve a bajar los N últimos días definitivos para recoger correcciones")
    args = p.parse_args(argv)

    con = connect()
    last = last_definitive_date(con)
    end = args.to_date or (date.today() - timedelta(days=INGEST_LAG_DAYS))
    start = args.from_date
    if start is None:
        start = last + timedelta(days=1) if last else DEFAULT_BACKSTOP

    with AemetClient() as client:
        if args.refresh_stations:
            log.info("Refrescando inventario de estaciones…")
            try:
                raw = client.inventory_stations()
            except (httpx.HTTPError, AemetError) as exc:
                # El inventario cambia muy poco: si AEMET falla, seguimos con el
                # que ya hay en la DB. Solo es fatal si la tabla está vacía.
                (n_prev,) = con.execute("SELECT count(*) FROM stations").fetchone()
                if not n_prev:
                    raise
                log.warning(
                    "No se pudo refrescar el inventario (%s); se usa el existente (%d estaciones).",
                    primera_linea(exc), n_prev,
                )
            else:
                n = insert_stations(con, [normalize_station(r) for r in raw if r.get("indicativo")])
                log.info("Estaciones refrescadas: %d", n)
        if args.review_days and last:
            log.info("Repasando los últimos %d días definitivos por si AEMET los ha corregido…",
                     args.review_days)
            fetch_range(con, client, last - timedelta(days=args.review_days - 1), last)
        if start > end:
            log.info("Nada nuevo que descargar: start=%s > end=%s", start, end)
            return
        total = fetch_range(con, client, start, end)

    log.info("Fetch incremental terminado. %d observaciones nuevas/actualizadas.", total)


if __name__ == "__main__":
    main()
