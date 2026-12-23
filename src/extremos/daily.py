"""Orquesta el ciclo diario: fetch -> provisional -> records -> stats -> rankings -> export -> publish.

Si existe el módulo local `notify` (no se publica en el repo), añade al final
su aviso de los récords batidos en la pasada.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

from extremos.config import REVIEW_DAYS
from extremos.logconf import Run, setup_logging

log = logging.getLogger("extremos.daily")

# AEMET publica el definitivo con ~3-5 días de retraso. Si el último día
# definitivo es más viejo que esto, algo va mal aunque cada paso "termine bien".
MAX_DEFINITIVE_AGE_DAYS = 8

# Desde el 2026-07-20 las claves de AEMET OpenData caducan a los 3 meses y hay
# que pedir otra a mano en opendata.aemet.es (no hay API para renovarlas). Se
# avisa por Telegram en la pasada de la mañana cuando quedan estos días o menos.
KEY_WARN_DAYS = 14


def api_key_expiry() -> date | None:
    """Fecha de caducidad de la clave (campo `exp` del JWT), o None si no se puede leer."""
    import base64
    import json

    from extremos.config import AEMET_API_KEY

    try:
        payload = AEMET_API_KEY.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        exp = json.loads(base64.urlsafe_b64decode(payload))["exp"]
        return datetime.fromtimestamp(exp).date()
    except Exception:
        return None


def check_api_key(notify) -> bool:
    """Avisa si la clave caduca pronto. Devuelve False si ya ha caducado."""
    exp = api_key_expiry()
    if exp is None:
        log.warning("No se pudo leer la caducidad de AEMET_API_KEY.")
        return True
    left = (exp - date.today()).days
    if left < 0:
        log.error(
            "ERROR: la API key de AEMET caducó el %s. Pide otra en "
            "https://opendata.aemet.es/centrodedescargas/obtencionAPIKey y cámbiala en .env.",
            exp,
        )
        return False
    if left <= KEY_WARN_DAYS:
        msg = (
            f"La API key de AEMET OpenData caduca el {exp:%d/%m/%Y} "
            f"(quedan {left} días). Pide otra en "
            "https://opendata.aemet.es/centrodedescargas/obtencionAPIKey y cámbiala "
            "en ~/records-aemet-pipeline/.env (AEMET_API_KEY)."
        )
        log.warning(msg)
        if notify and datetime.now().hour < 12:
            try:
                notify.send(msg)
            except Exception as e:  # el aviso no debe tumbar la pasada
                log.warning("No se pudo enviar el aviso de caducidad: %s", e)
    else:
        log.info("API key de AEMET válida hasta el %s (%d días).", exp, left)
    return True


def main() -> None:
    setup_logging()

    from extremos import export, fetch, provisional, publish, rankings, records, stats

    try:
        from extremos import notify
    except ImportError:
        notify = None

    with Run("daily", total=8 if notify else 7) as run:
        with run.step("fetch"):
            # El inventario cambia muy poco y AEMET lo falla a menudo (2 min de
            # reintentos): se refresca solo en la pasada de la mañana.
            # También el repaso de los días que AEMET corrige tras publicarlos.
            fetch.main(
                ["--refresh-stations", "--review-days", str(REVIEW_DAYS)]
                if datetime.now().hour < 12 else []
            )
        with run.step("provisional"):
            provisional.main([])
        with run.step("records"):
            records.main([])
        with run.step("stats"):
            stats.main([])
        with run.step("rankings"):
            rankings.main([])
        with run.step("export"):
            export.main([])
        try:
            with run.step("publish (HF)"):
                publish.main([])
        finally:
            # También si falla la subida: `record_events_new` se rehace en cada
            # pasada, así que estos récords no volverían a avisarse. El fallo sigue
            # su curso (exit 1) y cron-alert avisa de él aparte.
            if notify:
                with run.step("notify"):
                    notify.main([])

    key_ok = check_api_key(notify)

    from extremos.db import connect, last_definitive_date

    last = last_definitive_date(connect())
    if last is not None and (date.today() - last).days > MAX_DEFINITIVE_AGE_DAYS:
        log.error(
            "ERROR: el último dato definitivo es del %s (hace %d días): AEMET no está "
            "sirviendo los diarios o el fetch falla en cada pasada.",
            last, (date.today() - last).days,
        )
        raise SystemExit(1)
    if not key_ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
