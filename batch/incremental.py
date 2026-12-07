
"""Determination de la periode historique a recuperer."""

from datetime import date, timedelta, timezone

from common import config
from common.stations import STATIONS
from common.postgres import (
    get_connection,
    get_last_timestamp,
)


def get_incremental_period():
    """Determine la prochaine periode a telecharger."""

    configured_start = date.fromisoformat(
        config.HISTORY_START_DATE
    )

    configured_end = date.fromisoformat(
        config.HISTORY_END_DATE
    )

    if configured_start > configured_end:
        raise ValueError("Periode historique invalide")

    connection = get_connection()

    next_dates = []

    try:

        for station in STATIONS:

            station_id = station["station_id"]

            last_timestamp = get_last_timestamp(
                connection,
                station_id,
                3600,
            )

            if last_timestamp is None:

                next_date = configured_start

            else:

                next_timestamp = (
                    last_timestamp.astimezone(timezone.utc)
                    + timedelta(hours=1)
                )

                next_date = max(
                    configured_start,
                    next_timestamp.date(),
                )

            next_dates.append(next_date)

    finally:

        connection.close()

    start_date = min(next_dates)

    if start_date > configured_end:
        return None

    return (
        start_date.isoformat(),
        configured_end.isoformat(),
    )
