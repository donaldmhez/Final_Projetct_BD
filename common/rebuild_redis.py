
"""Reconstruction des indicateurs Redis depuis PostgreSQL."""

import logging

from common.postgres import get_connection

from common.redis_store import (
    get_redis_connection,
    update_latest_weather,
)

from common.validation import validate_measurement


logger = logging.getLogger(__name__)


def rebuild_redis(connection, redis_client):

    query = """
        SELECT DISTINCT ON (station_id)
            station_id,
            observed_at,
            interval_seconds,
            temperature,
            humidity,
            wind_speed,
            precipitation,
            surface_pressure,
            source
        FROM weather_measurements
        WHERE source = 'streaming'
        ORDER BY
            station_id,
            observed_at DESC
    """

    rows = connection.execute(query).fetchall()

    connection.commit()

    restored = 0

    for row in rows:

        row["observed_at"] = (
            row["observed_at"].isoformat()
        )

        measurement = validate_measurement(row)

        if update_latest_weather(
            redis_client,
            measurement,
        ):

            restored += 1

    logger.info(
        "Reconstruction Redis | stations=%s | "
        "restaurees=%s",
        len(rows),
        restored,
    )

    return restored


def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    connection = get_connection()

    redis_client = None

    try:

        redis_client = get_redis_connection()

        redis_client.ping()

        rebuild_redis(
            connection,
            redis_client,
        )

    finally:

        connection.close()

        if redis_client is not None:

            redis_client.close()


if __name__ == "__main__":
    main()
