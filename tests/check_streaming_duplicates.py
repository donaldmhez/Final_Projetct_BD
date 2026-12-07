
"""Test de republication des mesures existantes."""

from common import config
from common.postgres import get_connection
from common.validation import validate_measurement

from streaming.producer import (
    create_producer,
    publish_message,
)


def main():

    connection = get_connection()

    try:

        rows = connection.execute(
            """
            SELECT *
            FROM weather_measurements
            WHERE source = 'streaming'
            ORDER BY station_id
            """
        ).fetchall()

    finally:

        connection.close()

    if not rows:
        raise RuntimeError("Aucune mesure a republier")

    producer = create_producer()

    errors = []

    for row in rows:

        row["observed_at"] = row["observed_at"].isoformat()

        measurement = validate_measurement(row)

        publish_message(
            producer,
            config.KAFKA_TOPIC,
            measurement,
            measurement["station_id"],
            errors,
        )

    remaining = producer.flush(35)

    if remaining or errors:
        raise RuntimeError("Echec de republication")

    print(f"Mesures republiees : {len(rows)}")


if __name__ == "__main__":
    main()
