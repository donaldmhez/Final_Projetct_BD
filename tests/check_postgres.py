
"""Test d'integration PostgreSQL sans modification permanente."""

from common.postgres import (
    get_connection,
    insert_measurement,
    get_last_timestamp,
)

from common.validation import validate_measurement


def main():

    measurement = validate_measurement({
        "station_id": "LILLE",
        "observed_at": "2026-12-06T10:45:00Z",
        "interval_seconds": 900,
        "temperature": 4.5,
        "humidity": 92,
        "wind_speed": 4.7,
        "precipitation": 0.0,
        "surface_pressure": 1037.5,
        "source": "streaming",
    })

    connection = get_connection()

    try:

        for attempt in range(1, 4):

            inserted = insert_measurement(
                connection,
                measurement,
            )

            print(f"Insertion {attempt} : {inserted}")

        result = connection.execute(
            """
            SELECT COUNT(*) AS total
            FROM weather_measurements
            WHERE station_id = %s
              AND observed_at = %s
              AND interval_seconds = %s
            """,
            (
                measurement["station_id"],
                measurement["observed_at"],
                measurement["interval_seconds"],
            ),
        ).fetchone()

        print("Nombre de lignes :", result["total"])

        last_timestamp = get_last_timestamp(
            connection,
            "LILLE",
            900,
        )

        print("Dernier horodatage :", last_timestamp)

        assert result["total"] == 1

    finally:

        connection.rollback()
        connection.close()

        print("Transaction annulee. Connexion fermee.")


if __name__ == "__main__":
    main()
