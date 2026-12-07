
"""Test d'integration des rejets Batch dans PostgreSQL."""

from uuid import uuid4

from common.postgres import (
    get_connection,
    insert_batch_reject,
)


def main():

    connection = get_connection()

    test_id = str(uuid4())

    rejects = [
        (
            {"test_id": test_id, "temperature": None},
            "Valeur manquante ou invalide : temperature",
        ),
        (
            {"test_id": test_id, "humidity": 120},
            "Humidite hors limites",
        ),
        (
            {"test_id": test_id, "temperature": "abc"},
            "Valeur non numerique : temperature",
        ),
        (
            {"test_id": test_id, "wind_speed": -5},
            "Vitesse du vent negative",
        ),
        (
            {"test_id": test_id, "station_id": "LILLE"},
            "Mesure dupliquee",
        ),
    ]

    try:

        inserted = 0

        for raw_data, reason in rejects:

            if insert_batch_reject(
                connection,
                raw_data,
                reason,
            ):
                inserted += 1

        assert inserted == 5

        print("Rejets inseres :", inserted)

        duplicates = 0

        for raw_data, reason in rejects:

            if not insert_batch_reject(
                connection,
                raw_data,
                reason,
            ):
                duplicates += 1

        assert duplicates == 5

        print("Rejets dupliques ignores :", duplicates)

        result = connection.execute(
            """
            SELECT COUNT(*) AS nombre
            FROM batch_rejects
            WHERE raw_data->>'test_id' = %s
            """,
            (test_id,),
        ).fetchone()

        assert result["nombre"] == 5

        print("Nombre de rejets en base :", result["nombre"])

        print("TEST REUSSI")

    finally:

        connection.rollback()

        connection.close()

        print("Transaction annulee : aucune donnee de test conservee")


if __name__ == "__main__":
    main()
