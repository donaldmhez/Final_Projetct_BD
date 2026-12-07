
"""Chargement des donnees historiques dans PostgreSQL."""

import logging

from common.postgres import (
    get_connection,
    insert_measurement,
    insert_batch_reject,
)


logger = logging.getLogger(__name__)


def load_history(measurements, rejects):

    inserted = 0
    duplicates = 0
    rejected = 0
    duplicate_rejects = 0

    connection = get_connection()

    try:

        # 1. Chargement des mesures valides
        for measurement in measurements:

            if insert_measurement(connection, measurement):
                inserted += 1
            else:
                duplicates += 1

        # 2. Chargement des mesures rejetees
        for reject in rejects:

            if insert_batch_reject(
                connection,
                reject["raw_data"],
                reject["reason"],
            ):
                rejected += 1
            else:
                duplicate_rejects += 1

        # 3. Validation de la transaction
        connection.commit()

    except Exception:

        connection.rollback()

        logger.exception(
            "Erreur pendant le chargement historique"
        )

        raise

    finally:

        connection.close()

    # 4. Affichage du bilan
    logger.info(
        "Chargement termine | insertions=%s | "
        "doublons=%s | rejets=%s | rejets dupliques=%s",
        inserted,
        duplicates,
        rejected,
        duplicate_rejects,
    )

    return {
        "inserted": inserted,
        "duplicates": duplicates,
        "rejected": rejected,
        "duplicate_rejects": duplicate_rejects,
    }
