
"""Pipeline Batch : mode reel et simulation hors connexion."""

import argparse
import logging

from common import config

from batch.incremental import get_incremental_period
from batch.extract import extract_history
from batch.transform import transform_history
from batch.load import load_history


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--simulation",
        action="store_true",
        help="Charger les donnees historiques locales",
    )

    args = parser.parse_args()

    logger.info("Demarrage du pipeline Batch")

    if args.simulation:

        logger.info(
            "MODE SIMULATION - Historique local"
        )

        filepath = (
            config.SIMULATION_DATA_DIR
            / "history.jsonl"
        )

        if not filepath.is_file():

            raise FileNotFoundError(
                f"Fichier historique introuvable : {filepath}"
            )

        logger.info(
            "Lecture du fichier local : %s",
            filepath,
        )

    else:

        logger.info(
            "MODE REEL - API Open-Meteo"
        )

        period = get_incremental_period()

        if period is None:

            logger.info(
                "Historique deja complet : "
                "aucune nouvelle periode"
            )

            logger.info(
                "Bilan | insertions=0 | doublons=0 | "
                "rejets=0 | rejets dupliques=0"
            )

            return

        start_date, end_date = period

        logger.info(
            "Periode incrementale : %s au %s",
            start_date,
            end_date,
        )

        filepath = extract_history(
            start_date,
            end_date,
        )

    measurements, rejects = transform_history(
        filepath
    )

    result = load_history(
        measurements,
        rejects,
    )

    logger.info("Pipeline Batch termine")

    logger.info(
        "Bilan | insertions=%s | doublons=%s | "
        "rejets=%s | rejets dupliques=%s",
        result["inserted"],
        result["duplicates"],
        result["rejected"],
        result["duplicate_rejects"],
    )


if __name__ == "__main__":
    main()
