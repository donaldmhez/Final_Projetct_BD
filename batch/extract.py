
"""Extraction des donnees historiques Open-Meteo."""

import json
import logging

from common import config
from common.api import fetch_historical_weather


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def extract_history(start_date, end_date):
    """Recupere et sauvegarde les donnees historiques brutes."""

    logger.info(
        "Extraction historique du %s au %s",
        start_date,
        end_date,
    )

    payload = fetch_historical_weather(
        start_date,
        end_date,
    )

    if not isinstance(payload, list):
        raise ValueError(
            "Format de reponse historique invalide"
        )

    if not payload:
        raise ValueError("Reponse historique vide")

    config.RAW_DATA_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    filename = f"weather_{start_date}_{end_date}.jsonl"

    filepath = config.RAW_DATA_DIR / filename

    temporary_path = filepath.with_suffix(".jsonl.tmp")

    with temporary_path.open(
        "w",
        encoding="utf-8",
    ) as file:

        for location in payload:

            file.write(
                json.dumps(
                    location,
                    ensure_ascii=False,
                    allow_nan=False,
                ) + "\n"
            )

    temporary_path.replace(filepath)

    logger.info(
        "Fichier brut cree : %s",
        filepath,
    )

    logger.info(
        "Nombre de blocs recus : %s",
        len(payload),
    )

    return filepath


def main():

    extract_history(
        config.HISTORY_START_DATE,
        config.HISTORY_END_DATE,
    )


if __name__ == "__main__":
    main()
