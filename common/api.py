
"""Communication avec les API Open-Meteo."""

import logging
import time

import requests

from common import config
from common.stations import STATIONS, WEATHER_VARIABLES


logger = logging.getLogger(__name__)


def request_json(url, params):
    """Effectue une requete HTTP avec nouvelles tentatives."""

    for attempt in range(config.HTTP_MAX_RETRIES + 1):
        try:
            response = requests.get(
                url,
                params=params,
                timeout=config.HTTP_TIMEOUT_SECONDS,
            )

            response.raise_for_status()

        except requests.HTTPError as error:
            status = error.response.status_code

            # Seules les erreurs HTTP temporaires sont retentees
            if status != 429 and not 500 <= status <= 599:
                raise

            if attempt == config.HTTP_MAX_RETRIES:
                raise

            logger.warning("Erreur HTTP %s", status)

        except (requests.Timeout, requests.ConnectionError):
            if attempt == config.HTTP_MAX_RETRIES:
                raise

            logger.warning("Erreur temporaire de connexion")

        else:
            return response.json()

        # Attente progressive entre les tentatives
        delay = config.HTTP_RETRY_DELAY_SECONDS * (2 ** attempt)

        logger.warning(
            "Nouvelle tentative dans %s secondes",
            delay,
        )

        time.sleep(delay)


def build_common_params():
    """Construit les parametres communs aux deux API."""

    return {
        "latitude": ",".join(
            str(station["latitude"]) for station in STATIONS
        ),
        "longitude": ",".join(
            str(station["longitude"]) for station in STATIONS
        ),
        "timezone": "GMT",
        "temperature_unit": "celsius",
        "wind_speed_unit": "kmh",
        "precipitation_unit": "mm",
    }


def fetch_current_weather():
    """Recupere les donnees meteorologiques actuelles."""

    params = build_common_params()

    params["current"] = ",".join(WEATHER_VARIABLES)

    return request_json(
        config.OPEN_METEO_FORECAST_URL,
        params,
    )


def fetch_historical_weather(start_date, end_date):
    """Recupere les donnees meteorologiques historiques."""

    params = build_common_params()

    params["hourly"] = ",".join(WEATHER_VARIABLES)
    params["start_date"] = start_date
    params["end_date"] = end_date

    return request_json(
        config.OPEN_METEO_ARCHIVE_URL,
        params,
    )
