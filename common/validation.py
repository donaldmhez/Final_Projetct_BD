
"""Normalisation et validation des mesures meteorologiques."""

import math
from datetime import datetime, timezone

from common.stations import STATION_IDS


class ValidationError(ValueError):
    """Erreur de validation d'une mesure."""
    pass


def normalize_timestamp(value):
    """Convertit une date ISO 8601 en UTC."""

    if not isinstance(value, str) or not value.strip():
        raise ValidationError("Horodatage manquant ou invalide")

    try:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except ValueError as error:
        raise ValidationError(
            "Format de date invalide"
        ) from error

    if "T" not in value:
        raise ValidationError("Heure de mesure manquante")

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return (
        timestamp.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def normalize_number(value, field):
    """Convertit une valeur en nombre fini."""

    if value is None or isinstance(value, bool):
        raise ValidationError(
            f"Valeur manquante ou invalide : {field}"
        )

    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError) as error:
        raise ValidationError(
            f"Valeur non numerique : {field}"
        ) from error

    if not math.isfinite(number):
        raise ValidationError(
            f"Valeur non finie : {field}"
        )

    return number


def validate_measurement(data):
    """Valide et normalise une mesure meteorologique."""

    if not isinstance(data, dict):
        raise ValidationError("La mesure doit etre un objet JSON")

    station_id = data.get("station_id")

    if not isinstance(station_id, str) or station_id not in STATION_IDS:
        raise ValidationError("Station inconnue")

    observed_at = normalize_timestamp(
        data.get("observed_at")
    )

    interval = normalize_number(
        data.get("interval_seconds"),
        "interval_seconds",
    )

    if interval not in (900, 3600):
        raise ValidationError("Intervalle invalide")

    temperature = normalize_number(
        data.get("temperature"), "temperature"
    )

    humidity = normalize_number(
        data.get("humidity"), "humidity"
    )

    wind_speed = normalize_number(
        data.get("wind_speed"), "wind_speed"
    )

    precipitation = normalize_number(
        data.get("precipitation"), "precipitation"
    )

    surface_pressure = normalize_number(
        data.get("surface_pressure"), "surface_pressure"
    )

    source = data.get("source")

    if source not in ("batch", "streaming"):
        raise ValidationError("Source invalide")

    if not 0 <= humidity <= 100:
        raise ValidationError("Humidite hors limites")

    if wind_speed < 0:
        raise ValidationError("Vitesse du vent negative")

    if precipitation < 0:
        raise ValidationError("Precipitations negatives")

    if surface_pressure <= 0:
        raise ValidationError("Pression atmospherique invalide")

    if source == "batch" and interval != 3600:
        raise ValidationError("Intervalle batch invalide")

    if source == "streaming" and interval != 900:
        raise ValidationError("Intervalle streaming invalide")

    return {
        "station_id": station_id,
        "observed_at": observed_at,
        "interval_seconds": int(interval),
        "temperature": temperature,
        "humidity": humidity,
        "wind_speed": wind_speed,
        "precipitation": precipitation,
        "surface_pressure": surface_pressure,
        "source": source,
    }
