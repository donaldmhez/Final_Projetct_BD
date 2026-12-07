

"""Transformation des reponses Open-Meteo."""

from common.stations import STATIONS
from common.validation import (
    validate_measurement,
    ValidationError,
)


EXPECTED_UNITS = {
    "time": "iso8601",
    "interval": "seconds",
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "wind_speed_10m": "km/h",
    "precipitation": "mm",
    "surface_pressure": "hPa",
}


def get_station_id(location, index):
    """Identifie la station correspondant a une reponse."""

    location_id = location.get("location_id", index)

    if (
        type(location_id) is not int
        or not 0 <= location_id < len(STATIONS)
    ):
        raise ValidationError("Identifiant de localisation invalide")

    return STATIONS[location_id]["station_id"]


def check_current_units(location):
    """Verifie les unites et le fuseau horaire."""

    units = location.get("current_units")

    if not isinstance(units, dict):
        raise ValidationError("Unites manquantes")

    for field, expected in EXPECTED_UNITS.items():

        if units.get(field) != expected:
            raise ValidationError(
                f"Unite incorrecte : {field}"
            )

    if location.get("utc_offset_seconds") != 0:
        raise ValidationError("Fuseau horaire non UTC")


def transform_current_weather(payload):
    """Transforme les donnees actuelles en mesures normalisees."""

    measurements = []
    rejects = []
    seen_stations = set()

    if not isinstance(payload, list):
        return [], [{
            "raw_data": payload,
            "reason": "La reponse API doit etre une liste",
        }]

    for index, location in enumerate(payload):

        try:

            if not isinstance(location, dict):
                raise ValidationError("Localisation invalide")

            station_id = get_station_id(location, index)

            if station_id in seen_stations:
                raise ValidationError("Station dupliquee")

            check_current_units(location)

            current = location.get("current")

            if not isinstance(current, dict):
                raise ValidationError("Mesures actuelles manquantes")

            measurement = {
                "station_id": station_id,
                "observed_at": current.get("time"),
                "interval_seconds": current.get("interval"),
                "temperature": current.get("temperature_2m"),
                "humidity": current.get("relative_humidity_2m"),
                "wind_speed": current.get("wind_speed_10m"),
                "precipitation": current.get("precipitation"),
                "surface_pressure": current.get("surface_pressure"),
                "source": "streaming",
            }

            validated = validate_measurement(measurement)

            measurements.append(validated)
            seen_stations.add(station_id)

        except ValidationError as error:

            rejects.append({
                "raw_data": location,
                "reason": str(error),
            })

    return measurements, rejects
