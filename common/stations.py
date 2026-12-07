"""Configuration des stations meteorologiques."""

STATIONS = [
    {
        "station_id": "LILLE",
        "city": "Lille",
        "country": "France",
        "latitude": 50.6292,
        "longitude": 3.0573,
    },
    {
        "station_id": "PARIS",
        "city": "Paris",
        "country": "France",
        "latitude": 48.8566,
        "longitude": 2.3522,
    },
    {
        "station_id": "LOME",
        "city": "Lomé",
        "country": "Togo",
        "latitude": 6.1375,
        "longitude": 1.2123,
    },
    {
        "station_id": "TORONTO",
        "city": "Toronto",
        "country": "Canada",
        "latitude": 43.6532,
        "longitude": -79.3832,
    },
]


# Identifiants des stations autorisees
STATION_IDS = {
    station["station_id"] for station in STATIONS
}


# Variables meteorologiques demandees a Open-Meteo
WEATHER_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "precipitation",
    "surface_pressure",
]