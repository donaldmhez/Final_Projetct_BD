"""Configuration commune du pipeline meteorologique."""

import os
from pathlib import Path

from dotenv import load_dotenv


# Racine du projet
BASE_DIR = Path(__file__).resolve().parent.parent

# Chargement des variables d'environnement
load_dotenv(BASE_DIR / ".env")


# PostgreSQL
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.environ["POSTGRES_DB"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]


# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
KAFKA_REJECT_TOPIC = os.environ["KAFKA_REJECT_TOPIC"]
KAFKA_GROUP_ID = os.environ["KAFKA_GROUP_ID"]


# Redis
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
REDIS_DB = int(os.environ["REDIS_DB"])


# API Open-Meteo
OPEN_METEO_FORECAST_URL = os.environ["OPEN_METEO_FORECAST_URL"]
OPEN_METEO_ARCHIVE_URL = os.environ["OPEN_METEO_ARCHIVE_URL"]


# Parametres de collecte
POLL_INTERVAL_SECONDS = int(os.environ["POLL_INTERVAL_SECONDS"])
HISTORY_START_DATE = os.environ["HISTORY_START_DATE"]
HISTORY_END_DATE = os.environ["HISTORY_END_DATE"]


# Parametres des requetes HTTP
HTTP_TIMEOUT_SECONDS = 15
HTTP_MAX_RETRIES = 3
HTTP_RETRY_DELAY_SECONDS = 2


# Fuseau horaire
TIMEZONE = os.getenv("TZ", "UTC")


# Repertoires de donnees
RAW_DATA_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DATA_DIR = BASE_DIR / "data" / "processed"
SIMULATION_DATA_DIR = BASE_DIR / "data" / "simulation"