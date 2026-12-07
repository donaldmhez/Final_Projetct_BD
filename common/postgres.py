
"""Fonctions de connexion et de manipulation de PostgreSQL."""

import psycopg

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from common import config


def get_connection():
    """Etablit une connexion avec PostgreSQL."""

    return psycopg.connect(
        host=config.POSTGRES_HOST,
        port=config.POSTGRES_PORT,
        dbname=config.POSTGRES_DB,
        user=config.POSTGRES_USER,
        password=config.POSTGRES_PASSWORD,
        connect_timeout=5,
        row_factory=dict_row,
    )


def insert_measurement(connection, measurement):
    """Insere une mesure en ignorant les doublons."""

    query = """
        INSERT INTO weather_measurements (
            station_id,
            observed_at,
            interval_seconds,
            temperature,
            humidity,
            wind_speed,
            precipitation,
            surface_pressure,
            source
        )
        VALUES (
            %(station_id)s,
            %(observed_at)s,
            %(interval_seconds)s,
            %(temperature)s,
            %(humidity)s,
            %(wind_speed)s,
            %(precipitation)s,
            %(surface_pressure)s,
            %(source)s
        )
        ON CONFLICT (
            station_id,
            observed_at,
            interval_seconds
        )
        DO NOTHING;
    """

    with connection.cursor() as cursor:

        cursor.execute(query, measurement)

        return cursor.rowcount == 1


def get_last_timestamp(
    connection,
    station_id,
    interval_seconds,
):
    """Recupere le dernier horodatage d'une station."""

    query = """
        SELECT MAX(observed_at) AS last_timestamp
        FROM weather_measurements
        WHERE station_id = %s
        AND interval_seconds = %s;
    """

    with connection.cursor() as cursor:

        cursor.execute(
            query,
            (station_id, interval_seconds),
        )

        result = cursor.fetchone()

        return result["last_timestamp"]


def insert_batch_reject(connection, raw_data, reason):
    """Enregistre un rejet en ignorant les doublons."""

    query = """
        INSERT INTO batch_rejects (
            raw_data,
            reason
        )
        VALUES (%s, %s)
        ON CONFLICT (
            md5(raw_data::text),
            md5(reason)
        )
        DO NOTHING;
    """

    with connection.cursor() as cursor:

        cursor.execute(
            query,
            (Jsonb(raw_data), reason),
        )

        return cursor.rowcount == 1
