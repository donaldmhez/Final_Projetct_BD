
"""Consommateur Kafka avec PostgreSQL et Redis."""

import json
import logging

from confluent_kafka import Consumer, KafkaException

from common import config

from common.validation import (
    validate_measurement,
    ValidationError,
)

from common.postgres import (
    get_connection,
    insert_measurement,
)

from common.redis_store import (
    get_redis_connection,
    update_latest_weather,
)

from common.rebuild_redis import rebuild_redis

from streaming.producer import (
    create_producer,
    publish_message,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def create_consumer():

    return Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "group.id": config.KAFKA_GROUP_ID,
        "client.id": "weather-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })


def commit_offset(consumer, message):

    partitions = consumer.commit(
        message=message,
        asynchronous=False,
    )

    for partition in partitions or []:

        if partition.error is not None:

            raise KafkaException(partition.error)


def reject_message(producer, message, reason):

    reject = {
        "raw_data": (
            message.value().decode(
                "utf-8",
                errors="replace",
            )
            if message.value() is not None
            else None
        ),
        "reason": reason,
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
    }

    errors = []

    publish_message(
        producer,
        config.KAFKA_REJECT_TOPIC,
        reject,
        message.key(),
        errors,
    )

    remaining = producer.flush(35)

    if remaining or errors:

        raise RuntimeError(
            "Impossible de publier le rejet"
        )


def get_stored_measurement(connection, measurement):

    query = """
        SELECT
            station_id,
            observed_at,
            interval_seconds,
            temperature,
            humidity,
            wind_speed,
            precipitation,
            surface_pressure,
            source
        FROM weather_measurements
        WHERE station_id = %(station_id)s
          AND observed_at = %(observed_at)s
          AND interval_seconds = %(interval_seconds)s
    """

    row = connection.execute(
        query,
        measurement,
    ).fetchone()

    if row is None:

        raise RuntimeError(
            "Mesure introuvable"
        )

    row["observed_at"] = (
        row["observed_at"].isoformat()
    )

    return validate_measurement(row)


def process_message(
    consumer,
    producer,
    connection,
    redis_client,
    message,
):

    try:

        data = json.loads(message.value())

        measurement = validate_measurement(data)

        if measurement["source"] != "streaming":

            raise ValidationError(
                "Source streaming attendue"
            )

        if message.key() != measurement[
            "station_id"
        ].encode("utf-8"):

            raise ValidationError(
                "Cle Kafka incompatible avec la station"
            )

    except (
        json.JSONDecodeError,
        UnicodeDecodeError,
        TypeError,
        ValidationError,
    ) as error:

        reject_message(
            producer,
            message,
            str(error),
        )

        commit_offset(
            consumer,
            message,
        )

        logger.warning(
            "Message rejete : %s",
            error,
        )

        return

    try:

        inserted = insert_measurement(
            connection,
            measurement,
        )

        stored_measurement = get_stored_measurement(
            connection,
            measurement,
        )

        connection.commit()

    except Exception:

        connection.rollback()

        raise

    redis_updated = update_latest_weather(
        redis_client,
        stored_measurement,
    )

    commit_offset(
        consumer,
        message,
    )

    logger.info(
        "Station=%s | date=%s | PostgreSQL=%s | Redis=%s",
        measurement["station_id"],
        measurement["observed_at"],
        "insertion" if inserted else "doublon ignore",
        "mis a jour" if redis_updated else "inchange",
    )


def main():

    consumer = create_consumer()

    producer = None
    connection = None
    redis_client = None

    try:

        producer = create_producer()

        connection = get_connection()

        redis_client = get_redis_connection()

        redis_client.ping()

        # Reconstruction automatique de Redis

        logger.info(
            "Verification et reconstruction de Redis"
        )

        rebuild_redis(
            connection,
            redis_client,
        )

        # Abonnement au topic Kafka

        consumer.subscribe([
            config.KAFKA_TOPIC
        ])

        logger.info(
            "Consommateur PostgreSQL et Redis demarre"
        )

        while True:

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():

                raise KafkaException(
                    message.error()
                )

            process_message(
                consumer,
                producer,
                connection,
                redis_client,
                message,
            )

    except KeyboardInterrupt:

        logger.info(
            "Arret du consommateur"
        )

    finally:

        consumer.close()

        if connection is not None:
            connection.close()

        if redis_client is not None:
            redis_client.close()

        if producer is not None:
            producer.flush(35)


if __name__ == "__main__":
    main()
