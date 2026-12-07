
"""Producteur Kafka : collecte reelle et simulation."""

import argparse
import json
import logging
import time

from confluent_kafka import Producer

from common import config
from common.api import fetch_current_weather
from common.transform import transform_current_weather
from common.validation import validate_measurement
from streaming.simulation import simulation_batches


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def create_producer():

    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "weather-producer",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })


def publish_message(producer, topic, data, key, errors):

    def delivery_report(error, message):

        if error is not None:

            errors.append(str(error))

            logger.error(
                "Echec de livraison : %s",
                error,
            )

        else:

            logger.info(
                "Message livre | topic=%s | "
                "partition=%s | offset=%s",
                message.topic(),
                message.partition(),
                message.offset(),
            )

    producer.produce(
        topic=topic,
        key=key,
        value=json.dumps(
            data,
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8"),
        callback=delivery_report,
    )

    producer.poll(0)


def publish_batch(producer, measurements, rejects):

    errors = []

    for measurement in measurements:

        publish_message(
            producer,
            config.KAFKA_TOPIC,
            measurement,
            measurement["station_id"],
            errors,
        )

    for reject in rejects:

        publish_message(
            producer,
            config.KAFKA_REJECT_TOPIC,
            reject,
            None,
            errors,
        )

    remaining = producer.flush(35)

    if remaining or errors:

        raise RuntimeError(
            f"Publication incomplete : "
            f"{remaining} messages en attente, "
            f"{len(errors)} erreurs"
        )

    logger.info(
        "Collecte terminee | valides=%s | rejets=%s",
        len(measurements),
        len(rejects),
    )


def collect_and_publish(producer):

    logger.info("Collecte des donnees Open-Meteo")

    payload = fetch_current_weather()

    measurements, rejects = transform_current_weather(
        payload
    )

    publish_batch(
        producer,
        measurements,
        rejects,
    )


def run_simulation(producer, once):

    logger.info(
        "MODE SIMULATION - Donnees fictives sans Internet"
    )

    for batch in simulation_batches():

        measurements = [
            validate_measurement(measurement)
            for measurement in batch
        ]

        publish_batch(
            producer,
            measurements,
            [],
        )

        logger.info(
            "Simulation | date virtuelle=%s",
            measurements[0]["observed_at"],
        )

        if once:
            break

        time.sleep(2)


def run_real_mode(producer, once):

    logger.info("MODE REEL - API Open-Meteo")

    while True:

        started_at = time.monotonic()

        try:

            collect_and_publish(producer)

        except Exception:

            logger.exception(
                "Erreur pendant la collecte"
            )

            if once:
                raise

        if once:
            break

        elapsed = time.monotonic() - started_at

        delay = max(
            0,
            config.POLL_INTERVAL_SECONDS - elapsed,
        )

        logger.info(
            "Prochaine collecte dans %.1f secondes",
            delay,
        )

        time.sleep(delay)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--once",
        action="store_true",
        help="Effectuer une seule collecte",
    )

    parser.add_argument(
        "--simulation",
        action="store_true",
        help="Generer des donnees sans Internet",
    )

    args = parser.parse_args()

    producer = create_producer()

    try:

        if args.simulation:

            run_simulation(
                producer,
                args.once,
            )

        else:

            run_real_mode(
                producer,
                args.once,
            )

    except KeyboardInterrupt:

        logger.info("Arret du producteur")

    finally:

        producer.flush(35)


if __name__ == "__main__":
    main()
