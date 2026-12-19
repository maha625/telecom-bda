
import json
import uuid
import time
import logging

from kafka import KafkaConsumer, KafkaProducer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

INPUT_TOPIC = "cdr-events"
ALERT_TOPIC = "network-alerts"

LATENCY_THRESHOLD_MS = 2000

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("python-stream-processor")


def main():

    # Consommateur des CDR
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"python-processor-{uuid.uuid4().hex}",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        )
    )

    # Producteur des alertes
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5
    )

    processed = 0
    alerts_count = 0

    logger.info("Traitement Python démarré.")
    logger.info("Topic source : %s", INPUT_TOPIC)
    logger.info("Topic alertes : %s", ALERT_TOPIC)

    # Initialiser l'abonnement avant le démarrage du producteur CDR
    consumer.poll(timeout_ms=1000)

    try:

        for message in consumer:

            cdr = message.value

            processed += 1

            status = str(cdr.get("status", "")).upper()

            latency = cdr.get("latency_ms", 0)

            sent_at_ms = cdr.get("sent_at_ms")

            if sent_at_ms is None:
                logger.warning(
                    "CDR sans sent_at_ms : %s",
                    cdr.get("call_id")
                )
                continue

            # Même condition que la règle Spark :
            # TIMEOUT ou latence réseau > 2000 ms
            is_alert = (
                status == "TIMEOUT"
                or latency > LATENCY_THRESHOLD_MS
            )

            if not is_alert:
                continue

            # Construire l'alerte en conservant les champs du CDR
            alert = dict(cdr)

            alert.update({
                "alert_type": "LATENCY_OR_TIMEOUT",
                "threshold": LATENCY_THRESHOLD_MS,
                "message": "Timeout ou latence réseau élevée.",
                "processed_at_ms": int(time.time() * 1000)
            })

            # Publication de l'alerte
            producer.send(
                ALERT_TOPIC,
                value=alert
            ).get(timeout=10)

            alerts_count += 1

            logger.info(
                "Alerte publiée | call_id=%s | latence=%s ms",
                cdr.get("call_id"),
                latency
            )

            if processed % 1000 == 0:
                logger.info(
                    "CDR traités=%s | alertes=%s",
                    processed,
                    alerts_count
                )

    except KeyboardInterrupt:
        logger.info("Arrêt demandé.")

    finally:
        producer.flush()
        producer.close()
        consumer.close()

        logger.info("CDR traités : %s", processed)
        logger.info("Alertes publiées : %s", alerts_count)


if __name__ == "__main__":
    main()
