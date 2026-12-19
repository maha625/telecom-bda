
import json
import time
import sys

from kafka import KafkaProducer
from cdr_generator import make_cdr

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
INPUT_TOPIC = "cdr-events"

RATE = 10_000 / 60
DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else None

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=5
)

start = time.time()
count = 0

try:
    while DURATION is None or time.time() - start < DURATION:

        # Génération du CDR
        cdr = make_cdr()

        # Timestamp juste avant l'envoi dans Kafka
        cdr["sent_at_ms"] = int(time.time() * 1000)

        # Publication dans Kafka
        producer.send(INPUT_TOPIC, value=cdr)

        count += 1

        if count % 1000 == 0:
            elapsed = time.time() - start
            print(
                f"{count} CDR envoyés | "
                f"{count / elapsed * 60:.0f} messages/min"
            )

        time.sleep(1 / RATE)

except KeyboardInterrupt:
    print("\nArrêt demandé.")

finally:
    producer.flush()
    producer.close()

    print(f"Terminé : {count} CDR envoyés.")
