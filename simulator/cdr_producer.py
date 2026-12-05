import json
import time
import sys
from kafka import KafkaProducer
from cdr_generator import make_cdr

RATE = 10_000 / 60  # 10 000 messages/minute, soit ~167 msg/s
DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else None  # secondes (optionnel)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=5,
)

start, count = time.time(), 0
try:
    while DURATION is None or time.time() - start < DURATION:
        producer.send("cdr-events", make_cdr())
        count += 1
        if count % 1000 == 0:
            elapsed = time.time() - start
            print(f"{count} messages, {count / elapsed * 60:.0f} msg/min")
        time.sleep(1 / RATE)
finally:
    producer.flush()
    print(f"Terminé : {count} messages envoyés")