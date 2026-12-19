
import json
import sys
import time
import uuid
import statistics

from kafka import KafkaConsumer

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ALERT_TOPIC = "network-alerts"

E2E_THRESHOLD_MS = 5000

DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else 150

latencies = []
missing_timestamps = 0
received_count = 0
over_threshold = 0

consumer = KafkaConsumer(
    ALERT_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id=f"latency-measure-{uuid.uuid4().hex}",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

# Initialiser l'abonnement avant le démarrage du producteur
consumer.poll(timeout_ms=1000)

print("=" * 55)
print("MESURE DE LA LATENCE E2E")
print("=" * 55)
print(f"Seuil E2E : {E2E_THRESHOLD_MS} ms")
print(f"Durée du test : {DURATION} secondes")
print("Consommateur prêt. Tu peux démarrer le traitement.")
print("=" * 55)

start = time.monotonic()

try:

    while time.monotonic() - start < DURATION:

        records = consumer.poll(timeout_ms=1000)

        for partition, messages in records.items():

            for message in messages:

                alert = message.value

                received_at_ms = int(time.time() * 1000)

                sent_at_ms = alert.get("sent_at_ms")

                received_count += 1

                if sent_at_ms is None:
                    missing_timestamps += 1

                    print(
                        "ERREUR : sent_at_ms absent de l'alerte"
                    )
                    continue

                # Calcul de la latence E2E
                delay_ms = received_at_ms - int(sent_at_ms)

                latencies.append(delay_ms)

                if delay_ms > E2E_THRESHOLD_MS:
                    over_threshold += 1
                    status = "NON CONFORME"
                else:
                    status = "CONFORME"

                print(
                    f"Alerte {received_count} | "
                    f"Call ID={alert.get('call_id')} | "
                    f"E2E={delay_ms} ms | "
                    f"{status}"
                )

except KeyboardInterrupt:
    print("\nArrêt demandé.")

finally:
    consumer.close()

    print("\n" + "=" * 55)
    print("RÉSULTATS DU TEST")
    print("=" * 55)

    print(f"Alertes reçues : {received_count}")
    print(f"Alertes avec timestamp manquant : {missing_timestamps}")

    if latencies:

        average = statistics.mean(latencies)
        maximum = max(latencies)

        sorted_latencies = sorted(latencies)

        p95_index = int(0.95 * (len(sorted_latencies) - 1))
        p95 = sorted_latencies[p95_index]

        compliant = len(latencies) - over_threshold

        compliance_rate = (
            compliant / len(latencies)
        ) * 100

        print(f"Latence moyenne : {average:.2f} ms")
        print(f"Latence maximale : {maximum} ms")
        print(f"Latence P95 : {p95} ms")

        print(f"Alertes <= 5000 ms : {compliant}")
        print(f"Alertes > 5000 ms : {over_threshold}")

        print(
            f"Taux de conformité : {compliance_rate:.2f}%"
        )

        if over_threshold == 0:
            print("\nRESULTAT : TOUTES LES ALERTES RESPECTENT LES 5 SECONDES.")
        else:
            print("\nRESULTAT : CERTAINES ALERTES DEPASSENT LES 5 SECONDES.")

    else:
        print("Aucune alerte reçue pendant le test.")

    print("=" * 55)
