import uuid
import random
from datetime import datetime

CELLS = [f"CELL_MEK_{i:03d}" for i in range(500)]
ZONE_BY_CELL_PREFIX = {
    "CELL_MEK": "MEKNES",
}


def random_msisdn():
    """Numéro marocain : 06 ou 07 + 8 chiffres."""
    return random.choice(["06", "07"]) + "".join(
        random.choices("0123456789", k=8)
    )


def make_cdr():
    call_type = random.choices(
        ["VOICE", "DATA", "SMS"], [0.6, 0.3, 0.1]
    )[0]

    # Les timeouts sont volontairement simulés pour tester la règle d'alerte.
    status = random.choices(
        ["SUCCESS", "FAILED", "DROPPED", "TIMEOUT"],
        [0.86, 0.08, 0.04, 0.02]
    )[0]

    # Une latence élevée est simulée plus souvent pour les événements TIMEOUT.
    if status == "TIMEOUT":
        latency_ms = random.randint(2000, 8000)
    else:
        latency_ms = random.randint(20, 1800)

    cell_id = random.choice(CELLS)
    cell_prefix = "_".join(cell_id.split("_")[:2])
    zone = ZONE_BY_CELL_PREFIX.get(cell_prefix, "INCONNUE")

    return {
        "call_id": str(uuid.uuid4()),
        "caller_msisdn": random_msisdn(),
        "callee_msisdn": random_msisdn(),
        "call_start": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": 0 if call_type == "SMS" else random.randint(1, 3600),
        "cell_id": cell_id,
        "zone": zone,
        "call_type": call_type,
        "status": status,
        "data_mb": round(random.uniform(0.1, 500), 1)
                   if call_type == "DATA" else 0.0,
        "latency_ms": latency_ms,
    }
