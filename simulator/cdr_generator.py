import uuid
import random
from datetime import datetime

CELLS = [f"CELL_MEK_{i:03d}" for i in range(500)]


def random_msisdn():
    """Numéro marocain : 06 ou 07 + 8 chiffres."""
    return random.choice(["06", "07"]) + "".join(random.choices("0123456789", k=8))


def make_cdr():
    call_type = random.choices(["VOICE", "DATA", "SMS"], [0.6, 0.3, 0.1])[0]
    return {
        "call_id": str(uuid.uuid4()),
        "caller_msisdn": random_msisdn(),
        "callee_msisdn": random_msisdn(),
        "call_start": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": 0 if call_type == "SMS" else random.randint(1, 3600),
        "cell_id": random.choice(CELLS),
        "call_type": call_type,
        "status": random.choices(["SUCCESS", "FAILED", "DROPPED"], [0.88, 0.08, 0.04])[0],
        "data_mb": round(random.uniform(0.1, 500), 1) if call_type == "DATA" else 0.0,
    }