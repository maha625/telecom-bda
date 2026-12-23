
import subprocess
import sys


def execute(command, timeout=60):
    """Exécute une commande et retourne son résultat."""
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False
        )

        output = (result.stdout or "") + (result.stderr or "")
        return result.returncode == 0, output.strip()

    except subprocess.TimeoutExpired:
        return False, f"Délai d'attente dépassé ({timeout}s)."

    except FileNotFoundError:
        return False, "Commande introuvable."


def check_container(container):
    """Vérifie si un conteneur Docker fonctionne."""
    success, output = execute([
        "docker", "inspect",
        "--format", "{{.State.Running}}",
        container
    ])

    return success and output.lower() == "true"


def check_kafka():
    """Vérifie les topics Kafka nécessaires."""
    success, output = execute([
        "docker", "exec", "kafka",
        "kafka-topics",
        "--bootstrap-server", "kafka:29092",
        "--list"
    ])

    if not success:
        return False, output

    topics = set(output.splitlines())

    required_topics = {
        "cdr-events",
        "network-alerts"
    }

    missing = required_topics - topics

    if missing:
        return False, f"Topics absents : {sorted(missing)}"

    return True, "Topics CDR et alertes présents."


def check_hdfs():
    """Vérifie l'accessibilité de HDFS."""
    success, output = execute([
        "docker", "exec", "namenode",
        "hdfs", "dfs", "-ls", "/"
    ])

    if not success:
        return False, output

    return True, "HDFS accessible."



def check_hive():
    """
    Vérifie Hive sans déclencher de requêtes analytiques
    susceptibles de lancer des traitements Tez coûteux.
    """

    # Vérification TCP depuis le conteneur Superset.
    success, output = execute([
        "docker", "exec", "superset",
        "python", "-c",
        """
import socket

s = socket.socket()
s.settimeout(5)
result = s.connect_ex(("hive-server", 10000))
s.close()

if result != 0:
    raise RuntimeError("HiveServer2 inaccessible")

print("HiveServer2 accessible sur le port 10000")
"""
    ], timeout=15)

    if not success:
        return False, output

    return True, output + " (vérification réseau uniquement)."

def main():
    print("\n==========================================")
    print(" TELECOM-BDA - VERIFICATION DU PIPELINE")
    print("==========================================\n")

    checks = [
        ("Kafka", lambda: check_container("kafka")),
        ("Spark Master", lambda: check_container("spark-master")),
        ("HDFS Namenode", lambda: check_container("namenode")),
        ("Hive Server", lambda: check_container("hive-server")),
        ("Superset", lambda: check_container("superset")),
        ("Topics Kafka", check_kafka),
        ("HDFS", check_hdfs),
        ("Tables Hive", check_hive),
    ]

    failures = 0

    for name, check in checks:
        try:
            result = check()

            if isinstance(result, tuple):
                success, details = result
            else:
                success = result
                details = ""

        except Exception as error:
            success = False
            details = str(error)

        if success:
            print(f"[OK] {name}")
            if details:
                print(f"     {details}")
        else:
            failures += 1
            print(f"[ECHEC] {name}")
            if details:
                print(f"        {details}")

    print("\n==========================================")

    if failures:
        print(
            f"VERIFICATION E2E : ECHEC ({failures} erreur(s))"
        )
        return 1

    print("VERIFICATION E2E : SUCCES")
    print("Tous les contrôles ont été validés.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
