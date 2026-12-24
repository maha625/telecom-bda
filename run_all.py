#!/usr/bin/env python3
"""TelecomBDA : lance toute la plateforme et vérifie que tout fonctionne.

    python run_all.py            # installation complète + vérifications
    python run_all.py --check    # vérifications seules (rapide)
    python run_all.py --tests    # ajoute les tests unitaires (Java + PySpark requis)
    python run_all.py --all      # démarre aussi YARN et Airflow (plus de RAM)

Aucune dépendance Python hors bibliothèque standard. Docker Desktop doit être lancé.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from itertools import islice
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOG = ROOT / "run_all.log"
RESULTS = []
SUBMIT = ["docker", "exec", "spark-master", "/opt/spark/bin/spark-submit",
          "--master", "spark://spark-master:7077", "--conf", "spark.jars.ivy=/tmp/.ivy",
          "--conf", "spark.hadoop.dfs.replication=2"]
KAFKA_PKG = ["--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"]
BEELINE = ["docker", "exec", "hive-server", "beeline", "-u", "jdbc:hive2://localhost:10000"]
TABLES = ["cdr_raw", "cdr_daily_kpi", "cell_performance", "client_profile", "top_clients",
          "churn_predictions", "churn_dataset", "churn_ml_predictions", "churn_model_metrics",
          "network_alerts", "mart_revenue_by_zone", "mart_subscriptions",
          "mart_churn_distribution", "mart_clients_at_risk", "mart_model_metrics", "mart_confusion"]


class StepError(Exception):
    pass


def sh(cmd, check=True, data=None, timeout=3600):
    """Exécute une commande ; la sortie complète va dans run_all.log."""
    try:
        r = subprocess.run(cmd, cwd=ROOT, input=data, capture_output=True, timeout=timeout)
        code = r.returncode
        out = (r.stdout + r.stderr).decode("utf-8", "replace")
    except FileNotFoundError:
        code, out = 127, f"Commande introuvable : {cmd[0]}"
    except subprocess.TimeoutExpired:
        code, out = 124, f"Délai dépassé ({timeout}s)"
    with LOG.open("a", encoding="utf-8") as f:
        f.write(f"\n$ {' '.join(cmd)}\n{out}\n[code {code}]\n")
    if check and code:
        raise StepError("\n".join(out.splitlines()[-15:]))
    return code, out


def wait(label, test, seconds=420, every=10):
    end = time.time() + seconds
    while time.time() < end:
        if test():
            return
        print(f"    attente : {label}...")
        time.sleep(every)
    raise StepError(f"Délai dépassé : {label}")


def record(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    print(f"  [{'OK' if ok else 'ECHEC'}] {name} {detail}")


def compose(*args):
    return sh(["docker", "compose", *args])


def hdfs(*args, check=True):
    return sh(["docker", "exec", "namenode", "hdfs", *args], check=check)


def produce(lines):
    sh(["docker", "exec", "-i", "kafka", "kafka-console-producer",
        "--bootstrap-server", "kafka:29092", "--topic", "cdr-events"],
       data="".join(lines).encode("utf-8"), timeout=600)


def hive_ok():
    return sh(BEELINE + ["-e", "SELECT 1"], check=False, timeout=90)[0] == 0


def ensure_hive():
    # Un conteneur Hive arrêté ne redémarre pas (schéma Derby déjà créé) : on le recrée.
    code, out = sh(["docker", "inspect", "-f", "{{.State.Running}}", "hive-server"], check=False)
    if code == 0 and "false" in out:
        compose("rm", "-sf", "hive-server")
    compose("up", "-d", "hive-server")
    wait("HiveServer2", hive_ok, 420)


# ------------------------------------------------------------------ étapes
def start_services(args):
    services = ["namenode", "datanode1", "datanode2", "zookeeper", "kafka", "postgres"]
    if args.all:
        services += ["resourcemanager", "nodemanager"]
    compose("up", "-d", *services)
    wait("2 DataNodes", lambda: "Live datanodes (2)" in hdfs("dfsadmin", "-report", check=False)[1])
    hdfs("dfsadmin", "-safemode", "wait")
    hdfs("dfs", "-mkdir", "-p", "/data/ml", "/data/models", "/data/processed", "/data/marts",
         "/user/hive/warehouse", "/checkpoints")
    hdfs("dfs", "-chmod", "-R", "777", "/data", "/user", "/checkpoints")


def create_topics(_):
    topics = lambda: sh(["docker", "exec", "kafka", "kafka-topics", "--bootstrap-server",
                         "kafka:29092", "--list"], check=False)
    wait("Kafka", lambda: topics()[0] == 0)
    for t in ("cdr-events", "network-alerts", "billing-events"):
        sh(["docker", "exec", "kafka", "kafka-topics", "--create", "--if-not-exists",
            "--bootstrap-server", "kafka:29092", "--topic", t,
            "--partitions", "3", "--replication-factor", "1"])


def start_spark(_):
    compose("up", "-d", "spark-master", "spark-worker")
    time.sleep(10)
    if sh(["docker", "exec", "spark-master", "python3", "-c", "import numpy"], check=False)[0]:
        sh(["docker", "exec", "-u", "root", "spark-master", "pip3", "install", "numpy"])


def ingest(args):
    if hdfs("dfs", "-test", "-d", "/data/raw/cdr/year=2026", check=False)[0]:
        with (ROOT / "cdr_history.json").open(encoding="utf-8") as f:
            produce(islice(f, args.cdr))
    sh(SUBMIT + KAFKA_PKG + ["/opt/jobs/job_cdr_ingestion.py"])


def batch(_):
    for job in ("job_daily_kpi", "job_top_clients", "job_cell_analysis", "job_churn_scoring"):
        print(f"    {job}")
        sh(SUBMIT + [f"/opt/jobs/{job}.py"])


def machine_learning(args):
    if hdfs("dfs", "-test", "-d", "/data/models/churn_model_v1", check=False)[0] == 0 \
            and hdfs("dfs", "-test", "-d", "/data/ml/churn_dataset", check=False)[0] == 0 \
            and not args.retrain:
        print("    modèle déjà présent (--retrain pour réentraîner)")
    else:
        sh(SUBMIT + ["/opt/ml/job_generate_churn_dataset.py", "--rows", str(args.clients)])
        sh(SUBMIT + ["/opt/ml/job_train_churn_model.py", "--quick"])
    sh(SUBMIT + ["/opt/ml/job_score_churn_ml.py"])


def streaming(_):
    """Fait tourner le job Spark Streaming 3 minutes en lui envoyant des CDR récents."""
    sys.path.insert(0, str(ROOT / "simulator"))
    from cdr_generator import make_cdr
    cmd = ["docker", "exec", "spark-master", "timeout", "180", *SUBMIT[3:], *KAFKA_PKG,
           "--total-executor-cores", "2", "/opt/streaming/cdr_stream.py"]
    with LOG.open("a", encoding="utf-8") as log:
        job = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        while job.poll() is None:
            time.sleep(15)
            produce(json.dumps({**make_cdr(), "sent_at_ms": int(time.time() * 1000)}) + "\n"
                    for _ in range(500))
    if job.returncode not in (0, 124, 143):
        raise StepError(f"Le job streaming s'est arrêté (code {job.returncode}), voir run_all.log")


def marts(_):
    sh(SUBMIT + ["/opt/jobs/job_dashboard_marts.py"])


def hive_tables(_):
    ensure_hive()
    sh(["docker", "cp", "hive/create_tables.hql", "hive-server:/tmp/create_tables.hql"])
    sh(BEELINE + ["-f", "/tmp/create_tables.hql"])


def superset_health():
    try:
        with urllib.request.urlopen("http://localhost:8089/health", timeout=5) as r:
            return r.status == 200
    except OSError:
        return False


def superset(_):
    # Un conteneur "superset" créé à la main est renommé (pas supprimé).
    code, out = sh(["docker", "inspect", "-f",
                    '{{ index .Config.Labels "com.docker.compose.service" }}', "superset"], check=False)
    if code == 0 and out.strip() != "superset":
        old = f"superset_ancien_{int(time.time())}"
        sh(["docker", "rename", "superset", old])
        sh(["docker", "stop", old])
        print(f"    ancien conteneur Superset conservé sous le nom {old}")
    wait("PostgreSQL", lambda: sh(["docker", "exec", "airflow-postgres", "pg_isready",
                                   "-U", "airflow"], check=False)[0] == 0, 120, 5)
    _, out = sh(["docker", "exec", "airflow-postgres", "psql", "-U", "airflow", "-d", "airflow",
                 "-tAc", "SELECT 1 FROM pg_database WHERE datname='superset'"])
    if out.strip() != "1":
        sh(["docker", "exec", "airflow-postgres", "createdb", "-U", "airflow", "superset"])
    compose("up", "-d", "--build", "superset")
    wait("Superset", superset_health, 600)
    ensure_hive()
    sh(["docker", "cp", "superset/create_dashboards.py", "superset:/tmp/create_dashboards.py"])
    # Connexion Hive enregistrée par la CLI : l'API échoue avec "Database could not be created".
    sh(["docker", "exec", "superset", "superset", "set-database-uri",
        "-d", "TelecomBDA Hive", "-u", "hive://hive@hive-server:10000/telecom"])
    code, out = sh(["docker", "exec", "superset", "python", "/tmp/create_dashboards.py"], check=False)
    for line in out.splitlines():
        if line.startswith(("[OK]", "[VIDE]", "[ECHEC]")):
            print("    " + line)
    if code:
        sh(["docker", "logs", "--tail", "150", "superset"], check=False)  # copié dans run_all.log
        raise StepError("\n".join(out.splitlines()[-10:]))
    (ROOT / "superset" / "exports").mkdir(exist_ok=True)
    sh(["docker", "cp", "superset:/tmp/dashboards_p2.zip",
        "superset/exports/dashboards_commercial_ml.zip"])



# ------------------------------------------------------------------ vérifications
def verify(args):
    print("\n=== Vérifications ===")
    for c in ("namenode", "datanode1", "datanode2", "kafka", "spark-master", "spark-worker",
              "hive-server", "superset"):
        _, out = sh(["docker", "inspect", "-f", "{{.State.Running}}", c], check=False)
        record(f"conteneur {c}", out.strip() == "true")
    record("2 DataNodes actifs", "Live datanodes (2)" in hdfs("dfsadmin", "-report", check=False)[1])
    _, out = sh(["docker", "exec", "kafka", "kafka-topics", "--bootstrap-server", "kafka:29092",
                 "--list"], check=False)
    record("topics Kafka", {"cdr-events", "network-alerts", "billing-events"} <= set(out.split()))
    record("modèle dans HDFS",
           hdfs("dfs", "-test", "-d", "/data/models/churn_model_v1", check=False)[0] == 0)
    try:
        ensure_hive()
    except StepError as exc:
        record("HiveServer2", False, str(exc)[-200:])
    for t in TABLES:
        code, out = sh(BEELINE + ["--silent=true", "--showHeader=false", "--outputformat=tsv2",
                                  "-e", f"SELECT COUNT(*) FROM telecom.{t}"], check=False, timeout=600)
        numbers = [x.strip() for x in out.splitlines() if x.strip().isdigit()]
        n = int(numbers[-1]) if numbers and code == 0 else 0
        record(f"table {t}", n > 0, f"({n} lignes)")
    record("Superset http://localhost:8089", superset_health())
    if args.tests:
        code, out = sh([sys.executable, "-m", "pytest", "-q", "--ignore=tests/test_e2e.py"], check=False)
        record("tests unitaires", code == 0, out.strip().splitlines()[-1] if out.strip() else "")


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    p = argparse.ArgumentParser(description="Lance et vérifie TelecomBDA")
    p.add_argument("--check", action="store_true", help="vérifications seules")
    p.add_argument("--tests", action="store_true", help="lance aussi pytest sur la machine hôte")
    p.add_argument("--all", action="store_true", help="démarre aussi YARN et Airflow")
    p.add_argument("--retrain", action="store_true", help="réentraîne le modèle")
    p.add_argument("--cdr", type=int, default=50_000, help="CDR historiques à charger")
    p.add_argument("--clients", type=int, default=20_000, help="clients du dataset churn")
    p.add_argument("--superset", action="store_true", help="reprend à l'étape des dashboards")
    args = p.parse_args()
    LOG.write_text("", encoding="utf-8")

    if sh(["docker", "info"], check=False, timeout=60)[0]:
        print("Docker est inaccessible : lancez Docker Desktop puis recommencez.")
        return 2

    steps = [("Services de base", start_services), ("Topics Kafka", create_topics),
             ("Spark", start_spark), ("Ingestion Kafka -> HDFS", ingest), ("Jobs batch", batch),
             ("Machine Learning", machine_learning), ("Streaming (3 min)", streaming),
             ("Marts des dashboards", marts), ("Tables Hive", hive_tables),
             ("Dashboards Superset", superset)]
    if args.all:
        steps.append(("Airflow", lambda _: compose("up", "-d", "--build", "airflow")))
    if args.superset:
        steps = [("Dashboards Superset", superset)]
    if not args.check:
        for i, (name, step) in enumerate(steps, 1):
            print(f"\n=== {i}/{len(steps)} {name} ===")
            start = time.time()
            try:
                step(args)
                record(name, True, f"({time.time() - start:.0f} s)")
            except StepError as exc:
                record(name, False)
                print(f"\n{exc}\n\nArrêt. Détails complets : {LOG.name}")
                return 1

    verify(args)
    failed = [r for r in RESULTS if not r[1]]
    summary = "\n".join(f"[{'OK' if ok else 'ECHEC'}] {n} {d}" for n, ok, d in RESULTS)
    verdict = "TOUT FONCTIONNE" if not failed else f"{len(failed)} CONTROLE(S) EN ECHEC"
    (ROOT / "rapport_verification.txt").write_text(
        f"{time.strftime('%Y-%m-%d %H:%M')}\n{summary}\n\n{verdict}\n", encoding="utf-8")
    print(f"\n{verdict} (voir rapport_verification.txt)")
    if not failed:
        print("Superset : http://localhost:8089 (admin / admin) - HDFS : http://localhost:9870")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
