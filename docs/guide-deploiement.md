# Guide de déploiement

## Prérequis
- Docker Desktop (Compose V2), au moins 8 Go de RAM alloués, 20 Go libres
- Python 3.9 ou plus récent (aucun paquet à installer pour `run_all.py`)
- Accès internet au premier lancement (images, connecteur Kafka, numpy)

## Lancer et vérifier
Depuis la racine du projet :

| Système | Commande |
|---|---|
| Windows | `run_all.bat` ou `python run_all.py` |
| Linux / macOS | `bash run_all.sh` |

Options : `--check` (contrôles seuls), `--tests` (pytest sur l’hôte, Java et PySpark requis),
`--all` (YARN et Airflow en plus), `--retrain`, `--cdr N`, `--clients N`.

Le résultat est écrit dans `rapport_verification.txt`, les détails dans `run_all.log`.

## Interfaces
| Service | Adresse |
|---|---|
| Superset (admin / admin) | http://localhost:8089 |
| HDFS | http://localhost:9870 |
| Spark | http://localhost:8080 |
| Airflow (avec `--all`) | http://localhost:8081 |

## Dashboards
`run_all.py` crée les dashboards Commercial et ML puis les réexporte dans
`superset/exports/dashboards_commercial_ml.zip` (import manuel : Dashboards > Import).
Les dashboards Réseau et Alertes (Personne 1) ne sont pas exportés dans le dépôt : ils n’existent que
dans la base Superset où ils ont été créés.

Un conteneur `superset` lancé à la main est renommé `superset_ancien_…` et arrêté, pas supprimé.

## Arrêt
`docker compose down` conserve les données ; `docker compose down -v` les efface.
