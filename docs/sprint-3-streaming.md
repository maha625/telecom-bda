# Sprint 3 — Module de streaming temps réel

## Objectif
Consommer les événements CDR depuis Kafka avec Spark Structured Streaming,
détecter quatre catégories d'anomalies réseau et publier les alertes dans
le topic Kafka `network-alerts`.

## Architecture
`simulator/cdr_producer.py` -> Kafka `cdr-events` -> Spark Structured Streaming
-> règles d'anomalies -> Kafka `network-alerts`.

Le job `spark/jobs/job_cdr_ingestion.py` reste séparé et conserve son rôle
d'ingestion vers HDFS.

## Règles implémentées
- CELL_OVERLOAD : plus de 500 appels par cellule sur une fenêtre d'une minute.
- HIGH_FAILURE_RATE : taux FAILED strictement supérieur à 15 % sur cinq minutes.
- DATA_SPIKE : consommation strictement supérieure à 1 000 000 MB par zone sur une heure.
- LATENCY_OR_TIMEOUT : statut TIMEOUT ou latence strictement supérieure à 2 000 ms.

Le seuil de 2 000 ms est une hypothèse technique de simulation, car le cahier
des charges demande la détection de latence/timeout sans donner de seuil numérique.

## Fenêtres et latence
Les fenêtres sont calculées en event-time. Les fenêtres glissantes sont :
- surcharge : 1 minute, glissement de 30 secondes ;
- échecs : 5 minutes, glissement de 1 minute ;
- DATA : 1 heure, glissement de 5 minutes.

Le watermark est de 2 minutes et le trigger de micro-batch est de 1 seconde.
Le trigger ne garantit pas à lui seul une latence de bout en bout inférieure
à 5 secondes : celle-ci doit être mesurée pendant les tests.

## Lancement
Voir les commandes de lancement dans le README principal.
