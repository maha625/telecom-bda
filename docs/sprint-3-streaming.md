
# Sprint 3 — Module de streaming temps réel

## 1. Objectif

Le module de streaming temps réel a pour objectif de consommer les événements CDR depuis Kafka à l'aide de Spark Structured Streaming, de détecter quatre catégories d'anomalies réseau et de publier les alertes générées dans le topic Kafka `network-alerts`.

Ce module fonctionne indépendamment du job batch `spark/jobs/job_cdr_ingestion.py`, qui conserve son rôle d'ingestion des données vers HDFS.

## 2. Architecture du pipeline

Le pipeline repose sur l'architecture suivante :

```text
simulator/cdr_producer.py
          |
          v
    Kafka : cdr-events
          |
          v
 Spark Structured Streaming
          |
          v
  Analyse et agrégation
          |
          v
   Règles de détection
          |
          v
    Kafka : network-alerts
```

Le producteur publie les événements CDR dans Kafka. Spark Structured Streaming les consomme en continu, applique les règles de détection et transmet les alertes au topic dédié.

## 3. Règles de détection des anomalies

Quatre catégories d'anomalies réseau sont prises en charge.

### 3.1 CELL_OVERLOAD — Surcharge d'une cellule

Une alerte est générée lorsqu'une cellule réseau dépasse 500 appels pendant une fenêtre d'une minute.

- Indicateur : nombre d'appels par cellule.
- Seuil : strictement supérieur à 500 appels.
- Fenêtre : 1 minute.
- Glissement : 30 secondes.

### 3.2 HIGH_FAILURE_RATE — Taux d'échec élevé

Une alerte est générée lorsque le taux d'appels échoués dépasse 15 % sur une fenêtre de cinq minutes.

Le taux est calculé selon la formule :

\[
Taux_{échec} =
\frac{Nombre\ de\ FAILED}{Nombre\ total\ d'appels}
\times 100
\]

- Indicateur : pourcentage d'appels FAILED.
- Seuil : strictement supérieur à 15 %.
- Fenêtre : 5 minutes.
- Glissement : 1 minute.

### 3.3 DATA_SPIKE — Pic de consommation DATA

Une alerte est générée lorsqu'une zone dépasse une consommation totale de 1 000 000 MB pendant une heure.

- Indicateur : somme de `data_mb` par zone.
- Seuil : strictement supérieur à 1 000 000 MB.
- Fenêtre : 1 heure.
- Glissement : 5 minutes.

Le seuil correspond à 1 TB selon la convention décimale.

### 3.4 LATENCY_OR_TIMEOUT — Latence élevée ou timeout

Une alerte est générée lorsqu'un événement présente l'une des conditions suivantes :

- Son statut est `TIMEOUT`.
- Sa latence est strictement supérieure à 2 000 ms.

Le seuil de 2 000 ms constitue une hypothèse technique de simulation, le cahier des charges ne spécifiant pas de seuil numérique.

## 4. Gestion du temps et des fenêtres

Les agrégations utilisent le mécanisme Event Time de Spark Structured Streaming.

Les fenêtres glissantes permettent de recalculer régulièrement les indicateurs sur des intervalles temporels qui se chevauchent.

| Anomalie | Durée de fenêtre | Glissement |
|---|---:|---:|
| CELL_OVERLOAD | 1 minute | 30 secondes |
| HIGH_FAILURE_RATE | 5 minutes | 1 minute |
| DATA_SPIKE | 1 heure | 5 minutes |

### Watermark

Un watermark de deux minutes est configuré afin de gérer les événements arrivant en retard.

Il permet à Spark de déterminer jusqu'à quel retard les événements peuvent contribuer aux agrégations temporelles avant que les anciennes fenêtres puissent être nettoyées.

### Trigger

Le traitement utilise un trigger de micro-batch d'une seconde.

Cette valeur définit la fréquence souhaitée de déclenchement des micro-batches. Elle ne garantit pas une latence de bout en bout inférieure à cinq secondes.

## 5. Format des alertes

Les alertes sont publiées dans le topic Kafka `network-alerts`.

Exemple de message :

```json
{
  "call_id": "example-call-id",
  "cell_id": "CELL_MEK_242",
  "zone": "MEKNES",
  "status": "TIMEOUT",
  "latency_ms": 7735,
  "threshold": 2000,
  "message": "Timeout ou latence réseau élevée.",
  "alert_type": "LATENCY_OR_TIMEOUT"
}
```

Les messages permettent d'identifier l'événement concerné, la cellule, la zone, le type d'anomalie et les informations nécessaires à l'analyse.

## 6. Tests et validation

Les tests du module doivent couvrir les quatre règles de détection :

- Vérification du seuil de surcharge des cellules.
- Vérification du calcul du taux d'échec.
- Vérification du seuil de consommation DATA.
- Vérification de la détection des latences élevées et des TIMEOUT.

Des tests complémentaires permettent de vérifier le fonctionnement des traitements temporels et la publication des alertes dans Kafka.

La latence de bout en bout doit également être mesurée entre la production de l'événement et sa réception dans le topic `network-alerts`.

L'objectif fixé est de maintenir une latence de bout en bout inférieure ou égale à cinq secondes (5 000 ms).

Les résultats mesurés doivent être consignés dans cette documentation.

### 6.1 Test de la latence de bout en bout (E2E)

Un test complémentaire permet de mesurer le délai entre la génération d'un CDR et la réception de l'alerte correspondante.

Le producteur ajoute un timestamp `sent_at_ms` au CDR avant sa publication dans Kafka. Le consommateur récupère ce timestamp et calcule le délai de bout en bout selon la formule :

\[
Latence_{E2E} = received\_at\_ms - sent\_at\_ms
\]

La condition de validation est :

\[
Latence_{E2E} \leq 5000 \text{ ms}
\]

#### Commandes d'exécution

Installer la dépendance Python :

```bash
pip install kafka-python
```

Démarrer Kafka :

```bash
docker compose up -d zookeeper kafka
```

Lancer les trois composants dans trois terminaux distincts, dans l'ordre suivant.

**Terminal 1 — Consommateur de mesure :**

```bash
python simulator/measure_alert_latency.py 150
```

**Terminal 2 — Traitement des CDR et publication des alertes :**

```bash
python simulator/python_stream_processor.py
```

**Terminal 3 — Générateur de CDR :**

```bash
python simulator/cdr_producer.py 120
```

#### Indicateurs mesurés

Le test calcule les indicateurs suivants :

- Nombre total d'alertes reçues.
- Nombre d'alertes avec timestamp manquant.
- Nombre d'alertes mesurables.
- Latence E2E moyenne.
- Latence E2E maximale.
- Latence au 95e percentile (P95).
- Nombre d'alertes respectant le seuil de 5 secondes.
- Taux de conformité.

#### Résultat du test

Lors de l'exécution, les résultats obtenus étaient les suivants :

| Indicateur | Résultat |
|---|---:|
| Alertes reçues | 1 520 |
| Alertes avec timestamp manquant | 1 256 |
| Alertes mesurables | 264 |
| Latence moyenne | 23,09 ms |
| Latence maximale | 190 ms |
| Latence P95 | 44 ms |
| Alertes mesurables respectant 5 s | 264 / 264 |
| Alertes mesurables dépassant 5 s | 0 |
| Taux de conformité des alertes mesurables | 100 % |

**Interprétation :**

Les 264 alertes disposant du timestamp `sent_at_ms` ont toutes respecté le seuil de 5 secondes. La latence maximale mesurée était de 190 ms.

Cependant, 1 256 alertes ne contenaient pas le timestamp nécessaire au calcul. Le taux de conformité de 100 % concerne donc uniquement les 264 alertes mesurables et ne permet pas de conclure sur l'ensemble des alertes reçues.

**Remarque :** ce test complémentaire utilise un traitement Python pour vérifier la chaîne Kafka et mesurer la latence E2E. Il ne constitue pas une mesure de performance du job Spark Structured Streaming lui-même.

## 7. Lancement du pipeline

Les commandes de démarrage de l'environnement Docker, du producteur Kafka et du job Spark Structured Streaming sont détaillées dans le README principal du projet.

Le topic `network-alerts` peut être consulté avec un consommateur Kafka afin de vérifier la réception des alertes générées.

## 8. Remarques techniques

- Le job Streaming est indépendant du job d'ingestion Batch vers HDFS.
- Le seuil de latence de 2 000 ms est une hypothèse de simulation.
- Le trigger d'une seconde ne constitue pas une garantie de latence de bout en bout.
- Le test Python complémentaire ne remplace pas le test du véritable pipeline Spark.
- Les résultats des tests et les mesures de performance doivent être actualisés après chaque modification du pipeline.
