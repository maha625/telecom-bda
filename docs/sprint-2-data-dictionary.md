# Sprint 2 - Dictionnaire des données et jobs

Les jobs Spark batch lisent les CDR Parquet dans
`hdfs://namenode:9000/data/raw/cdr`. Les sorties sont des tables Parquet
externes Hive dans la base `telecom`. Les colonnes `year`, `month` et `day`
des tables partitionnées sont des colonnes de partition Hive, non des colonnes
stockées dans les fichiers de données.

## Données d'entrée

| Colonne | Type Hive | Description |
|---|---|---|
| `call_id` | STRING | Identifiant unique du CDR |
| `caller_msisdn` | STRING | Numéro de l'émetteur |
| `callee_msisdn` | STRING | Numéro du destinataire |
| `call_start` | TIMESTAMP | Date et heure de l'événement |
| `duration_sec` | INT | Durée en secondes |
| `cell_id` | STRING | Identifiant de la cellule radio |
| `call_type` | STRING | `VOICE`, `SMS` ou `DATA` |
| `status` | STRING | `SUCCESS`, `FAILED` ou `DROPPED` |
| `data_mb` | DOUBLE | Volume de données en Mo |

La table source `telecom.cdr_raw` est partitionnée par `year INT`,
`month STRING` et `day STRING`.

## Tables analytiques

### `telecom.cdr_daily_kpi`

Emplacement : `/data/processed/cdr_daily_kpi`, partition `year/month/day`.

| Colonne | Type Hive | Signification |
|---|---|---|
| `kpi_date` | DATE | Jour agrégé |
| `total_calls` | BIGINT | Nombre total de CDR |
| `voice_calls`, `sms_count`, `data_sessions` | BIGINT | Volumes par type |
| `failed_calls`, `dropped_calls` | BIGINT | Échecs et appels abandonnés |
| `total_duration_sec` | BIGINT | Durée cumulée |
| `avg_voice_duration_sec` | DOUBLE | Durée moyenne des CDR voix |
| `total_data_mb` | DOUBLE | Volume de données cumulé |
| `revenue_mad` | DOUBLE | Revenu estimé en MAD |
| `active_clients` | BIGINT | Nombre approximatif d'émetteurs distincts |
| `failure_rate`, `drop_rate` | DOUBLE | Taux d'échec et d'abandon, entre 0 et 1 |

### `telecom.cell_performance`

Emplacement : `/data/processed/cell_performance`, partition `year/month/day`.

| Colonne | Type Hive | Signification |
|---|---|---|
| `cell_id` | STRING | Cellule radio |
| `zone_code`, `zone_name` | STRING | Code et libellé de zone |
| `cell_date` | DATE | Jour analysé |
| `total_calls`, `failed_calls`, `dropped_calls` | BIGINT | Volumes journaliers |
| `failure_rate`, `drop_rate` | DOUBLE | Taux d'échec et d'abandon, entre 0 et 1 |
| `peak_calls_per_min` | INT | Maximum d'appels observés sur une minute |
| `avg_duration_sec` | DOUBLE | Durée moyenne des CDR |
| `total_data_mb` | DOUBLE | Volume de données cumulé |
| `status` | STRING | `OVERLOADED`, `DEGRADED` ou `OK` |

Le statut est `OVERLOADED` si le pic dépasse 500 appels/minute, sinon
`DEGRADED` si le taux d'échec dépasse 15 %, et `OK` dans les autres cas.

### `telecom.client_profile`

Emplacement : `/data/processed/client_profile`, sans partition.

| Colonne | Type Hive | Signification |
|---|---|---|
| `msisdn` | STRING | Numéro client émetteur |
| `nb_calls`, `nb_voice`, `nb_sms`, `nb_data` | BIGINT | Volumes par client et type |
| `total_duration_sec` | BIGINT | Durée cumulée |
| `total_data_mb` | DOUBLE | Volume de données cumulé |
| `nb_failed` | BIGINT | CDR dont le statut n'est pas `SUCCESS` |
| `active_days` | BIGINT | Nombre de jours actifs |
| `first_seen`, `last_seen` | DATE | Première et dernière activité |
| `calls_last_7d`, `calls_prev_7d` | BIGINT | Activité dans les deux fenêtres de 7 jours |
| `revenue_mad`, `failure_rate` | DOUBLE | Revenu estimé et taux d'échec |
| `days_since_last_activity`, `tenure_days` | INT | Ancienneté relative à la date de scoring |

### `telecom.top_clients`

Emplacement : `/data/processed/top_clients`, partition `period_end STRING`.

| Colonne | Type Hive | Signification |
|---|---|---|
| `` `rank` `` | INT | Rang par revenu décroissant |
| `msisdn` | STRING | Numéro client émetteur |
| `nb_calls`, `nb_sms`, `total_duration_sec`, `nb_failed` | BIGINT | Volumes du client |
| `total_data_mb`, `revenue_mad` | DOUBLE | Volume data et revenu estimé |
| `period_start` | STRING | Première date de la période analysée |
| `period_end` | STRING | Dernière date, colonne de partition |

### `telecom.churn_predictions`

Emplacement : `/data/processed/churn_predictions`, partition
`scored_date STRING`.

| Colonne | Type Hive | Signification |
|---|---|---|
| `msisdn` | STRING | Numéro client |
| `churn_score` | DOUBLE | Score de risque entre 0 et 1 |
| `risk_level` | STRING | `LOW`, `MEDIUM` ou `HIGH` |
| `churn_flag` | INT | 1 si le score est au moins 0,5, sinon 0 |
| `model_version` | STRING | Version de la règle de scoring |
| `scored_date` | STRING | Date de calcul, colonne de partition |

La baseline `rules_v1` combine l'inactivité (40 %), les échecs (25 %), la
baisse d'activité (20 %) et le faible usage (15 %). Les seuils de risque sont
`LOW < 0,4`, `MEDIUM [0,4; 0,7[` et `HIGH >= 0,7`.

## Jobs Spark

| Fichier | Calcul | Sortie |
|---|---|---|
| `job_cdr_ingestion.py` | Parse les messages Kafka, filtre MSISDN/durée/volume invalides, déduplique `call_id` et ajoute les partitions de date | `/data/raw/cdr` |
| `job_daily_kpi.py` | Agrégats par date et tarifs appliqués aux CDR `SUCCESS` | `cdr_daily_kpi` |
| `job_top_clients.py` | Agrégats par émetteur, top-N ordonné par revenu | `top_clients` (N=100 par défaut) |
| `job_cell_analysis.py` | Agrégation par minute puis par cellule et jour, enrichissement de zone | `cell_performance` |
| `job_churn_scoring.py` | Profil client mis en cache puis calcul du score de churn | `client_profile`, `churn_predictions` |

Les fonctions `compute_*`, `build_*` et `score_churn` sont testées avec de
petits DataFrames Spark locaux. Le lancement sur HDFS/Kafka reste une
vérification d'intégration distincte des tests unitaires.
