# Sprint 3 — Module Machine Learning distribué (Spark MLlib)

Responsable : Personne 2 · Livrable du Sprint 3 (semaines 9 à 12) : préparation du dataset client, pipeline MLlib, comparaison de quatre classifieurs par validation croisée stratifiée 5-fold, validation des critères de performance, sauvegarde du modèle dans HDFS, notebook Jupyter traçable et rapport de métriques.

## 1. Objectif et périmètre

Prédire quels clients de TelecomMa risquent de résilier (*churn*) afin d'alimenter le Dashboard ML du Sprint 4 (distribution des scores, clients à risque, performance du modèle).

| Exigence du cahier des charges | Réalisation | Fichier |
|---|---|---|
| Feature engineering : volume d'appels mensuel, consommation DATA, réclamations, ancienneté, type de contrat ; imputation, encodage, normalisation | Stages `SQLTransformer`, `Imputer`, `StringIndexer`, `OneHotEncoder`, `StandardScaler` | `spark/ml/churn_features.py` |
| Pipeline `StringIndexer → VectorAssembler → Scaler → classifieurs` | `build_pipeline(classifier)` | `spark/ml/churn_features.py` |
| Comparer Logistic Regression, Random Forest, GBT, Decision Tree | `candidate_models()` | `spark/ml/churn_training.py` |
| Validation croisée stratifiée 5-fold | `add_stratified_folds()` + `CrossValidator(foldCol=...)` | `spark/ml/churn_training.py` |
| AUC-ROC ≥ 0,80 · Précision ≥ 75 % · Rappel ≥ 70 % | `check_criteria()`, résultat dans le rapport et la table Hive | `spark/ml/churn_training.py` |
| Sauvegarde dans `/data/models/churn_model_v1/` | `PipelineModel.write().overwrite().save()` | `spark/ml/job_train_churn_model.py` |
| Notebook Jupyter traçable | Notebook exécuté, sorties conservées | `notebooks/churn_model_training.ipynb` |
| Rapport de métriques | JSON + Markdown générés à chaque entraînement | `docs/ml/metrics_report.{json,md}` |

## 2. Les données : un dataset synthétique

Les CDR du simulateur ne permettent pas d'entraîner un modèle de churn : ils n'ont ni réclamations, ni type de contrat, ni étiquette de départ, et les numéros sont tirés au hasard (un même client n'apparaît presque jamais deux fois, `client_profile` n'a donc pas d'historique exploitable).

Le module génère donc, avec Spark et une graine fixe, une base clients de type CRM (`spark/ml/churn_dataset.py`). L'étiquette `churn` est déduite d'un score de risque qui combine des facteurs métier plausibles et un bruit aléatoire.

| Colonne | Type | Description |
|---|---|---|
| `msisdn` | STRING | Numéro client (unique) |
| `contract_type` | STRING | `PREPAID` (55 %), `POSTPAID` (35 %), `BUSINESS` (10 %) |
| `tenure_months` | INT | Ancienneté en mois (1 à 120) |
| `monthly_calls` | INT | Nombre d'appels mensuels |
| `monthly_data_mb` | DOUBLE | Consommation DATA mensuelle en Mo |
| `nb_complaints` | INT | Nombre de réclamations |
| `churn` | INT | 1 = client parti, 0 = conservé (cible) |

Facteurs qui augmentent le risque dans le générateur : réclamations (avec une interaction pour les clients prépayés), faible usage voix et DATA, faible ancienneté (un surcroît de risque pour moins de 3 mois), contrat prépayé. Les contrats Business et postpayés réduisent le risque.

Les colonnes `contract_type`, `tenure_months`, `monthly_calls`, `monthly_data_mb` et `nb_complaints` reçoivent environ 3 % de valeurs manquantes **après** le calcul de l'étiquette, pour exercer l'imputation.

### Limites à connaître

- **Les métriques mesurent la chaîne MLlib, pas le métier.** Elles dépendent du générateur. Le paramètre `--noise` règle la difficulté du problème. Mesures effectuées pendant le développement (mode rapide) :

  | Bruit | AUC test | Précision | Rappel | Critères |
  |---|---|---|---|---|
  | 1,0 (difficile) | 0,891 | 72,3 % | 61,4 % | Précision et rappel non atteints |
  | **0,5 (défaut)** | 0,946 | 79,6 % | 74,9 % | Atteints |

  Le bruit par défaut est de 0,5 pour que le problème soit apprenable au niveau visé par le cahier des charges. Ce choix est un paramètre du jeu de données, pas un résultat du modèle : sur des données réelles, il faudra mesurer à nouveau.
- Le taux de churn est fixé à 22 % (via un quantile du score de risque) ; le taux observé du contrat Business est très faible (moins de 1 %) par construction.

## 3. Feature engineering

Toutes les transformations sont des stages du `Pipeline` : elles sont ajustées sur les seules données d'entraînement de chaque fold (aucune fuite de données) et sauvegardées avec le modèle. Le scoring applique donc exactement les mêmes transformations.

| Étape | Stage MLlib | Rôle |
|---|---|---|
| 1 | `SQLTransformer` | Conversion en double ; contrat manquant remplacé par `UNKNOWN` |
| 2 | `Imputer(strategy="median")` | Imputation des numériques manquants par la médiane |
| 3 | `SQLTransformer` | Variables dérivées (voir ci-dessous) |
| 4 | `StringIndexer(handleInvalid="keep")` | Indexation du contrat ; un contrat inconnu au scoring va dans la modalité `__unknown` |
| 5 | `OneHotEncoder(dropLast=False)` | Encodage one-hot du contrat |
| 6 | `VectorAssembler` | Vecteur `features_raw` (7 numériques + 5 colonnes de contrat) |
| 7 | `StandardScaler(withStd=True)` | Normalisation → `features` |
| 8 | Classifieur | `LogisticRegression`, `DecisionTree`, `RandomForest` ou `GBT` |

Variables dérivées : `complaints_per_year` (réclamations ramenées à l'année d'ancienneté), `data_mb_per_call` (DATA par appel), `log_monthly_data_mb` (log de la consommation DATA, très asymétrique).

## 4. Validation croisée stratifiée

Le churn est la classe minoritaire (≈ 22 %). `CrossValidator` de MLlib découpe au hasard, sans respecter les classes. Pour obtenir une vraie validation stratifiée, `add_stratified_folds()` numérote les lignes **classe par classe** (`row_number() OVER (PARTITION BY label ORDER BY rand(seed)) % 5`) dans une colonne `fold`, que `CrossValidator(foldCol="fold")` utilise comme découpage. Chaque fold garde la proportion de churn (vérifié par test et dans le notebook : 22,1 % à ±0,1 point près).

Le jeu de test (20 %) est découpé en amont, de façon stratifiée exacte (`percent_rank` par classe). Il n'intervient jamais dans le choix du modèle : le meilleur modèle est celui qui a le plus fort **AUC-ROC moyen en validation croisée**. Les métriques de test servent uniquement à vérifier les critères.

Limite : les fenêtres `PARTITION BY label` regroupent chaque classe dans une seule tâche. C'est sans problème jusqu'à quelques millions de lignes ; au-delà, un échantillonnage stratifié distribué serait préférable.

## 5. Modèles et hyperparamètres

| Modèle | Grille complète | Mode `--quick` |
|---|---|---|
| LogisticRegression | `regParam` ∈ {0,001 ; 0,01 ; 0,1} × `elasticNetParam` ∈ {0 ; 0,5} (6) | `regParam=0,01` |
| DecisionTree | `maxDepth` ∈ {4 ; 6 ; 8} (3) | `maxDepth=5` |
| RandomForest | `numTrees` ∈ {30 ; 60} × `maxDepth` ∈ {6 ; 8} (4) | `numTrees=20`, `maxDepth=5` |
| GBT | `maxIter=30` × `maxDepth` ∈ {3 ; 5} (2) | `maxIter=15`, `maxDepth=3` |

Au total, 15 configurations × 5 folds + le réentraînement final de chaque modèle. Le mode `--quick` réduit chaque grille à un point : il sert aux démonstrations et aux tests.

## 6. Métriques et pièges évités

Les métriques portent sur la classe positive (churn = 1) : AUC-ROC, précision, rappel, F1, accuracy et matrice de confusion, au seuil de décision 0,5.

**Piège corrigé pendant le développement.** Pour `DecisionTree`, la colonne `rawPrediction` de MLlib contient les effectifs bruts de la feuille et non des scores normalisés. Calculer l'AUC dessus donnait une valeur **inférieure à 0,5** (0,39 observé) et aurait faussé la sélection du modèle. `auc_evaluator()` calcule donc l'AUC sur la colonne `probability`, correcte pour les quatre modèles. Un test vérifie que l'AUC de test reste supérieure à 0,5.

## 7. Sorties : HDFS et Hive

| Contenu | Chemin HDFS | Table Hive |
|---|---|---|
| Dataset client | `/data/ml/churn_dataset` | `telecom.churn_dataset` |
| Meilleur modèle (PipelineModel) | `/data/models/churn_model_v1/` | — |
| Métriques de chaque entraînement | `/data/ml/churn_model_metrics` (append) | `telecom.churn_model_metrics` |
| Scores des clients | `/data/processed/churn_predictions_ml/scored_date=YYYY-MM-DD` | `telecom.churn_ml_predictions` |

Les trois tables sont créées par `hive/create_tables.hql` (instructions `IF NOT EXISTS`, rejouables sans risque).

**Pourquoi une table `churn_ml_predictions` distincte de `churn_predictions` ?** Les deux jobs de scoring (règles du Sprint 2, MLlib du Sprint 3) écrivent par `scored_date` en mode d'écrasement dynamique : s'ils partageaient la table, chaque exécution effacerait les scores de l'autre pour la même date. De plus, les numéros du simulateur CDR et ceux du dataset client sont deux univers différents. Le schéma est identique (`msisdn, churn_score, risk_level, churn_flag, model_version`, partition `scored_date`), ce qui permet de les comparer côte à côte dans Superset au Sprint 4. Les niveaux de risque reprennent les seuils du Sprint 2 : `HIGH` ≥ 0,7 ; `MEDIUM` ≥ 0,4 ; sinon `LOW` ; `churn_flag = 1` si le score ≥ 0,5.

`model_version` identifie le classifieur retenu, par exemple `mllib_gbt_v1`.

### Schéma de `churn_model_metrics`

Une ligne par modèle comparé et par entraînement (`run_id` et `trained_at` identiques pour un même entraînement) : `model_name`, `is_best`, `cv_auc_roc`, `test_auc_roc`, `test_accuracy`, `test_precision`, `test_recall`, `test_f1`, `tp`, `fp`, `fn`, `tn`, `meets_criteria`, `best_params` (JSON), `train_rows`, `test_rows`, `train_seconds`. Cette table historisée alimentera la vue « performance du modèle » du Dashboard ML.

Requêtes d'analyse prêtes à l'emploi : fin de `hive/analytics_queries.hql` (comparaison des modèles, évolution des performances, distribution des risques, 20 clients les plus à risque, churn par contrat).

## 8. Jobs, lancement et orchestration

| Job | Rôle |
|---|---|
| `spark/ml/job_generate_churn_dataset.py` | Génère et écrit le dataset (`--rows`, `--seed`, `--noise`, `--churn-rate`, `--missing-rate`) |
| `spark/ml/job_train_churn_model.py` | Compare les modèles, sauvegarde le meilleur, écrit les métriques et le rapport (`--quick`, `--folds`, `--parallelism`) |
| `spark/ml/job_score_churn_ml.py` | Score les clients avec le modèle sauvegardé (`--date`, `--threshold`) |

Lancement complet (dataset, entraînement, scoring, réparation des partitions Hive) :

```bash
bash spark/run_ml.sh            # 50 000 clients, grilles complètes
bash spark/run_ml.sh 20000 --quick
```

Le conteneur `spark-master` monte `spark/ml` sur `/opt/ml` et `docs/ml` sur `/opt/reports` (rapport de métriques écrit directement dans le dépôt). Après une mise à jour du projet, recréer le conteneur pour prendre en compte ces volumes : `docker compose up -d spark-master`.

**Prérequis : numpy dans le conteneur Spark.** PySpark MLlib en a besoin. Si `run_ml.sh` signale son absence :

```bash
docker exec -u root spark-master pip3 install numpy
```

L'installation disparaît si le conteneur est recréé : la refaire dans ce cas.

**Orchestration Airflow.** Le DAG `monthly_churn_ml` (`airflow/dags/monthly_churn_ml.py`, le 1er de chaque mois à 3 h) enchaîne `generate_dataset → train_model → score_clients → repair_hive_partitions`. Il suppose que les tables Hive ont été créées au préalable.

## 9. Notebook Jupyter

`notebooks/churn_model_training.ipynb` déroule la chaîne en neuf étapes (génération, qualité des données, folds stratifiés, pipeline, comparaison, critères, ROC et importance des variables, sauvegarde et rechargement, synthèse). Il est fourni **exécuté**, sorties et graphiques inclus. Il s'exécute en local (Spark `local[2]`, données dans `data_local/`, ignoré par git) et régénère `docs/ml/metrics_report.*`. Les paramètres `ROWS` et `QUICK` de la première cellule règlent la taille et la durée.

## 10. Tests

`tests/test_ml_churn.py` (29 tests) couvre :

- les métriques, les critères du cahier des charges et la sélection du modèle (sur la validation croisée et non sur le test) ;
- le dataset : schéma, unicité des numéros, taux de churn cible, valeurs manquantes, reproductibilité, paramètres invalides ;
- le pipeline : imputation, contrat manquant ou jamais vu, variables dérivées ;
- le découpage et les folds stratifiés (proportions de churn égales) ;
- le chaînage réel des trois jobs (`main`) : dataset → entraînement → sauvegarde et rechargement du modèle → scoring, schéma de la table de métriques, rapports JSON et Markdown, probabilités dans [0, 1], partition `scored_date` ;
- les cas d'erreur (une seule classe, trop peu de positifs) et le câblage du DAG Airflow (exécuté avec un faux module `airflow`).

Les modules ML sont ajoutés à la couverture de `pytest.ini` (seuil global de 70 % conservé). Sur la machine de développement : 53 tests passent, couverture totale de 97,9 %.

## 11. Résultats mesurés

Le rapport `docs/ml/metrics_report.md` présent dans le dépôt provient de l'exécution du notebook en **mode rapide** (6 000 clients, `local[2]` sur une machine à un cœur, bruit 0,5). Il illustre le format et valide la chaîne ; il ne remplace pas l'entraînement complet sur le cluster (`bash spark/run_ml.sh`), qui réécrit ce fichier.

Dans cette exécution, tous les modèles dépassent 0,87 d'AUC-ROC en test et le modèle retenu atteint les trois critères (voir le rapport pour les valeurs exactes). Les écarts de AUC entre LogisticRegression, RandomForest et GBT sont faibles en mode rapide : le classement peut changer avec les grilles complètes ou d'autres graines.

## 12. Ce qui n'a pas été vérifié

Le développement et les tests ont eu lieu en Spark local (PySpark 3.5.3). Les points suivants sont écrits mais **n'ont pas été exécutés** sur la pile Docker :

- les jobs sur le cluster `spark-master` / HDFS (chemins `hdfs://namenode:9000/...`) ;
- la création des trois nouvelles tables Hive et les requêtes HiveQL ajoutées ;
- le chargement du DAG `monthly_churn_ml` dans Airflow (seul son câblage est testé) ;
- la présence de numpy dans l'image `apache/spark:3.5.3`.

Ordre de validation suggéré : `docker compose up -d spark-master`, `bash spark/run_ml.sh 20000 --quick`, rejouer `hive/create_tables.hql`, puis les requêtes de fin de `analytics_queries.hql`.

## 13. Pistes d'amélioration

- Choisir le seuil de décision sur les prédictions hors-fold pour arbitrer précision et rappel (le seuil 0,5 est fixe aujourd'hui).
- Remplacer le dataset synthétique par une extraction CRM réelle (réclamations, contrats) jointe aux profils CDR.
- Suivre la dérive des scores et déclencher un réentraînement si l'AUC baisse (la table `churn_model_metrics` conserve l'historique).
