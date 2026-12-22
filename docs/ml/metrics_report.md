# Rapport de métriques — modèle de churn

- Exécution : `20261220-105349-599fc3` (2026-12-20 10:53:49)
- Données : `hdfs://namenode:9000/data/ml/churn_dataset` — 16000 lignes d'entraînement, 4000 lignes de test, taux de churn 22.1%
- Validation croisée stratifiée 5-fold (mode rapide : grilles réduites)
- Modèle retenu : **GBT** (meilleur AUC-ROC en validation croisée), sauvegardé dans `hdfs://namenode:9000/data/models/churn_model_v1`

## Comparaison des modèles

| Modèle | AUC CV | AUC test | Précision | Rappel | F1 | Accuracy | Critères | Hyperparamètres |
|---|---|---|---|---|---|---|---|---|
| LogisticRegression | 0.9494 | 0.9438 | 0.7952 | 0.7466 | 0.7701 | 0.9015 | OK | regParam=0.01 |
| DecisionTree | 0.9054 | 0.8802 | 0.7626 | 0.6686 | 0.7125 | 0.8808 | NON | maxDepth=5 |
| RandomForest | 0.9446 | 0.9309 | 0.8384 | 0.6278 | 0.7180 | 0.8910 | NON | maxDepth=5, numTrees=20 |
| GBT ⭐ | 0.9494 | 0.9394 | 0.8188 | 0.6900 | 0.7489 | 0.8978 | NON | maxDepth=3, maxIter=15 |

## Critères du cahier des charges (modèle retenu, jeu de test)

| Critère | Seuil | Mesuré | Résultat |
|---|---|---|---|
| AUC-ROC | ≥ 0.80 | 0.9394 | OK |
| Précision | ≥ 75% | 81.88% | OK |
| Rappel | ≥ 70% | 69.00% | NON |

## Matrice de confusion (jeu de test, seuil 0,5)

| | Prédit conservé | Prédit parti |
|---|---|---|
| Réel conservé | 2981 | 135 |
| Réel parti | 274 | 610 |

## Variables les plus influentes

| Variable | Poids | Nature |
|---|---|---|
| monthly_calls_i | 0.4005 | importance |
| tenure_months_i | 0.2481 | importance |
| monthly_data_mb_i | 0.1629 | importance |
| complaints_per_year | 0.056 | importance |
| contract_ohe_PREPAID | 0.047 | importance |
| nb_complaints_i | 0.0364 | importance |
| contract_ohe_POSTPAID | 0.0325 | importance |
| log_monthly_data_mb | 0.0166 | importance |
| data_mb_per_call | 0.0 | importance |
| contract_ohe_BUSINESS | 0.0 | importance |

> Les données d'entraînement sont synthétiques (voir `docs/sprint-3-ml.md`) : ces métriques valident la chaîne MLlib, pas la performance sur des clients réels.
