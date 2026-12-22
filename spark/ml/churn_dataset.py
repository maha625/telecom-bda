"""Génération du dataset client étiqueté pour la prédiction du churn.

Pourquoi un dataset synthétique ?
Les CDR du simulateur ne contiennent ni réclamations, ni type de contrat, ni
étiquette de départ (churn), et leurs numéros sont tirés au hasard (un même client
n'apparaît presque jamais deux fois). On génère donc, de façon distribuée avec
Spark et reproductible (graine fixe), une base clients type « CRM » dont l'étiquette
`churn` dépend de facteurs métier plausibles (réclamations, ancienneté, type de
contrat, faible usage) plus un bruit aléatoire.

Les performances mesurées sur ce dataset valident la chaîne MLlib ; elles ne
préjugent pas des performances sur des données réelles de l'opérateur.
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

import churn_config as cfg

# Facteur d'usage selon le contrat (les clients Business consomment plus)
_USAGE_FACTOR = {"PREPAID": 1.0, "POSTPAID": 1.4, "BUSINESS": 2.5}
# Contribution du type de contrat au risque de départ
_CONTRACT_RISK = {"PREPAID": 0.8, "POSTPAID": -0.2, "BUSINESS": -1.0}


def _by_contract(contract_col, mapping):
    expr = None
    for key, value in mapping.items():
        cond = contract_col == key
        expr = F.when(cond, F.lit(value)) if expr is None else expr.when(cond, F.lit(value))
    return expr


def generate_churn_dataset(spark: SparkSession, rows: int = cfg.DEFAULT_ROWS,
                           seed: int = cfg.SEED, noise: float = 0.5,
                           churn_rate: float = 0.22,
                           missing_rate: float = 0.03) -> DataFrame:
    """Retourne un DataFrame client avec l'étiquette `churn`.

    rows         : nombre de clients ;
    noise        : écart-type du bruit ajouté au score de risque (plus il est élevé,
                   plus le problème est difficile). 0,5 par défaut : problème appris
                   avec AUC ~0,95 ; 1,0 donne AUC ~0,89, précision/rappel plus faibles ;
    churn_rate   : proportion cible de clients partis (fixée via un quantile) ;
    missing_rate : proportion de valeurs manquantes injectées par colonne, après le
                   calcul de l'étiquette (elles simulent des données CRM incomplètes
                   et servent à tester l'imputation).
    """
    if rows <= 0:
        raise ValueError("rows doit être strictement positif")
    if not 0.0 < churn_rate < 1.0:
        raise ValueError("churn_rate doit être dans ]0, 1[")
    if not 0.0 <= missing_rate < 1.0:
        raise ValueError("missing_rate doit être dans [0, 1[")

    u_contract = F.rand(seed + 1)
    contract = (F.when(u_contract < 0.55, "PREPAID")
                 .when(u_contract < 0.90, "POSTPAID")
                 .otherwise("BUSINESS"))

    base = spark.range(rows).withColumn("contract_type", contract)
    ctr = F.col("contract_type")

    base = (base
        # msisdn unique : 7919 est premier avec 10^8, donc id * 7919 mod 10^8 est injectif
        .withColumn("msisdn", F.concat(
            F.when(F.col("id") % 2 == 0, "06").otherwise("07"),
            F.lpad(((F.col("id") * 7919) % 100_000_000).cast("string"), 8, "0")))
        # ancienneté : loi exponentielle de moyenne 24 mois, bornée à 120
        .withColumn("tenure_months", F.least(
            F.lit(120), F.floor(1 - F.log(1 - F.rand(seed + 2)) * 24)).cast("int"))
        .withColumn("monthly_calls", F.greatest(F.lit(1), F.round(
            F.exp(4.0 + 0.6 * F.randn(seed + 3)) * _by_contract(ctr, _USAGE_FACTOR))).cast("int"))
        .withColumn("monthly_data_mb", F.round(
            F.exp(6.8 + 0.9 * F.randn(seed + 4)) * _by_contract(ctr, _USAGE_FACTOR), 1))
        # réclamations : loi géométrique dont la moyenne varie avec une insatisfaction latente
        .withColumn("nb_complaints", F.least(F.lit(10), F.floor(
            -F.log(1 - F.rand(seed + 5)) * 0.5 * F.exp(0.8 * F.randn(seed + 6)))).cast("int")))

    complaints = F.least(F.col("nb_complaints"), F.lit(6))
    z_calls = (F.log("monthly_calls") - 4.3) / 0.7
    z_data = (F.log("monthly_data_mb") - 7.0) / 1.0
    is_prepaid = F.when(ctr == "PREPAID", 1.0).otherwise(0.0)
    risk = (0.55 * complaints
            - 0.9 * z_calls
            - 0.5 * z_data
            - 0.04 * F.least(F.col("tenure_months"), F.lit(48))
            + F.when(F.col("tenure_months") <= 3, 1.0).otherwise(0.0)
            + _by_contract(ctr, _CONTRACT_RISK)
            + 0.35 * complaints * is_prepaid          # interaction non linéaire
            + noise * F.randn(seed + 7))
    base = base.withColumn("risk_score", risk).cache()

    # Seuil = quantile du score de risque, pour obtenir le taux de churn cible
    cutoff = base.approxQuantile("risk_score", [1.0 - churn_rate], 0.001)[0]
    labeled = base.withColumn("churn", (F.col("risk_score") > cutoff).cast("int"))

    def with_missing(name, k):
        col = F.col(name)
        return F.when(F.rand(seed + 10 + k) < missing_rate, F.lit(None).cast(
            labeled.schema[name].dataType)).otherwise(col).alias(name)

    return labeled.select(
        "msisdn",
        with_missing("contract_type", 0),
        with_missing("tenure_months", 1),
        with_missing("monthly_calls", 2),
        with_missing("monthly_data_mb", 3),
        with_missing("nb_complaints", 4),
        "churn")
