# Sprint 4 - Personne 1

## Intégration E2E et visualisation des données

### 1. Objectif

L'objectif de cette partie du Sprint 4 est de contribuer à l'intégration
de la plateforme Big Data Telecom-BDA, de vérifier le fonctionnement de
la chaîne de traitement et de présenter les résultats du traitement à
travers des tableaux de bord de supervision réalisés avec Apache
Superset.

Le travail porte sur deux axes complémentaires :

-   l'analyse des performances et de l'activité des cellules du réseau ;
-   la surveillance des alertes détectées par le traitement Streaming.

### 2. Architecture globale

La chaîne de traitement repose sur les composants suivants :

-   **Apache Kafka** : ingestion des événements CDR et transport des
    événements du système.
-   **Apache Spark** : traitement Batch et Streaming des données.
-   **HDFS** : stockage distribué des données brutes et traitées.
-   **Apache Hive** : organisation et interrogation des données stockées
    dans HDFS.
-   **Apache Superset** : création des visualisations et tableaux de
    bord.

Le flux global est le suivant :

``` text
Kafka -> Spark -> HDFS -> Hive -> Superset
```

Le traitement Streaming détecte également des événements anormaux et
publie les alertes dans le topic Kafka `network-alerts`. Les alertes
sont ensuite stockées et consultées dans Hive pour leur analyse.

### 3. Tableaux de bord Superset

Deux tableaux de bord sont prévus afin de séparer l'analyse générale du
réseau de la surveillance des événements anormaux. Les visualisations
s'appuient sur les tables Hive `cell_performance` et `network_alerts`.

#### 3.1 Dashboard Réseau --- Analyse des performances

**Objectif :** suivre le volume des appels, observer leur évolution dans
le temps et repérer les cellules présentant une activité importante ou
un état nécessitant une attention particulière.

**Dataset principal :** `telecom.cell_performance`.

##### 3.1.1 Nombre total d'appels

-   **Type de visualisation :** Big Number.
-   **Indicateur :** somme du nombre d'appels (`SUM(total_calls)`), si
    `total_calls` représente le volume agrégé des appels.
-   **Description :** affiche le volume global d'appels présent dans les
    données sélectionnées. Cet indicateur donne une vue synthétique de
    l'activité du réseau sur la période filtrée.
-   **Utilité :** suivre le niveau général du trafic et comparer
    l'activité entre différentes périodes.

##### 3.1.2 Taux d'échec des appels (Drop Rate)

-   **Type de visualisation :** Big Number ou Gauge.

-   **Indicateur :** taux d'échec calculé à partir du nombre d'appels
    échoués et du nombre total d'appels.

-   **Formule :**

    ``` text
    Drop Rate (%) = (Nombre d'appels échoués / Nombre total d'appels) * 100
    ```

-   **Description :** mesure la proportion d'appels échoués parmi
    l'ensemble des appels observés. Une valeur élevée peut signaler une
    dégradation de la qualité du service.

-   **Utilité :** surveiller la fiabilité du réseau et identifier les
    périodes ou cellules pour lesquelles les échecs sont plus fréquents.

-   **Remarque :** le calcul nécessite un champ représentant les appels
    échoués et un champ représentant le nombre total d'appels. Les noms
    exacts des colonnes doivent correspondre au schéma réel de
    `cell_performance`. Si ces données ne sont pas présentes dans cette
    table, cet indicateur doit être calculé dans la table ou la vue Hive
    appropriée avant sa création dans Superset.

##### 3.1.3 Top 10 des cellules par volume d'appels

-   **Type de visualisation :** Bar Chart.
-   **Dimension :** identifiant de la cellule (`cell_id`).
-   **Métrique :** somme du nombre d'appels (`SUM(total_calls)`).
-   **Tri :** volume d'appels décroissant.
-   **Limite :** 10 cellules.
-   **Description :** classe les dix cellules qui ont enregistré le plus
    grand volume d'appels sur la période sélectionnée.
-   **Utilité :** identifier les cellules les plus sollicitées et
    repérer les zones où le trafic est concentré.

##### 3.1.4 Évolution temporelle du nombre d'appels par minute

-   **Type de visualisation :** Time-series Line Chart.
-   **Axe temporel :** colonne de date/heure disponible dans
    `cell_performance`.
-   **Métrique :** somme du nombre d'appels (`SUM(total_calls)`).
-   **Granularité temporelle :** minute.
-   **Description :** représente l'évolution du volume d'appels minute
    par minute. La courbe permet d'observer les variations du trafic et
    les éventuels pics d'activité.
-   **Utilité :** suivre la dynamique du trafic, repérer les périodes de
    forte sollicitation et comparer les variations au cours du temps.
-   **Remarque :** la granularité « minute » nécessite une colonne
    temporelle exploitable et des données suffisamment détaillées. Si la
    table est agrégée à une granularité supérieure, la visualisation
    doit respecter cette granularité réelle.

##### 3.1.5 Répartition de l'état des cellules réseau

-   **Type de visualisation :** Pie Chart ou Bar Chart.
-   **Dimension :** champ représentant l'état de la cellule, s'il existe
    dans le schéma (`status` ou champ équivalent).
-   **Métrique :** nombre de cellules par état.
-   **Description :** présente la répartition des cellules selon leur
    état, par exemple opérationnel ou en anomalie, uniquement selon les
    catégories réellement présentes dans les données.
-   **Utilité :** obtenir une vue synthétique de l'état du réseau et
    repérer les catégories nécessitant une analyse.
-   **Remarque :** le nom du champ et les valeurs possibles doivent être
    confirmés dans le schéma réel de `cell_performance`. Ne pas créer
    cette visualisation à partir d'une colonne qui n'existe pas.

#### 3.2 Dashboard Alertes --- Surveillance du réseau

**Objectif :** suivre les alertes produites par le traitement Streaming,
comprendre leur répartition et identifier les cellules les plus
concernées.

**Dataset principal :** `telecom.network_alerts`.

Les alertes peuvent notamment concerner les catégories `CELL_OVERLOAD`,
`HIGH_FAILURE_RATE`, `DATA_SPIKE` et `LATENCY_OR_TIMEOUT`, selon les
types effectivement présents dans la table.

##### 3.2.1 Nombre total d'alertes

-   **Type de visualisation :** Big Number.
-   **Métrique :** nombre d'enregistrements (`COUNT(*)`).
-   **Description :** affiche le nombre total d'alertes enregistrées
    dans la table pour la période et les filtres sélectionnés.
-   **Utilité :** mesurer rapidement le volume d'événements signalés par
    le système de surveillance.

##### 3.2.2 Répartition des alertes par type

-   **Type de visualisation :** Pie Chart.
-   **Dimension :** `alert_type`.
-   **Métrique :** nombre d'alertes (`COUNT(*)`).
-   **Description :** présente la part de chaque catégorie d'alerte dans
    l'ensemble des alertes détectées.
-   **Utilité :** identifier les types d'anomalies les plus fréquents et
    orienter les investigations.

##### 3.2.3 Top 10 des cellules générant des alertes

-   **Type de visualisation :** Bar Chart.
-   **Dimension :** `cell_id`.
-   **Métrique :** nombre d'alertes (`COUNT(*)`).
-   **Tri :** nombre d'alertes décroissant.
-   **Limite :** 10 cellules.
-   **Description :** classe les dix cellules associées au plus grand
    nombre d'enregistrements d'alerte.
-   **Utilité :** repérer les cellules qui reviennent le plus souvent
    dans les alertes et qui méritent une analyse prioritaire.
-   **Remarque :** ce graphique compte les alertes enregistrées par
    cellule ; il ne représente pas le nombre total d'appels échoués.

##### 3.2.4 Tableau détaillé des alertes

-   **Type de visualisation :** Table.
-   **Colonnes affichées :** `alert_type`, `cell_id`, `status`,
    `message`, `latency_ms`, `published_at`.
-   **Tri :** date de publication (`published_at`) décroissante.
-   **Limite conseillée :** 50 lignes.
-   **Description :** affiche les informations essentielles de chaque
    alerte : sa catégorie, la cellule concernée, le statut associé, le
    message explicatif, la latence éventuelle et la date de publication.
-   **Utilité :** consulter les événements individuellement, comprendre
    la raison de leur déclenchement et faciliter leur analyse.

### 4. Intégration End-to-End

Les scripts suivants ont été préparés pour faciliter le lancement et la
vérification de la chaîne :

  -----------------------------------------------------------------------
  Fichier                             Rôle
  ----------------------------------- -----------------------------------
  `integration/run_e2e.sh`            Lancement de la vérification sous
                                      Linux.

  `integration/run_e2e.ps1`           Lancement de la vérification sous
                                      Windows.

  `integration/verify_pipeline.py`    Vérification des services et de la
                                      disponibilité des données.

  `tests/test_e2e.py`                 Test d'intégration de la chaîne.
  -----------------------------------------------------------------------

Le vérificateur contrôle notamment :

-   la disponibilité des conteneurs Docker ;
-   la présence des topics Kafka `cdr-events` et `network-alerts` ;
-   l'accessibilité de HDFS ;
-   la connexion à Hive ;
-   la présence des tables `cdr_raw` et `network_alerts` ;
-   la présence de données dans la table des alertes.

### 5. Exécution

Sous Windows, depuis le dossier du projet :

``` powershell
.\integration\run_e2e.ps1
```

Sous Linux :

``` bash
chmod +x integration/run_e2e.sh
./integration/run_e2e.sh
```

Pour exécuter uniquement le test d'intégration :

``` bash
python -m pytest tests/test_e2e.py -v
```

### 6. Résultats et validation

Les résultats doivent être renseignés après l'exécution effective des
scripts et la vérification des visualisations dans Superset.

  Élément             Résultat
  ------------------- -----------
  Kafka               À valider
  Spark Master        À valider
  HDFS                À valider
  Hive                À valider
  Superset            À valider
  Topics Kafka        À valider
  Tables Hive         À valider
  Test E2E            À valider
  Dashboard Réseau    À valider
  Dashboard Alertes   À valider

### 7. Conclusion

Cette partie du Sprint 4 contribue à l'intégration et à la validation de
la chaîne Big Data Telecom-BDA, depuis l'ingestion des événements
jusqu'à leur exploitation dans les tableaux de bord.

Le Dashboard Réseau est destiné au suivi de l'activité et des
performances des cellules, tandis que le Dashboard Alertes facilite la
surveillance des anomalies détectées par le traitement Streaming.

Les scripts de lancement et de vérification permettent de contrôler les
principaux composants de la plateforme avant la démonstration. Les
indicateurs et visualisations doivent être validés à partir des colonnes
réellement disponibles dans les tables Hive.
