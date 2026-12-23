
# Sprint 4 - Personne 1
## Intégration E2E et visualisation des données

### 1. Objectif

L'objectif de cette partie du Sprint 4 est de contribuer
à l'intégration de la plateforme Big Data Telecom-BDA,
de vérifier le fonctionnement de la chaîne de traitement
et de mettre en place des tableaux de bord de supervision
avec Apache Superset.

### 2. Architecture globale

La chaîne de traitement repose sur les composants suivants :

- Apache Kafka : ingestion des événements CDR.
- Apache Spark : traitement Batch et Streaming.
- HDFS : stockage distribué des données.
- Apache Hive : interrogation des données stockées.
- Apache Superset : visualisation et analyse des résultats.

Le flux global est le suivant :

Kafka -> Spark -> HDFS -> Hive -> Superset

Le traitement Streaming permet également de détecter
les événements anormaux et de publier des alertes
dans le topic Kafka `network-alerts`.

### 3. Tableaux de bord Superset

Deux tableaux de bord ont été réalisés.

#### 3.1 Dashboard Réseau

Nom : Dashboard Réseau — Analyse des performances

Indicateurs présentés :

- Nombre total d'appels.
- Taux d'échec des appels.
- Top 10 des cellules par volume d'appels.
- Évolution temporelle du nombre d'appels.
- Répartition de l'état des cellules réseau.

#### 3.2 Dashboard Alertes

Nom : Dashboard Alertes — Surveillance du réseau

Indicateurs présentés :

- Nombre total d'alertes.
- Nombre de cellules concernées.
- Top 10 des cellules générant des alertes.
- Évolution temporelle des alertes.
- Taux moyen d'échec observé.
- Détails des alertes détectées.

Les données sont interrogées depuis les tables Hive.

### 4. Intégration End-to-End

Les scripts suivants ont été préparés :

| Fichier | Rôle |
|---|---|
| integration/run_e2e.sh | Lancement sous Linux |
| integration/run_e2e.ps1 | Lancement sous Windows |
| integration/verify_pipeline.py | Vérification des services et données |
| tests/test_e2e.py | Test d'intégration |

Le vérificateur contrôle :

- La disponibilité des conteneurs Docker.
- La présence des topics Kafka `cdr-events` et
  `network-alerts`.
- L'accessibilité de HDFS.
- La connexion à Hive.
- La présence des tables `cdr_raw` et `network_alerts`.
- La présence de données dans la table des alertes.

### 5. Exécution

Sous Windows, depuis le dossier du projet :

```powershell
.\integration\run_e2e.ps1
```

Sous Linux :

```bash
chmod +x integration/run_e2e.sh
./integration/run_e2e.sh
```

Pour exécuter uniquement le test d'intégration :

```bash
python -m pytest tests/test_e2e.py -v
```

### 6. Résultats et validation

Les résultats de validation doivent être renseignés
après l'exécution effective des scripts.

| Élément | Résultat |
|---|---|
| Kafka | À valider |
| Spark Master | À valider |
| HDFS | À valider |
| Hive | À valider |
| Superset | À valider |
| Topics Kafka | À valider |
| Tables Hive | À valider |
| Test E2E | À valider |

### 7. Conclusion

Cette partie du Sprint 4 permet de regrouper les
fonctionnalités de traitement et de visualisation
dans une chaîne de validation globale.

Les deux dashboards facilitent le suivi des performances
du réseau et la surveillance des alertes.

Les scripts de lancement et de vérification facilitent
la validation de l'environnement avant la démonstration.
