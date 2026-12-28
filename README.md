# PayTanja — Détection de fraude bancaire en temps réel

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.4.0-black)
![Spark](https://img.shields.io/badge/Apache%20Spark-4.1.4-orange)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)
![Tests](https://img.shields.io/badge/Unit%20Tests-36%20passed-brightgreen)

## 1. Présentation

PayTanja est un projet académique Big Data réalisé dans le cadre
du Master Sécurité IT et Big Data à la Faculté des Sciences
et Techniques de Tanger.

Le projet consiste à concevoir une plateforme distribuée capable
de simuler des transactions bancaires, détecter des comportements
frauduleux en temps réel, conserver un historique fiable des
transactions et produire des indicateurs analytiques.

La solution repose sur Apache Kafka, Apache Spark Structured
Streaming, Cassandra, Apache Iceberg et Apache Airflow.

Les transactions, les cartes bancaires et les commerçants utilisés
dans le projet sont entièrement fictifs.

## 2. Objectifs du projet

- Générer au minimum 20 transactions par seconde.
- Assurer une livraison fiable des transactions dans Kafka.
- Détecter les comportements suspects en temps réel.
- Viser une latence de détection inférieure à 5 secondes.
- Publier les alertes de fraude.
- Permettre la consultation des 20 dernières transactions par carte.
- Conserver un historique analytique sans doublons.
- Produire des indicateurs quotidiens.
- Évaluer la précision et le rappel des mécanismes de détection.
- Assurer une reprise des traitements après interruption.

## 3. Répartition du travail

Le projet est réalisé en binôme, avec deux parties complémentaires.

### Student 1 — Rihab Bouhmouch

Responsable de l'ingestion des données et de la détection
de fraude en temps réel.

Principales réalisations :

- Configuration d'un cluster Kafka distribué en mode KRaft.
- Création et configuration des topics Kafka.
- Génération de transactions bancaires simulées.
- Simulation de scénarios frauduleux.
- Développement du producteur Kafka.
- Développement du pipeline Spark Structured Streaming.
- Implémentation des quatre règles de fraude.
- Gestion de l'état et des événements tardifs.
- Gestion des checkpoints.
- Publication fiable des alertes dans Kafka.
- Tests unitaires et tests fonctionnels de bout en bout.
- Validation de la récupération après un arrêt contrôlé.
- Expérimentations et optimisation des performances.
- Documentation du contrat de données.
- Script de lancement reproductible.

### Student 2 — Hafsa ELHOUAOUI

Responsable du stockage et du traitement analytique.

Principales réalisations :

- Stockage des transactions dans Cassandra.
- Consultation des dernières transactions par carte.
- Construction des couches Iceberg Bronze, Silver et Gold.
- Déduplication des données dans le stockage analytique.
- Contrôle qualité des données.
- Orchestration des traitements batch avec Apache Airflow.
- Production des indicateurs quotidiens.
- Évaluation de la précision, du rappel et du F1-score.
- Historisation et déduplication des alertes Kafka.
- Intégration des références Gold dans le streaming.
- Tableau de bord Streamlit en temps réel.
- Score de fraude avec Spark MLlib.
- Validation de la reprise et de l'idempotence du pipeline complet.

### Travaux communs

- Intégration du streaming et du stockage.
- Intégration des références issues de la couche Gold.
- Validation de la cohérence des données.
- Tests d'intégration du pipeline complet.
- Rapport final et présentation.

Le présent README documente les réalisations des deux étudiantes
et la validation du pipeline intégré du 20 décembre 2026.

## 4. Architecture

### 4.1. Pipeline temps réel initial (Student 1)

```mermaid
flowchart LR
    A[Generateur de transactions Python] --> B[Producteur Kafka]
    B --> C[Topic transactions]
    C --> D[Spark Structured Streaming]
    E[References JSON] --> D
    D <--> F[RocksDB et checkpoints]
    D --> G[Topic alertes]
```

Le générateur Python produit des transactions normales et
frauduleuses.

Kafka assure leur transport et leur stockage temporaire.

Spark Structured Streaming consomme les transactions, applique
les règles de détection et publie les alertes dans Kafka.

RocksDB et les checkpoints permettent de conserver l'état
du traitement et de récupérer la progression après redémarrage.

### 4.2. Architecture du projet complet

```mermaid
flowchart LR
    P[Producteur Python] -->|clé carte_id| K[(Kafka transactions)]
    K --> D[Spark Streaming détection]
    K --> S[Spark Streaming stockage]
    D -->|clé alert_id| A[(Kafka alertes)]
    A --> V[Streamlit]
    S --> C[(Cassandra latest-20)]
    S --> B[(Iceberg Bronze transactions)]
    A --> BA[(Iceberg Bronze alertes)]
    B --> SI[(Silver)]
    BA --> SI
    SI --> Q{Contrôle qualité}
    Q -->|OK| G[(Gold KPIs et moyennes)]
    Q -->|échec| X[Gold bloqué]
    G -. snapshot statique au démarrage .-> D
    SI --> E[Évaluation et MLlib offline]
```

Airflow orchestre quotidiennement `drain_alerts → silver → quality → gold` à 02:00 UTC. Les deux consommateurs Spark ont des checkpoints distincts ; la détection ne dépend pas de la vitesse de Cassandra.

Le stockage conserve toutes les transactions, même celles sans alerte.

## 5. Stack technique

### Technologies utilisées et validées par Student 1

| Technologie | Utilisation | Version testée |
|---|---|---|
| Python | Génération des transactions et règles de fraude | 3.12.3 |
| Apache Kafka | Messagerie distribuée | 4.4.0 |
| Apache Spark | Traitement temps réel | 4.1.4 |
| Java | Environnement d'exécution Spark | OpenJDK 21 |
| Confluent Kafka Python | Producteur Kafka | 2.16.2 |
| RocksDB | Gestion de l'état Spark | Intégré à Spark |
| Pandas / PyArrow | Traitement des données Python et Spark | Voir requirements.txt |
| Docker Compose | Déploiement du cluster Kafka | 5.6.1 |
| Pytest | Tests automatisés | 9.2.0 |
| Ubuntu WSL2 | Environnement de développement | 24.04 |

### Technologies utilisées et validées pour le stockage, le batch et les bonus

| Technologie | Utilisation | Version testée |
|---|---|---|
| Apache Cassandra | Service opérationnel latest-20 | 5.0.9 |
| Cassandra Python Driver | Écriture Cassandra | 3.30.1 |
| Apache Iceberg | Bronze, Silver et Gold | 1.12.0 |
| Apache Airflow | Orchestration quotidienne | 3.1.8 |
| Streamlit | Dashboard des alertes | 1.68.0 |
| Spark MLlib | Score appris hors ligne | Spark 4.1.4 |

Airflow utilise un environnement Python séparé (SQLite, LocalExecutor).
Iceberg utilise un catalogue Hadoop local, avec Spark et Scala 2.13.

## 6. Structure du projet

```text
PayTanja/
├── producer/
│   ├── config.py
│   ├── fraud_generator.py
│   └── producteur.py
│
├── streaming/
│   ├── main.py
│   ├── fraud_rules.py
│   ├── kafka_sink.py
│   ├── cassandra_sink.py
│   └── storage.py
│
├── scripts/
│   ├── init_kafka.sh
│   ├── create_topics.sh
│   ├── init_reference.py
│   ├── run_student1.sh
│   ├── install_airflow.sh
│   ├── activate_airflow.sh
│   └── run_daily_stage.sh
│
├── tests/
│   ├── test_producer.py
│   ├── test_fraud_rules.py
│   ├── test_streaming_e2e.py
│   ├── test_streaming_restart_e2e.py
│   ├── test_cassandra_schema.py
│   ├── test_cassandra_sink.py
│   ├── test_bronze.py
│   ├── test_bronze_alerts.py
│   ├── test_silver.py
│   ├── test_data_quality.py
│   ├── test_gold.py
│   ├── test_evaluation.py
│   ├── test_dashboard.py
│   └── test_ml_score.py
│
├── batch/
│   ├── spark_session.py
│   ├── bronze.py
│   ├── bronze_alerts.py
│   ├── silver.py
│   ├── data_quality.py
│   ├── daily_quality.py
│   ├── gold.py
│   ├── evaluation.py
│   └── ml_score.py
├── cassandra/
│   └── schema.cql
├── airflow/
│   └── dags/
│       └── paytanja_daily.py
├── dashboard/
│   ├── app.py
│   ├── live.py
│   └── requirements.txt
│
├── docs/
│   ├── data_contract.md
│   ├── benchmark_streaming.md
│   └── end_to_end.md
│
├── docker-compose.yml
├── requirements.txt
├── .gitattributes
├── .gitignore
└── README.md
```

Cette arborescence présente les principaux fichiers du projet.

Les autres tests d'intégration et guides techniques sont disponibles
dans tests/ et docs/.

## 7. Infrastructure Kafka

### 7.1. Cluster distribué

Le cluster Kafka est composé de trois brokers fonctionnant
en mode KRaft, sans ZooKeeper.

| Broker | Port externe |
|---|---:|
| kafka-1 | 9092 |
| kafka-2 | 9094 |
| kafka-3 | 9095 |

Adresse de connexion utilisée par les applications Python et Spark :

```text
localhost:9092,localhost:9094,localhost:9095
```

Adresse utilisée à l'intérieur du réseau Docker :

```text
kafka-1:19092
```

### 7.2. Configuration des topics

| Topic | Partitions | Facteur de réplication | Min ISR | Clé |
|---|---:|---:|---:|---|
| transactions | 6 | 3 | 2 | carte_id |
| alertes | 3 | 3 | 2 | alert_id |

Le topic transactions utilise carte_id comme clé afin
de conserver les transactions d'une même carte dans
une même partition Kafka.

Le topic alertes utilise un identifiant déterministe comme clé.

La réplication sur trois brokers permet de renforcer
la disponibilité et la durabilité des données.

Lors de la validation du cluster, les trois réplicas de chaque
partition étaient présents dans les ISR.

### 7.3. Persistance

Chaque broker possède un volume Docker nommé :

```text
kafka1-data
kafka2-data
kafka3-data
```

Ces volumes permettent de conserver les données Kafka lors
des arrêts et redémarrages des conteneurs.

La suppression des volumes entraîne la perte des données
Kafka qui y sont conservées.

## 8. Producteur Kafka

### 8.1. Génération des données

Le producteur simule des transactions bancaires à partir de :

- 500 cartes bancaires fictives.
- 100 commerçants fictifs.
- 10 commerçants à risque.
- Des montants exprimés en dirhams marocains.
- Des timestamps en UTC.
- Des identifiants uniques de transaction.
- Des informations de localisation géographique.

Le générateur produit des transactions normales et différents
scénarios frauduleux.

### 8.2. Schéma des transactions

| Champ | Description |
|---|---|
| tx_id | Identifiant unique de la transaction |
| carte_id | Identifiant fictif de la carte |
| commercant_id | Identifiant du commerçant |
| timestamp | Date et heure UTC de la transaction |
| montant | Montant de la transaction |
| devise | Devise utilisée |
| ville | Ville de la transaction |
| latitude | Latitude |
| longitude | Longitude |
| fraude_injectee | Label de simulation |
| type_fraude_injectee | Type de fraude simulée |

Le schéma détaillé et les conventions de données sont définis
dans le contrat de données.

### 8.3. Fiabilité du producteur

Le producteur utilise notamment :

```python
KAFKA_PRODUCER_CONFIG = {
    "acks": "all",
    "enable.idempotence": True,
    "retries": 10,
    "max.in.flight.requests.per.connection": 5,
}
```

La configuration effective comprend également l'adresse
des brokers et l'identifiant du producteur.

L'idempotence réduit les risques de doublons associés
aux nouvelles tentatives d'envoi du producteur.

Le producteur fournit un bilan comprenant :

- Transactions soumises.
- Transactions confirmées.
- Transactions échouées.
- Messages en attente.
- Débit réel.
- Fraudes injectées.
- Répartition des transactions.
- Répartition par partition Kafka.

### 8.4. Taux de fraude

Le taux configuré de sélection des scénarios frauduleux
est de 5 %.

Le taux réel de transactions labellisées frauduleuses
est généralement compris entre 11 % et 12 % dans
les benchmarks réalisés.

Cette différence s'explique notamment par les scénarios
qui génèrent plusieurs transactions, tels que les rafales
et les voyages impossibles.

Les labels de simulation sont destinés à l'évaluation.
Ils ne sont pas utilisés comme variables de décision
par les règles de détection.

## 9. Règles de détection de fraude

Quatre règles sont implémentées.

| Règle | Condition de déclenchement |
|---|---|
| montant_anormal | Montant strictement supérieur à 10 fois la moyenne de la carte |
| rafale | Plus de 5 transactions dans une fenêtre de 60 secondes |
| voyage_impossible | Distance supérieure à 300 km en moins de 30 minutes |
| commercant_risque | Commerçant présent dans la liste de surveillance |

### Montant anormal

Le montant de la transaction est comparé au montant moyen
de référence de la carte.

### Rafale

L'historique des transactions permet d'identifier un nombre
anormalement élevé de paiements dans un intervalle court.

### Voyage impossible

Les coordonnées géographiques et les timestamps sont utilisés
pour détecter des déplacements incompatibles avec les seuils
définis.

La distance est calculée à l'aide de la formule de Haversine.

### Commerçant à risque

La transaction est comparée à une liste de commerçants surveillés.

Une transaction peut déclencher plusieurs règles simultanément.

## 10. Spark Structured Streaming

### 10.1. Configuration retenue

| Paramètre | Valeur |
|---|---|
| Version retenue | V1 optimisée |
| Spark master | local[2] |
| Shuffle partitions | 2 |
| Watermark | 10 secondes |
| Trigger | 2 secondes |
| Max offsets per trigger | 500 |
| Historique utile | 30 minutes |
| State store | RocksDB |
| Fuseau horaire | UTC |
| Publication | foreachBatch |

### 10.2. Gestion de l'état

Le pipeline utilise applyInPandasWithState afin de conserver
un état par carte bancaire.

Cet état comprend notamment :

- L'historique des transactions.
- Les identifiants des alertes déjà émises.
- Les informations nécessaires aux règles temporelles.
- La gestion de l'expiration de l'état.

L'historique permet de détecter des comportements frauduleux
qui nécessitent plusieurs transactions successives.

### 10.3. Gestion des événements tardifs

Le watermark est configuré à 10 secondes.

Il permet de gérer les transactions reçues dans un ordre
temporel différent de leur ordre de génération.

Les événements dont le timestamp est inférieur ou égal
au watermark courant peuvent être ignorés.

Le watermark ne constitue pas une garantie de latence maximale.

### 10.4. Checkpoints

Les checkpoints permettent de conserver les offsets Kafka,
la progression des micro-batches et l'état du traitement.

Lors d'un redémarrage, Spark peut reprendre son traitement
à partir du checkpoint existant.

## 11. Alertes et déduplication

### 11.1. Schéma des alertes

| Champ | Description |
|---|---|
| alert_id | Identifiant déterministe de l'alerte |
| tx_id | Identifiant de la transaction |
| carte_id | Identifiant de la carte |
| commercant_id | Identifiant du commerçant |
| timestamp | Timestamp de la transaction |
| detected_at | Date et heure de détection |
| montant | Montant de la transaction |
| ville | Ville concernée |
| regle | Règle déclenchée |
| score | Score associé à l'alerte |
| details | Informations complémentaires |

### 11.2. Identifiant déterministe

Chaque alerte est identifiée à partir de l'identifiant
de la transaction et du nom de la règle.

```python
alert_id = hashlib.sha256(
    f"{tx_id}:{rule}".encode("utf-8")
).hexdigest()
```

La cohérence de cette formule entre la création des alertes
et la gestion de l'état Spark a été vérifiée.

Un même couple transaction-règle produit le même identifiant.

### 11.3. Garantie de livraison

La publication repose sur foreachBatch et le sink Kafka
natif de Spark.

La sémantique de livraison reste at-least-once.

En cas de panne après publication mais avant validation
du checkpoint, un micro-batch peut être retraité.

L'identifiant alert_id facilite la déduplication dans
les systèmes consommateurs.

Une clé Kafka identique ne supprime pas automatiquement
les doublons.

L'absence de doublons observés lors des tests ne constitue
donc pas une garantie exactly-once de bout en bout.

## 12. Références de détection

Le pipeline autonome Student 1 utilise deux fichiers JSON :

```text
~/paytanja_data/reference/card_means.json
~/paytanja_data/reference/risky_merchants.json
```

Ils contiennent :

- Les montants moyens de 500 cartes.
- Les identifiants de 10 commerçants à risque.

Ces références permettent de valider le streaming de manière
autonome avant l'intégration des traitements batch.

Dans le pipeline intégré, la référence initiale sert au bootstrap de
paytanja.gold.card_means. Le détecteur charge la table statique avec
--reference-source gold. Après un batch réussi, redémarrer proprement
le détecteur avec le même checkpoint pour charger le nouveau snapshot.

La moyenne utilise les transactions Silver non signalées, avec une
valeur provisoire pour les cartes sans historique exploitable. Les
labels de fraude ne sont pas utilisés pour calculer la référence.

Les moyennes analytiques pourront différer des moyennes
initiales simulées, ce qui pourra modifier les résultats
de la règle montant_anormal.

## 13. Installation

### 13.1. Prérequis

- Linux ou Ubuntu WSL2.
- Docker et Docker Compose.
- Python 3.12.
- OpenJDK 21.
- Git.
- Une connexion Internet pour les dépendances.

Sous Windows, Docker Desktop doit être opérationnel
lorsque WSL2 utilise son moteur Docker.

### 13.2. Cloner le projet

```bash
git clone https://github.com/rihabbouhmouh/PayTanja.git
cd PayTanja
```

L'accès au dépôt privé nécessite une authentification GitHub
avec un compte autorisé.

### 13.3. Créer l'environnement Python

```bash
python3 -m venv ~/venvs/paytanja
source ~/venvs/paytanja/bin/activate
```

### 13.4. Installer les dépendances

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### 13.5. Vérifier l'environnement

```bash
python --version
java -version
docker compose version
python -m pip check
```

Le lancement a été validé dans l'environnement Ubuntu WSL2
de développement.

Une installation complète sur une machine vierge indépendante
reste à valider.

### 13.6. Installation groupée du pipeline complet

La commande composée suivante réutilise les scripts du dépôt et crée une activation locale si elle n'existe pas. Elle suppose les prérequis déjà installés et Docker opérationnel dans Ubuntu. Ne pas l'exécuter pendant un traitement actif. Ce regroupement est une procédure proposée à partir des étapes validées ; **il n'a pas été retesté intégralement sur un poste vierge**. Voir les guides détaillés en cas d'erreur.

```bash
bash -e <<'SETUP'
base="$HOME/.local/share/paytanja"
mkdir -p "$base"
test -x "$base/venv/bin/python" || python3.12 -m venv "$base/venv"
"$base/venv/bin/python" -m pip install --no-cache-dir \
  pyspark==4.1.4 confluent-kafka==2.16.2 cassandra-driver==3.30.1 pandas pyarrow pytest==9.2.0
PAYTANJA_VENV="$base/venv" bash scripts/run_student1.sh --setup-only
docker compose --profile cassandra up -d --wait --wait-timeout 210 cassandra-1
docker exec cassandra-1 cqlsh -f /schema.cql
if [ ! -e "$base/activate" ]; then
  cat > "$base/activate" <<'ACTIVATE'
export PAYTANJA_HOME="$HOME/.local/share/paytanja"
source "$PAYTANJA_HOME/venv/bin/activate"
export PAYTANJA_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
export PAYTANJA_WAREHOUSE="${PAYTANJA_WAREHOUSE:-$HOME/paytanja_data/warehouse}"
export PAYTANJA_STORAGE_V2_ROOT="${PAYTANJA_STORAGE_V2_ROOT:-$HOME/paytanja_data/storage_v2}"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --conf spark.hadoop.fs.defaultFS=file:/// --packages $PAYTANJA_PACKAGES pyspark-shell"
ACTIVATE
fi
source "$base/activate"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
python -m batch.gold --bootstrap
PAYTANJA_AIRFLOW_PYTHON=python3.12 bash scripts/install_airflow.sh
dash="$HOME/.local/share/paytanja-dashboard/venv"
test -x "$dash/bin/python" || python3.12 -m venv "$dash"
"$dash/bin/python" -m pip install --no-cache-dir -r dashboard/requirements.txt
SETUP
```

## 14. Lancement automatique

Le script scripts/run_student1.sh permet d'initialiser
et d'exécuter le pipeline Student 1.

### Initialisation uniquement

```bash
bash scripts/run_student1.sh --setup-only
```

### Démonstration autonome Student 1

```bash
bash scripts/run_student1.sh --rate 25 --duration 60
```

Le script automatise :

1. La vérification des prérequis.
2. L'initialisation de l'environnement Python.
3. Le démarrage ou la réutilisation des brokers Kafka.
4. La vérification de la disponibilité du cluster.
5. La création et la vérification des topics.
6. La génération des références JSON.
7. Le démarrage de Spark Structured Streaming.
8. Le chargement du connecteur Spark Kafka.
9. L'initialisation de la source Kafka.
10. Le lancement du producteur.
11. La vérification du traitement des offsets.
12. L'arrêt de Spark à la fin de l'exécution.

Les brokers Kafka restent actifs.

Les volumes et checkpoints sont conservés.

### Utiliser un nouveau checkpoint

```bash
bash scripts/run_student1.sh \
    --rate 25 \
    --duration 60 \
    --checkpoint "$HOME/paytanja_data/checkpoints/demo_$(date +%Y%m%d_%H%M%S)"
```

### Afficher les options disponibles

```bash
bash scripts/run_student1.sh --help
```

## 15. Lancement manuel

### 15.1. Initialiser Kafka

```bash
bash scripts/init_kafka.sh
```

### 15.2. Créer les topics

```bash
bash scripts/create_topics.sh
```

### 15.3. Générer les références

```bash
python scripts/init_reference.py
```

### 15.4. Démarrer Spark

Dans un premier terminal :

```bash
source ~/venvs/paytanja/bin/activate

PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 pyspark-shell" \
python -m streaming.main \
    --starting-offsets latest \
    --checkpoint "$HOME/paytanja_data/checkpoints/manual_v1"
```

Attendre l'initialisation de la source Kafka avant de lancer
le producteur lors d'une exécution avec un nouveau checkpoint.

### 15.5. Démarrer le producteur

Dans un deuxième terminal :

```bash
source ~/venvs/paytanja/bin/activate

python -m producer.producteur --rate 25 --duration 120
```

L'option --duration 0 permet de lancer une génération
sans durée maximale prédéfinie.

L'option --rate permet de modifier le débit cible.

### 15.6. Consulter les alertes

```bash
docker exec -it kafka-1 \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-1:19092 \
    --topic alertes \
    --from-beginning
```

Cette commande peut afficher des alertes provenant
de précédentes exécutions encore conservées dans Kafka.

### 15.7. Lancer le pipeline intégré (Student 1 et Student 2)

Depuis la racine du dépôt, démarrer Kafka et Cassandra et appliquer le
schéma si nécessaire. Sous Windows, exécuter ces commandes depuis
PowerShell, puis les traitements Python depuis Ubuntu WSL.

```bash
docker compose --profile kafka up -d
docker compose --profile cassandra up -d --wait --wait-timeout 210 cassandra-1
docker exec cassandra-1 cqlsh -f /schema.cql
```

Les topics doivent être créés au préalable et le script d'activation
local préparé (section 13.6). Sur un portable, privilégier le rattrapage
séquentiel pour économiser la mémoire.

#### Préparer les terminaux Spark

Dans chaque terminal Ubuntu, depuis la racine du dépôt :

```bash
source ~/.local/share/paytanja/activate
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PAYTANJA_WAREHOUSE="$HOME/paytanja_data/warehouse"
export PAYTANJA_STORAGE_V2_ROOT="$HOME/paytanja_data/storage_v2"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --conf spark.hadoop.fs.defaultFS=file:/// --packages $PAYTANJA_PACKAGES pyspark-shell"
```

Si les références JSON sont absentes, exécuter `python -m scripts.init_reference`. Créer la référence Gold initiale sans écraser une référence existante :

```bash
python -m batch.gold --bootstrap
```

#### Détection et génération

Terminal A :

```bash
python -u -m streaming.main --reference-source gold --starting-offsets latest \
  --checkpoint "$HOME/paytanja_data/checkpoints/demo_gold_v1"
```

Attendre l'initialisation effective du lecteur Kafka (le checkpoint contient `sources/0/0`). Terminal B, après activation Spark :

```bash
python -u -m producer.producteur --rate 25 --duration 60
```

Attendre le dernier batch confirmé, comparer les offsets au high watermark Kafka puis arrêter le détecteur proprement avec Ctrl+C. Pour une première lecture de tout l'historique retenu, utiliser `earliest` sur un **nouveau** checkpoint dédié ; ne pas mélanger les résultats d'un ancien run avec ceux du nouveau. Le mode `latest` ne s'applique qu'à la première création du checkpoint.

#### Service et historique

```bash
python -u -m streaming.storage --available-now
```

Sans `--available-now`, le stockage tourne en continu. Sur un portable, le rattrapage séquentiel économise la mémoire. Le mode `--cassandra-only` est un mode historique, pas le pipeline final. Ne pas lancer deux écrivains sur la même destination.

Depuis PowerShell :
```powershell
docker exec cassandra-1 cqlsh -e "CONSISTENCY LOCAL_ONE; SELECT * FROM paytanja.transactions_by_card WHERE carte_id = 'CARD_0165' LIMIT 20;"
```

#### Airflow : Bronze → Silver → qualité → Gold

Dans un terminal Ubuntu distinct :

```bash
source scripts/activate_airflow.sh
airflow db migrate
airflow standalone
```

Ouvrir http://localhost:8085 ; les identifiants de développement sont générés localement par Airflow. Activer le DAG `paytanja_daily` et déclencher un run manuel. Vérifier ses quatre tâches en Success. Le DAG draine les alertes ; il ne lance pas le stockage des transactions. Comparer les offsets de la détection et du stockage avant le batch.

Alternative manuelle après réconciliation des transactions :

```bash
python -m batch.bronze_alerts
python -m batch.silver
python -m batch.data_quality
python -m batch.gold
```

La table Gold est chargée en jointure flux–table statique au démarrage du détecteur. Après le batch, arrêter/reprendre le détecteur avec **exactement le même checkpoint** et `--reference-source gold`. Cette actualisation est une opération manuelle documentée, pas une tâche Airflow automatisée. Le test dédié a montré que l'état rafale est conservé.

#### Dashboard et évaluation

Dans un terminal Ubuntu séparé :
```bash
source ~/.local/share/paytanja-dashboard/venv/bin/activate
export PYTHONPATH="$PWD"
python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

Ouvrir http://localhost:8501. Le dashboard lit Kafka directement (fenêtre de 2 000 alertes maximum), affiche graphiques, p95, filtres et dernières alertes. Il ne remplace pas Bronze.

Dans le terminal Spark :
```bash
mkdir -p "$HOME/paytanja_data/reports"
python -m batch.evaluation --reconciled --output "$HOME/paytanja_data/reports/evaluation.json"
python -m batch.ml_score --reconciled
```

N'utiliser `--reconciled` qu'après vérification effective des offsets, des rejets et des jointures ; c'est une déclaration opérateur, non une validation automatique.

## 16. Monitoring

### Spark UI

L'interface de suivi Spark est accessible pendant l'exécution
du pipeline à l'adresse :

```text
http://localhost:4040
```

Elle permet de consulter :

- Les jobs et stages.
- Les requêtes streaming.
- La durée des micro-batches.
- Le débit d'entrée et de traitement.
- Le nombre de transactions traitées.
- Les métriques du watermark.
- Les métriques de l'état Spark.
- Les plans d'exécution SQL.

### État du cluster Kafka

```bash
docker compose --profile kafka ps
```

### Vérification du topic transactions

```bash
docker exec kafka-1 \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --describe \
    --topic transactions
```

### Vérification du topic alertes

```bash
docker exec kafka-1 \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:19092 \
    --describe \
    --topic alertes
```

### Consultation des offsets Kafka

```bash
docker exec kafka-1 \
    /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka-1:19092 \
    --topic transactions \
    --time -1
```

### Ressources utilisées

```bash
docker stats --no-stream
```

## 17. Tests et validation

### 17.1. Tests unitaires

Les tests du producteur et des règles sont disponibles dans :

```text
tests/test_producer.py
tests/test_fraud_rules.py
```

Exécution :

```bash
python -m pytest \
    tests/test_producer.py \
    tests/test_fraud_rules.py -q
```

Résultat obtenu :

```text
36 passed
```

Ces tests ont également été exécutés avec succès depuis
un clone du dépôt GitHub dans l'environnement Python
de développement.

### 17.2. Test de bout en bout

Le fichier tests/test_streaming_e2e.py valide le fonctionnement
des quatre règles sur le pipeline Kafka-Spark actif.

Démarrer Kafka et Spark avec un checkpoint dédié à la validation :

```bash
PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 pyspark-shell" \
python -m streaming.main \
    --starting-offsets latest \
    --checkpoint "$HOME/paytanja_data/checkpoints/validation_e2e"
```

Après initialisation de la source Kafka, exécuter dans
un autre terminal :

```bash
PAYTANJA_E2E_CHECKPOINT="$HOME/paytanja_data/checkpoints/validation_e2e" \
python -m pytest tests/test_streaming_e2e.py -v -s
```

### Résultats obtenus

| Indicateur | Résultat |
|---|---:|
| Transactions contrôlées | 12 |
| Alertes attendues | 4 |
| Alertes obtenues | 4 |
| Alertes uniques | 4 |
| Doublons observés | 0 |
| Règles validées | 4/4 |

Le test contrôle notamment :

- Une transaction normale.
- Une transaction au seuil exact de 10 fois la moyenne.
- Un montant anormal.
- Les cinq premières transactions d'une rafale.
- La sixième transaction dans un micro-batch ultérieur.
- Un voyage impossible.
- Un commerçant à risque.

Cette validation concerne les scénarios contrôlés du test.

Elle ne constitue pas une évaluation statistique globale
de la précision et du rappel.

### 17.3. Test de récupération après redémarrage

Le fichier tests/test_streaming_restart_e2e.py valide
la conservation des offsets et de l'état métier de Spark.

Le scénario comprend trois phases.

#### Phase 1 — Préparation

Démarrer Spark avec un checkpoint dédié à la validation
du redémarrage.

Dans le terminal des tests :

```bash
export PAYTANJA_E2E_CHECKPOINT="$HOME/paytanja_data/checkpoints/validation_restart"

PAYTANJA_RESTART_PHASE=prepare \
python -m pytest tests/test_streaming_restart_e2e.py -v -s
```

Cinq transactions d'une même carte sont publiées et traitées.

#### Phase 2 — Transaction pendant l'arrêt

Arrêter Spark de manière contrôlée avec Ctrl+C.

Vérifier son arrêt complet :

```bash
ps -ef | grep '[s]treaming.main'
```

Puis publier la sixième transaction pendant l'arrêt :

```bash
PAYTANJA_RESTART_PHASE=offline \
python -m pytest tests/test_streaming_restart_e2e.py -v -s
```

#### Phase 3 — Récupération

Redémarrer Spark avec exactement le même checkpoint.

Exécuter ensuite :

```bash
PAYTANJA_RESTART_PHASE=verify \
python -m pytest tests/test_streaming_restart_e2e.py -v -s
```

### Résultats obtenus

| Indicateur | Résultat |
|---|---|
| Historique conservé | OK |
| Transaction publiée pendant l'arrêt | Traitée |
| Règle déclenchée | rafale |
| Score obtenu | 0.6 |
| Alertes attendues | 1 |
| Alertes obtenues | 1 |
| Republications observées | 0 |
| Lag final | 0 |

Ce test valide la récupération après un arrêt contrôlé.

Un crash brutal pendant un micro-batch n'a pas fait l'objet
d'une validation équivalente.

### 17.4. Tests Student 2 et validation du pipeline complet

Les tests unitaires et d'intégration vérifient Cassandra, Bronze,
Silver, le contrôle qualité, Gold, le DAG, l'évaluation, le dashboard
et le modèle MLlib. Les commandes détaillées sont disponibles dans
les guides techniques (section 24).

```bash
python -m pytest -q tests/test_cassandra_sink.py tests/test_bronze.py tests/test_bronze_alerts.py tests/test_silver.py tests/test_data_quality.py tests/test_gold.py tests/test_daily_stage.py tests/test_evaluation.py tests/test_dashboard.py tests/test_ml_score.py
```

| Contrôle final (20/12/2026) | Résultat |
|---|---:|
| Transactions Kafka et Bronze uniques | 3 503 |
| Transactions Cassandra pour les cartes vérifiées | 3 503 |
| Cartes Cassandra vérifiées | 464 |
| Identités manquantes / supplémentaires | 0 / 0 |
| Erreurs latest-20 | 0 |
| Alertes Bronze uniques | 477 |
| Rejets transactions / alertes orphelines | 0 / 0 |
| Transactions Silver uniques | 3 503 |
| Fraudes injectées / transactions signalées | 418 / 444 |
| Lignes Gold KPIs jour/ville | 12 |
| Références Gold uniques | 500 |

Pendant l'arrêt du détecteur, 501 transactions supplémentaires ont
été confirmées en 20 secondes (25,04 tx/s). Après reprise avec les
mêmes checkpoints, le lag du détecteur est revenu à zéro sur les six
partitions. Aucun doublon ni perte n'a été observé dans ce scénario.

Trois exécutions manuelles du DAG ont terminé avec quatre tâches en
Success. Le dernier rejeu sans nouvelle donnée a conservé les nombres
de lignes et les empreintes SHA-256 des valeurs métier des cinq tables
Bronze transactions, Bronze alertes, Silver et Gold.

[Validation End-to-End complète](docs/end_to_end.md)

## 18. Performances et benchmarks

Six benchmarks ont été réalisés afin de comparer différentes
configurations du pipeline Spark.

### 18.1. Résultats de latence de détection

| Configuration | Moyenne (s) | P95 (s) | Alertes sous 5 s (%) |
|---|---:|---:|---:|
| V1 initiale | 4,624 | 8,340 | 66,29 |
| V1 optimisée | 5,486 | 17,704 | 67,28 |
| V1 optimisée — essai complémentaire | 7,220 | 18,754 | 36,41 |
| V2 local[4] | 9,171 | 26,990 | 32,68 |
| V2.1 local[2] | 8,619 | 18,439 | 18,66 |
| V2.2 RocksDB Changelog | 8,789 | 15,576 | 11,15 |

### 18.2. Latence estimée de publication Kafka

| Configuration | Moyenne (s) | P95 (s) | Alertes sous 5 s (%) |
|---|---:|---:|---:|
| V1 initiale | 5,858 | 9,745 | 44,52 |
| V1 optimisée | 5,735 | 18,488 | 64,98 |
| V1 optimisée — essai complémentaire | 7,832 | 21,156 | 31,17 |
| V2 local[4] | 9,531 | 27,344 | 29,97 |
| V2.1 local[2] | 8,886 | 18,695 | 15,61 |
| V2.2 RocksDB Changelog | 9,134 | 15,877 | 9,68 |

### 18.3. Définition des mesures

La latence de détection correspond à :

```text
detected_at - timestamp_transaction
```

La latence estimée de publication correspond à :

```text
timestamp_Kafka_alerte - timestamp_transaction
```

Le timestamp Kafka ne représente pas nécessairement
l'instant exact d'écriture côté broker.

Cette mesure ne correspond pas non plus à la latence
de réception par une application cliente.

### 18.4. Version retenue

La V1 optimisée est retenue pour la suite du projet.

Cette version supprime les actions Spark redondantes
dans les micro-batches.

Elle présente la meilleure latence moyenne estimée
de publication observée :

```text
5,735 secondes
```

Ainsi que la meilleure proportion d'alertes publiées
en moins de 5 secondes :

```text
64,98 %
```

La V1 initiale présente néanmoins une meilleure latence
moyenne de détection et de meilleures latences extrêmes.

La V1 optimisée est retenue comme compromis entre
la simplicité du pipeline et les indicateurs de publication.

Les conditions des benchmarks ne sont pas strictement
identiques. Ces résultats ne permettent donc pas d'isoler
rigoureusement l'effet de chaque optimisation.

### 18.5. Débit du producteur

Un benchmark de 120 secondes a notamment donné :

| Indicateur | Résultat |
|---|---:|
| Transactions soumises | 3001 |
| Transactions confirmées | 3001 |
| Transactions échouées | 0 |
| Messages en attente | 0 |
| Débit confirmé | 25,00 tx/s |
| Transactions frauduleuses injectées | 334 |
| Taux réel de fraude | 11,13 % |

L'objectif minimal de 20 transactions par seconde
a été atteint dans les six benchmarks.

L'objectif d'une latence inférieure à 5 secondes pour
l'ensemble des alertes n'est pas atteint.

L'étude expérimentale détaillée est disponible ici :

[Évaluation des performances streaming](docs/benchmark_streaming.md)

### 18.6. Mesures du pipeline intégré

Sur les 217 alertes du run normal du 20 décembre 2026 (hors rattrapage) :

| Mesure (ms) | Détection Spark | Timestamp Kafka |
|---|---:|---:|
| Moyenne | 3 251,20 | 3 318,88 |
| P95 approché | 4 946,62 | 5 065,96 |
| Maximum | 10 768,08 | 11 131,30 |
| Alertes sous 5 secondes | 207/217 (95,39 %) | 206/217 (94,93 %) |

Le timestamp Kafka CreateTime estime la publication et ne mesure pas
l'acquittement du broker. L'objectif de cinq secondes est atteint en
moyenne mais pas pour toutes les alertes.

## 19. Gestion des checkpoints

Le checkpoint par défaut du streaming est :

```text
~/paytanja_data/checkpoints/fraud_streaming_v1
```

Le checkpoint par défaut du script de démonstration est :

```text
~/paytanja_data/checkpoints/student1_demo_v1
```

Les checkpoints permettent de conserver :

- Les offsets Kafka.
- Les micro-batches validés.
- L'historique des transactions.
- L'état des opérateurs Spark.
- Les informations de déduplication.

Lors d'un redémarrage avec un checkpoint existant,
Spark reprend la progression enregistrée.

L'option starting-offsets est utilisée lors de l'initialisation
d'une nouvelle requête sans checkpoint existant.

Il est recommandé d'utiliser des checkpoints distincts pour :

- Les démonstrations.
- Les tests fonctionnels.
- Les tests de redémarrage.
- Les benchmarks.
- Les configurations expérimentales incompatibles.

La suppression ou la recréation des topics Kafka peut rendre
un ancien checkpoint incompatible avec les nouveaux offsets.

Il ne faut pas supprimer les checkpoints ou les volumes
Kafka sans mesurer les conséquences sur la récupération
et l'historique des données.

## 20. Contrat de données et intégration

Le contrat de données définit les interfaces entre
la partie streaming et la partie stockage et analytique.

Il contient notamment :

- Le schéma des transactions Kafka.
- Le schéma des alertes Kafka.
- Les types de données.
- Les clés de partitionnement.
- Les identifiants de déduplication.
- Les formats temporels.
- Les conventions de stockage.
- Les conventions d'évaluation.
- Les interfaces pour les références Gold.

Document de référence :

[Contrat de données Student 1 / Student 2](docs/data_contract.md)

### Principes d'intégration

La partie stockage conserve toutes les transactions,
y compris celles qui ne génèrent aucune alerte.

L'identifiant tx_id permet de relier les transactions
aux alertes correspondantes.

Une transaction peut posséder plusieurs alertes.

Les jointures et agrégations évitent donc la
multiplication artificielle des transactions et des montants.

L'identifiant alert_id permet d'identifier de manière
déterministe les alertes correspondant à un même
couple transaction-règle.

Les mécanismes de stockage et de déduplication sont implémentés et
validés dans les scénarios testés de la partie Student 2.

### Stockage Cassandra et Iceberg

Cassandra utilise un nœud dans dc_tanger (RF 1, LOCAL_ONE).
La table paytanja.transactions_by_card est partitionnée par carte_id et
triée par event_time_us décroissant puis tx_id croissant.

```sql
CONSISTENCY LOCAL_ONE;
SELECT * FROM paytanja.transactions_by_card
WHERE carte_id = 'CARD_0165' LIMIT 20;
```

En production, RF 3 et LOCAL_QUORUM sont recommandés. LIMIT 20 limite
la lecture et non la taille des partitions.

Le catalogue Hadoop Iceberg conserve les transactions brutes, les
transactions validées et les rejets. Les écritures MERGE par tx_id et
coordonnées Kafka permettent la reprise idempotente. Les alertes Bronze
sont dédupliquées par alert_id. Les checkpoints sont indépendants et
les commits Cassandra et Iceberg ne forment pas une transaction atomique
distribuée.

### Traitements Silver, qualité et Gold

Silver conserve une ligne par transaction, enrichie par les alertes et
les quatre règles sans multiplier les montants. Le contrôle qualité
vérifie schéma, unicité, montants, dates, scores, labels et cohérence
des comptes d'alertes. Toute violation bloquante empêche Gold.

| Table Gold | Contenu |
|---|---|
| paytanja.gold.kpis_daily | KPIs par jour UTC et ville : transactions, montants MAD, transactions suspectes, alertes par règle |
| paytanja.gold.card_means | Moyenne par carte, nombre de transactions, référence observée ou provisoire |

Le DAG paytanja_daily est planifié à 02:00 UTC : drain_alerts → silver
→ quality → gold. Gold vérifie le snapshot Silver validé avant
publication. Un rejeu ne crée pas de doublons métier.

| Jour UTC | Transactions | Montant total MAD | Alertes |
|---|---:|---:|---:|
| 2026-12-19 | 1 501 | 971 886,25 | 217 |
| 2026-12-20 | 2 002 | 1 300 717,66 | 260 |
| Total | 3 503 | 2 272 603,91 | 477 |

### Évaluation des règles

Les labels de simulation ne correspondent pas toujours
exactement aux transactions sur lesquelles une règle
doit se déclencher.

Dans un scénario de rafale, les premières transactions
peuvent être labellisées comme appartenant au scénario
frauduleux sans dépasser le seuil de déclenchement.

Ces différences doivent être prises en compte dans le calcul
et l'interprétation de la précision et du rappel.

Résultats par règle sur les 3 503 transactions Silver du test final :

| Règle | TP | FP | TN | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Montant anormal | 35 | 0 | 3468 | 0 | 100 % | 100 % | 100 % |
| Rafale | 150 | 150 | 3045 | 158 | 50,00 % | 48,70 % | 49,34 % |
| Voyage impossible | 39 | 67 | 3397 | 0 | 36,79 % | 100 % | 53,79 % |
| Commerçant à risque | 36 | 0 | 3467 | 0 | 100 % | 100 % | 100 % |
| Global | 260 | 184 | 2901 | 158 | 58,56 % | 62,20 % | 60,32 % |

### Analyse critique (10 points)

1. Le test traite 3503 transactions synthétiques dont 418 fraudes injectées.
2. Montant anormal réussit sur les montants injectés de ce scénario ; la qualité de la référence Gold influence son seuil.
3. La rafale signale 150 fraudes ; les cinq premiers paiements d'une séquence peuvent être étiquetés avant que le seuil métier soit atteint.
4. Voyage impossible a un rappel de 100 % mais une précision de 36,79 % ; une transaction légitime peut aussi sembler incompatible.
5. Le commerçant à risque atteint 100 % ici, résultat dépendant de la liste et du processus d'injection simulé.
6. Globalement, 260 des 418 fraudes sont détectées, mais 184 transactions normales sont signalées.
7. Une alerte d'une autre règle peut être fausse pour cette règle et correcte globalement ; l'union compte chaque transaction une seule fois.
8. Un taux élevé de vrais négatifs ne suffit pas à juger la détection en présence de classes déséquilibrées.
9. Le rattrapage des flux a été vérifié avant de déclarer l'évaluation réconciliée ; le programme d'évaluation ne le garantit pas à lui seul.
10. La graine fixe du générateur, le watermark et les moyennes Gold influencent les mesures ; il faut plusieurs scénarios indépendants avant généralisation.

### Bonus : dashboard et modèle MLlib

Le dashboard Streamlit consomme Kafka alertes et affiche les
indicateurs, la latence, les graphiques et les filtres par règle,
ville et score. L'historique de référence reste Iceberg Bronze.

Le modèle MLlib est une forêt aléatoire pondérée (30 arbres, profondeur
5, seuil 0,5). La séparation chronologique utilise 2 802 transactions
d'entraînement et 701 de test, dont 70 frauduleuses.

| Méthode sur le même test | Précision | Rappel | F1 |
|---|---:|---:|---:|
| MLlib pondéré | 21,30 % | 65,71 % | 32,17 % |
| Règles métier | 53,16 % | 60,00 % | 56,38 % |

Le modèle reste une expérience hors ligne : il améliore le rappel sur
ce test mais augmente les faux positifs. Les règles métier restent
utilisées pour la détection temps réel.

## 21. Limites connues

- L'objectif de latence inférieur à 5 secondes n'est pas
  satisfait systématiquement.
- Les performances dépendent des ressources matérielles
  et de l'environnement d'exécution local.
- Les benchmarks ne présentent pas des conditions
  expérimentales strictement identiques.
- Les références Gold sont statiques pendant une exécution ; leur
  actualisation nécessite un redémarrage contrôlé.
- Les données sont simulées et ne représentent pas tous
  les comportements frauduleux réels.
- Les événements trop tardifs peuvent être ignorés.
- La livraison des alertes reste at-least-once.
- Le test de redémarrage couvre un arrêt contrôlé.
- Les tests réalisés ne prouvent pas l'absence absolue
  de doublons dans toutes les situations de panne.
- L'installation complète sur une machine indépendante
  reste à valider.
- Le catalogue Iceberg local et Cassandra RF 1 ne sont pas hautement
  disponibles.
- Le batch ne garantit pas une borne commune atomique entre les flux.
- Le modèle MLlib évalué sur des données synthétiques ne constitue pas
  une validation indépendante et les scores ne sont pas calibrés.

## 22. Arrêter les services

Pour arrêter Spark exécuté manuellement :

```text
Ctrl+C
```

Pour arrêter uniquement les trois brokers Kafka :

```bash
docker compose --profile kafka stop kafka-1 kafka-2 kafka-3
```

Les données Kafka et les checkpoints ne sont pas supprimés.

Ne pas utiliser docker compose down -v pour un arrêt
ordinaire, car cette option peut supprimer les volumes
du projet.

Pour arrêter les traitements Student 2, attendre la fin des tâches
actives, puis arrêter le dashboard et Airflow avec Ctrl+C dans leurs
terminaux respectifs. Arrêter Cassandra sans supprimer son volume :

```bash
docker compose --profile cassandra stop cassandra-1
```

## 23. Collaboration Git et reproductibilité

Dépôt du projet :

https://github.com/rihabbouhmouh/PayTanja

La branche main contient les fonctionnalités des deux étudiantes et leur intégration.

Pour le développement collaboratif, les branches suivantes
peuvent être utilisées :

| Branche | Utilisation |
|---|---|
| main | Version commune stable |
| student1/... | Évolutions du streaming |
| student2/... | Développement du stockage et du batch |
| integration/... | Travaux d'intégration |

Les évolutions devront être testées et relues avant
leur fusion dans main.

Le fichier .gitattributes impose notamment des fins
de lignes LF pour améliorer la compatibilité Windows/Linux.

Les secrets, mots de passe et tokens GitHub ne doivent
jamais être enregistrés dans le dépôt.

Les données générées, les logs et les checkpoints locaux
ne doivent pas être ajoutés au contrôle de version.

## 24. Documentation

| Document | Description |
|---|---|
| [data_contract.md](docs/data_contract.md) | Contrat de données et interfaces d'intégration |
| [benchmark_streaming.md](docs/benchmark_streaming.md) | Protocole expérimental, performances et analyse critique |
| [cassandra.md](docs/cassandra.md) | Schéma et cohérence Cassandra |
| [storage.md](docs/storage.md) | Sink et reprise du stockage |
| [iceberg.md](docs/iceberg.md) | Catalogue Iceberg |
| [bronze.md](docs/bronze.md) | Historique Bronze transactions |
| [bronze_alerts.md](docs/bronze_alerts.md) | Historique Bronze alertes |
| [silver.md](docs/silver.md) | Transformation Silver |
| [data_quality.md](docs/data_quality.md) | Contrôle qualité bloquant |
| [gold.md](docs/gold.md) | KPIs et moyennes |
| [gold_streaming.md](docs/gold_streaming.md) | Intégration Gold et streaming |
| [airflow.md](docs/airflow.md) | Orchestration quotidienne |
| [evaluation.md](docs/evaluation.md) | Évaluation des règles |
| [dashboard.md](docs/dashboard.md) | Dashboard Streamlit |
| [ml_score.md](docs/ml_score.md) | Score MLlib |
| [end_to_end.md](docs/end_to_end.md) | Validation intégrale et résultats |

## 25. État d'avancement

| Composant | Statut |
|---|---|
| Cluster Kafka KRaft | Validé |
| Topics et réplication | Validés |
| Générateur de transactions | Validé |
| Producteur Kafka | Validé |
| Débit minimal de 20 tx/s | Atteint |
| Spark Structured Streaming | Validé |
| Quatre règles de fraude | Validées |
| Gestion de l'état et checkpoints | Validée sur les scénarios testés |
| Tests unitaires Student 1 | 36 réussis |
| Test de bout en bout | Réussi |
| Test de redémarrage contrôlé | Réussi |
| Benchmarks | Réalisés et documentés |
| Latence inférieure à 5 secondes | Non atteinte systématiquement |
| Script de lancement | Validé localement |
| Contrat de données | Documenté |
| Clonage du dépôt GitHub | Validé |
| Cassandra | Validé |
| Iceberg Bronze/Silver/Gold | Validées |
| Airflow | Validé (3 runs manuels réussis) |
| Contrôle qualité bloquant | Validé |
| Évaluation globale | Réalisée |
| Référence Gold dans le streaming | Validée |
| Dashboard Streamlit (bonus) | Validé |
| MLlib hors ligne (bonus) | Validé sur les données testées |
| Intégration complète | Validée le 20 décembre 2026 |
| Pseudonymisation / Flink SQL | Non implémentés |

## 26. Conclusion

La partie Student 1 fournit un pipeline autonome et fonctionnel
de génération, d'ingestion et de détection de fraude bancaire
en temps réel.

Le cluster Kafka, le producteur, les quatre règles de fraude
et le pipeline Spark Structured Streaming ont été validés
dans les conditions de test présentées.

Les tests confirment également la récupération des offsets
et de l'état métier après un arrêt contrôlé.

L'objectif de débit est atteint, tandis que la latence
inférieure à 5 secondes n'est pas garantie pour toutes
les alertes.

La partie Student 2 complète ce pipeline par un stockage Cassandra,
un historique Iceberg Bronze, Silver et Gold, un traitement quotidien
Airflow avec contrôle qualité bloquant, un dashboard et une évaluation
des règles et du modèle MLlib.

La validation intégrée a réconcilié 3 503 transactions et 477 alertes
uniques sans perte ni doublon observé dans le scénario de reprise
contrôlée. Les 500 références Gold ont été produites et le rejeu du
batch a confirmé l'idempotence des valeurs métier.

---

## Contexte académique

- **Projet :** PayTanja — Détection de fraude bancaire en temps réel
- **Formation :** Master Sécurité IT et Big Data
- **Établissement :** Faculté des Sciences et Techniques de Tanger
- **Année universitaire :** 2026–2027
- **Student 1 :** Rihab Bouhmouch
- **Student 2 :** Hafsa ELHOUAOUI
- **Type de projet :** Mini-projet académique réalisé en binôme
