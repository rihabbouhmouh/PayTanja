# PayTanja - Détection de fraude en temps réel

## Présentation

PayTanja est un mini-projet Big Data visant à concevoir
un pipeline de détection de fraude bancaire en temps réel,
à partir de transactions de paiement entièrement simulées.

## Objectifs

- Générer au minimum 20 transactions par seconde.
- Détecter les transactions suspectes en moins de 5 secondes.
- Publier les alertes de fraude en temps réel.
- Consulter les 20 dernières transactions par carte.
- Conserver un historique fiable et sans doublons.
- Produire des indicateurs de risque quotidiens.
- Évaluer la précision et le rappel des règles de détection.

## Technologies

| Technologie | Rôle |
|---|---|
| Python | Génération des transactions |
| Apache Kafka | Ingestion et transport des événements |
| Spark Structured Streaming | Détection de fraude en temps réel |
| Apache Cassandra | Consultation rapide des transactions |
| Apache Iceberg | Stockage historique et analytique |
| Apache Airflow | Orchestration des traitements batch |
| Docker Compose | Déploiement de l'infrastructure |
| Git et GitHub | Collaboration et versionnement |

## Architecture

```mermaid
flowchart LR
    P[Producteur Python] --> K[Kafka Transactions]
    K --> S[Spark Structured Streaming]
    S --> A[Kafka Alertes]
    S --> C[Cassandra]
    S --> B[Iceberg Bronze]
    B --> AF[Airflow]
    AF --> SI[Iceberg Silver]
    SI --> G[Iceberg Gold]
    G -. Moyenne par carte .-> S
```

## Règles de détection

### Règles obligatoires

- Montant anormal : montant supérieur à 10 fois
  la moyenne habituelle de la carte.
- Rafale : plus de 5 transactions de la même carte
  en une minute.

### Règles bonus envisagées

- Voyage impossible.
- Commerçant à risque.

Le champ fraude_injectee est réservé exclusivement
à l'évaluation des performances.

## Répartition du travail

### Partie 1 - Streaming et détection

- Générateur Python.
- Configuration Kafka.
- Spark Structured Streaming.
- Règles de détection de fraude.
- Publication des alertes.
- Modélisation Cassandra.
- Mesure de la latence.

### Partie 2 - Stockage et traitement batch

- Iceberg Bronze et MERGE.
- Checkpoints et gestion des doublons historiques.
- DAG Airflow.
- Tables Silver et Gold.
- Contrôle qualité.
- Évaluation de la précision et du rappel.

### Travail commun

- Intégration des composants.
- Jointure entre le flux et la table Gold.
- Tests de redémarrage.
- Documentation et rapport.
- Préparation de la soutenance.

## Structure du projet

| Dossier | Description |
|---|---|
| producer/ | Génération des transactions |
| streaming/ | Traitement temps réel |
| cassandra/ | Schéma de stockage Cassandra |
| batch/ | Traitements analytiques |
| airflow/ | DAG et orchestration |
| scripts/ | Scripts de configuration |
| tests/ | Tests et validation |
| docs/ | Documentation technique |

## Installation

Instructions à compléter après validation
de l'infrastructure Docker Compose.

## Choix techniques

Les choix relatifs aux partitions Kafka, aux clés,
au watermark, à la cohérence Cassandra et à la mise
à jour de la référence Gold seront documentés
et justifiés pendant le développement.

## Utilisation de l'intelligence artificielle

Des assistants IA sont utilisés pour accompagner
la compréhension, la structuration, le développement
et la documentation du projet.

Les résultats seront vérifiés et testés par le binôme.

## Équipe

Projet académique réalisé en binôme.

Date limite : avant le 10 janvier 2027.

## État du projet

En cours de développement.
