# Cassandra pour PayTanja

Le profil `cassandra` lance uniquement `cassandra-1`. Le profil `kafka`
reste indépendant. La version [Apache Cassandra 5.0.9](https://cassandra.apache.org/_/download.html)
est une version stable avec une [image officielle](https://hub.docker.com/_/cassandra)
épinglée au correctif. Le conteneur fournit Java et cqlsh. Le tas JVM de
1 Gio limite la consommation en développement, mais la mémoire totale du
processus peut dépasser cette valeur.

## Installation depuis la racine du dépôt

Utiliser Docker Compose 5.6.1 (version testée) et Python 3 pour les tests.
Sous Ubuntu, remplacer `python` par `python3` si nécessaire.

```sh
docker compose --profile cassandra config --services
docker compose --profile cassandra up -d --no-deps --wait --wait-timeout 210 cassandra-1
docker exec cassandra-1 nodetool status
docker exec cassandra-1 cqlsh -f /schema.cql
docker exec cassandra-1 cqlsh -e "DESCRIBE KEYSPACE paytanja"
docker port cassandra-1
```

Attendre l'état healthy avant d'appliquer le fichier CQL monté en lecture
seule. Le contrôle interroge system.local. Vérifier un seul nœud UN (Up,
Normal) dans dc_tanger. Le volume nommé `paytanja_cassandra-data` conserve
les données dans `/var/lib/cassandra`. Les créations IF NOT EXISTS sont
réexécutables mais ne migrent pas un schéma déjà présent.

## Lecture des 20 dernières opérations

```sql
CONSISTENCY LOCAL_ONE;
SELECT * FROM paytanja.transactions_by_card
WHERE carte_id = 'TEST_PHASE1_A' LIMIT 20;
```

Chaque partition correspond à une carte. Le futur producteur de données
Cassandra devra convertir l'instant UTC en microsecondes Unix entières
(équivalent Spark unix_micros), sans arrondi flottant. Le bigint préserve
les microsecondes du JSON que le type timestamp en millisecondes perdrait.
Le tri est décroissant, puis croissant sur le UUID en cas d'égalité.
Le montant est un decimal. Les deux labels restent réservés à l'évaluation
dans le stockage analytique.

Une réécriture identique avec la même clé complète conserve une seule ligne.
Un tx_id réutilisé avec une autre carte ou date peut créer une autre ligne.
LIMIT 20 limite la lecture, pas la taille des partitions. Aucune expiration
automatique. En production, mesurer leur croissance et étudier un découpage
temporel avec lecture des périodes précédentes pour compléter les 20 lignes.

## Tests et reprise contrôlée

Le script autonome utilise uniquement la bibliothèque standard et cqlsh.
Il réserve TEST_PHASE1_A (25 lignes) et TEST_PHASE1_B (1 ligne).
Les données fixes restent disponibles pour la démonstration. Ne pas
utiliser ces identifiants pour les mesures du projet.

```sh
python -B tests/test_cassandra_schema.py
docker compose --profile cassandra restart --no-deps -t 120 cassandra-1
docker inspect -f "{{.State.Health.Status}}" cassandra-1
```

Répéter la commande inspect jusqu'à healthy. Vérifier ensuite les données
sans réinsertion ni réapplication du schéma.

```sh
docker exec cassandra-1 nodetool status
python -B tests/test_cassandra_schema.py --verify-only
```

Les contrôles comparent les lignes complètes et leur ordre, y compris
deux transactions à la même microseconde. Le scénario couvre un redémarrage
du conteneur. La perte du volume et la reprise Spark restent hors périmètre.

## Cohérence et limites

NetworkTopologyStrategy place une réplique dans dc_tanger. LOCAL_ONE
exige une réponse locale pour chaque lecture et écriture. Ce choix
s'applique à la session cqlsh. Chaque nouveau client, y compris le futur
sink, doit définir sa propre cohérence. Une panne du nœud interrompt le
service et la perte du volume peut entraîner une perte définitive.

En production, envisager trois répliques sur des nœuds distincts par
datacenter et LOCAL_QUORUM en lecture et écriture (deux réponses sur trois)
pour obtenir un recouvrement local des quorums en tolérant une panne.
Mesurer le coût en latence. Prévoir sauvegardes, réparations, authentification
et chiffrement. Le port hôte est limité à 127.0.0.1:9042. Les autres
conteneurs du réseau Compose peuvent joindre le service.

## Assistance IA

Codex a aidé à concevoir le schéma, configurer Compose, rédiger les tests et
exécuter les vérifications locales. La revue de l'équipe reste à faire.
