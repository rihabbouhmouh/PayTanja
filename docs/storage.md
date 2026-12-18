# Phase 2 — Stockage Kafka vers Cassandra

La requête locale lit `transactions` indépendamment de la détection. Elle ne
consomme pas `alertes` et n'utilise ni watermark ni état du détecteur. Chaque
requête Spark gère ses propres offsets. Aucun groupe Kafka n'est imposé.

Depuis la phase 4, utiliser --cassandra-only pour le mode décrit ici. Le mode combiné est documenté dans [Bronze](bronze.md).

## Démarrage

Préparer [Cassandra](cassandra.md) et les trois brokers du profil kafka selon
le README (y compris les droits des volumes au premier lancement). Vérifier
le topic transactions, six partitions, réplication trois et min ISR deux.
Sous PowerShell à la racine du dépôt avec les volumes déjà initialisés :

```powershell
docker compose --profile kafka --profile cassandra up -d --no-recreate --wait kafka-1 kafka-2 kafka-3 cassandra-1
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic transactions
docker exec cassandra-1 cqlsh -f /schema.cql
```

Sous Ubuntu WSL, activer un environnement Python 3.12 avec Java 21, PySpark
4.1.4 et cassandra-driver 3.30.1. Les tests utilisent également confluent-kafka
2.16.2 et pytest 9.2.0. Exemple pour l'environnement local validé (le script
d'activation propre au poste ne fait pas partie du dépôt) :

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_SUBMIT_ARGS="--driver-memory 768m --conf spark.jars.ivy=$HOME/.local/share/paytanja/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 pyspark-shell"
python -m streaming.storage --cassandra-only
```

Lancer dans un terminal dédié. Pour un arrêt planifié, attendre la fin du
micro-lot puis utiliser Ctrl+C. Relancer exactement la même commande.
Le premier démarrage lit les offsets les plus anciens encore disponibles.
La reprise utilise le checkpoint avec failOnDataLoss activé. Dimensionner la
rétention Kafka pour couvrir les interruptions. La requête seule n'émet pas
de transactions.

| Variable | Valeur par défaut |
|---|---|
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092,localhost:9094,localhost:9095 |
| PAYTANJA_STORAGE_TOPIC | transactions |
| PAYTANJA_STORAGE_ROOT | ~/paytanja_data/storage_v1 |
| CASSANDRA_HOST | 127.0.0.1 |
| CASSANDRA_PORT | 9042 |
| CASSANDRA_DC | dc_tanger |

Les options --topic et --root priment sur les variables correspondantes.
Réserver une racine par couple cluster/topic et par destination. Ne jamais
partager cette racine entre requêtes concurrentes ou avec le détecteur.

## Contrat, contrôle et reprise

- Le micro-lot brut contient topic, partition, offset, clé et valeur binaires.
  Il reste accessible dans store_batch pour une future intégration Bronze.
- En local, le pilote collecte les petites transactions (cible de 500 offsets
  par déclenchement de deux secondes). Cette approche suppose des messages
  de taille contrôlée. Valider le dimensionnement avant toute montée en charge.
- Le parseur exige les champs du [contrat](data_contract.md), une clé UTF-8
  égale à carte_id, des identifiants renseignés, un UUID, un instant ISO avec
  fuseau et six décimales maximum, des coordonnées valides et un montant
  positif en MAD. Les labels sont contrôlés pour la cohérence du schéma et
  l'identité du message. Ils ne servent à aucune décision de détection et
  ne sont pas écrits dans Cassandra.
- Les montants sont lus directement en Decimal. Le calcul entier des
  microsecondes UTC évite les conversions via un flottant.
- Le répertoire contient checkpoint/ et audit.sqlite3. SQLite est fourni par
  Python. La table identities réserve le premier contenu valide par UUID
  (ordre des lots, puis partition et offset, sans présumer d'ordre global
  Kafka). Une empreinte SHA-256 couvre les champs normalisés du contrat.
  Une différence de carte, d'instant ou de contenu est mise en quarantaine.
  Les transactions identiques du même lot sont regroupées.
- La table quarantine conserve motif, clé et valeur brutes par topic,
  partition et offset. Protéger l'accès à ce fichier. Une erreur de lecture,
  de journalisation ou d'écriture empêche la validation du lot. Les rejets
  enregistrés permettent de poursuivre les autres écritures.
- Les réservations sont persistées avant Cassandra. Elles ne prouvent pas le
  succès des écritures. Une relecture identique réexécute les upserts afin
  de terminer un lot partiel. Une session, une requête préparée et un cluster
  par partition non vide, avec LOCAL_ONE. L'échec remonte à Spark.
- La garantie concerne les mêmes clés dans cette requête. Pas de transaction
  distribuée entre Kafka, SQLite et Cassandra. Les écritures externes ne
  sont pas couvertes. Sauvegarder ensemble le checkpoint et l'index à l'arrêt.
  L'index croît avec les UUID. Une autre stratégie est nécessaire en cluster.

## Limites de reprise et historique brut

Conserver ensemble `checkpoint/` (offsets et commits Spark) et
`audit.sqlite3` (identités et rejets), dans la même racine persistante.
Arrêter la requête avant une sauvegarde cohérente. Si le journal manque
alors que le dossier des commits existe, le démarrage échoue. Ce contrôle
ne détecte pas une copie obsolète de la base, un index vidé ou la perte du
checkpoint seul. Sans checkpoint, Spark relit les données encore disponibles
dans Kafka. Les données expirées ne peuvent pas être reconstituées par
l'index. Ne pas changer de cluster ou de destination avec la même racine.

Pour le futur historique Bronze, partir des octets Kafka de `batch` avant
`select_valid`, avec clé, topic, partition et offset. Le filtrage, le
regroupement par UUID et la projection Cassandra perdent des informations.
La quarantaine conserve intégralement les messages rejetés, y compris les
labels présents. Pour les messages acceptés, SQLite ne conserve que l'UUID
et l'empreinte. Les labels des transactions déjà traitées ne pourront être
récupérés que si la source brute est encore disponible. Prévoir une lecture
historique avec des offsets indépendants avant expiration des messages.

## Vérification

```bash
python -m pytest -q tests/test_cassandra_sink.py tests/test_producer.py tests/test_fraud_rules.py
python tests/storage_e2e.py
```

La CI exécute les tests unitaires avec uniquement pytest et cassandra-driver
comme dépendances directes. Le test complet reste local et nécessite aussi
Spark, le connecteur Kafka, les brokers et Cassandra.

Le second script crée un topic test_storage_<id> (6 partitions, RF 3), des
cartes TEST_<id> et une racine ~/paytanja_data/storage_tests/<id>. Aucun
nettoyage automatique. Un échec NoHostAvailable sur le port 1 est voulu.
Le script exige ensuite la reprise du lot 0, vérifie les lignes exactes,
arrête la requête, publie pendant l'arrêt et redémarre avec le même ID.
Le débit mesuré inclut la publication de 1 800 transactions à 30/s, la
consommation, les écritures et la dernière validation Spark. La comparaison
finale des lignes est hors chronométrage. Le test échoue sous 20 tx/s.

Pour examiner les rejets sans afficher de données brutes, adapter ROOT :

```bash
ROOT=~/paytanja_data/storage_v1
python - "$ROOT" <<'PY'
import sqlite3, sys
db = sqlite3.connect(f"file:{sys.argv[1]}/audit.sqlite3?mode=ro", uri=True)
print(db.execute("SELECT reason,count(*) FROM quarantine GROUP BY reason").fetchall())
PY
```

Codex a assisté la conception du chemin indépendant, l'implémentation,
les tests, les mesures locales et cette documentation. Le test de débit
n'exécute pas simultanément la détection de fraude.
