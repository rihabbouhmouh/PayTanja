# Phase 4 — Historique Bronze des transactions

La commande `python -m streaming.storage` lance une seule requête locale
indépendante de la détection. Elle traite le topic Kafka transactions en
micro-lots avec foreachBatch, écrit dans Cassandra et persiste l'historique
dans le [catalogue Hadoop](iceberg.md). Aucun watermark, aucun appel aux
règles de fraude. Les alertes ne sont pas consommées.

## Démarrage et rattrapage

Préparer [les services et le schéma Cassandra](storage.md) et le topic à six
partitions, facteur de réplication trois et min ISR deux. Arrêter la requête
Cassandra seule avant de migrer. Ne pas lancer deux écrivains sur ces tables.

Sous Ubuntu WSL, utiliser Python 3.12, Java 21, PySpark 4.1.4, Scala 2.13,
confluent-kafka 2.16.2 et cassandra-driver 3.30.1. Exemple local, chemins à
adapter sur un autre poste. Le script d'activation est propre au poste.

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PAYTANJA_WAREHOUSE="$HOME/paytanja_data/warehouse"
export PAYTANJA_STORAGE_V2_ROOT="$HOME/paytanja_data/storage_v2"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$HOME/.local/share/paytanja/ivy --conf spark.sql.adaptive.enabled=false --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 pyspark-shell"

# Rattraper les données disponibles puis quitter
python -m streaming.storage --available-now

# Pour poursuivre le traitement continu avec le même checkpoint
python -m streaming.storage
```

Les paramètres KAFKA_BOOTSTRAP_SERVERS, PAYTANJA_STORAGE_TOPIC,
CASSANDRA_HOST, CASSANDRA_PORT et CASSANDRA_DC restent disponibles.
L'option --root désigne la racine du mode choisi. En mode combiné,
PAYTANJA_STORAGE_ROOT désigne uniquement l'ancienne racine à importer
(par défaut ~/paytanja_data/storage_v1). Le mode historique
`--cassandra-only` conserve son propre checkpoint. Ne jamais utiliser
la racine du détecteur. Pour un arrêt contrôlé, attendre la validation
du micro-lot puis interrompre la requête. Réutiliser le même environnement.

## Migration et rétention

1. Conserver intégralement l'ancienne racine. Relever les derniers offsets
   validés dans son checkpoint s'il existe. Confirmer que le cluster et le
   topic sont bien ceux de v1, qui n'enregistrait que le nom du topic.
2. Au lancement, le client interroge les bornes Kafka [début, fin exclusive)
   sans consommer de messages. Les bornes initiales, l'identité de la source
   (cluster et UUID du topic), l'entrepôt et le keyspace sont consignés
   dans bronze_source de storage_v2/audit.sqlite3. Une nouvelle incarnation
   du topic impose une nouvelle racine. Garder la même destination Cassandra.
3. La première initialisation v2 copie uniquement les réservations d'identité
   de v1 en lecture seule si cette racine existe. Elle ne copie aucun offset.
   Spark repart des messages encore disponibles avec earliest puis reprend
   sur storage_v2/checkpoint. failOnDataLoss reste activé.
4. Comparer les bornes, les offsets des commits et les coordonnées brutes.
   Un début supérieur à zéro signale une plage antérieure indisponible.
   Une rétention expirée, un ancien topic supprimé ou une compaction peuvent
   rendre des messages irrécupérables. Rechercher une archive brute, signaler
   les lacunes et ne pas reconstruire les labels à partir de Cassandra.
5. Sauvegarder ensemble index SQLite et checkpoint, requête arrêtée.
   Une réservation n'atteste jamais le succès d'une écriture distante.
   Ne pas retirer une table, l'index ou le checkpoint indépendamment.

Le 18 décembre 2026, les six partitions de transactions étaient toutes à
[0,0). Aucune racine v1 de production n'existait sur ce poste. Le traitement
borné a créé le checkpoint v2 et les trois tables vides, sans jeu de test
en production. Aucune lacune d'offset observable sur le topic courant.
Le rattrapage non vide a été validé séparément sur des données isolées.

## Tables et sémantique de reprise

Les tables Iceberg v2 sont créées par CREATE TABLE IF NOT EXISTS. Le module
ne migre pas automatiquement un schéma incompatible. Chaque table garde
source_id, topic, kafka_partition, kafka_offset, kafka_timestamp,
kafka_timestamp_type, kafka_key et payload binaires pour les deux derniers
champs, ainsi que ingested_at en UTC.

| Table sous paytanja.bronze | Identité du MERGE | Contenu |
|---|---|---|
| raw_transactions | source, topic, partition, offset | Chaque occurrence, y compris rejeux publiés à de nouveaux offsets et messages illisibles |
| transactions | tx_id | Première transaction valide, 11 champs du contrat, event_time UTC, event_time_us et empreinte |
| quarantine | source, topic, partition, offset | Message original et motif de rejet |

Le timestamp ISO source est conservé. Le montant est lu directement en
Decimal et stocké en DECIMAL(38,18). Les valeurs non représentables sans
arrondi sont mises en quarantaine et restent disponibles en octets bruts.
Les deux labels injectés sont conservés, sans servir à détecter la fraude.

Le pilote collecte au plus environ 500 petites transactions par déclenchement
de 10 secondes. Le tri par coordonnées fixe l'ordre dans le lot, sans ordre
global Kafka. Les empreintes historiques Iceberg et SQLite permettent de
mettre en quarantaine un même UUID avec un contenu différent. Les doublons
identiques sont regroupés avant le MERGE des transactions. Le premier
enregistrement valide est conservé. Chaque MERGE utilise uniquement
WHEN NOT MATCHED THEN INSERT. La désactivation du cache du catalogue et
le rafraîchissement des tables de contrôle évitent les lectures périmées
entre sessions Spark.

Les upserts Cassandra précèdent les MERGE du journal brut, des rejets puis
des transactions. Aucun MERGE pour une liste vide. Les erreurs remontent
à Spark. Après un échec partiel, les écritures déjà visibles ne sont pas
annulées. La reprise rejoue le lot complet, y compris les upserts identiques.
Le checkpoint ne progresse qu'après retour du rappel. Les tables et les
deux systèmes ne forment pas une transaction distribuée. Aucune garantie
exactement une fois globale. Un seul écrivain local, index SQLite croissant
et lectures de contrôle Iceberg à surveiller. Les requêtes concurrentes et
le dimensionnement à grande échelle restent à évaluer.

## Tests locaux et résultats

```bash
python -m pytest -p no:cacheprovider -q tests/test_producer.py tests/test_fraud_rules.py tests/test_cassandra_sink.py tests/test_bronze.py
python -u tests/bronze_e2e.py
```

Le second script crée un topic et un keyspace test_bronze_<id> et une
racine ~/paytanja_data/bronze_tests/<id> avec entrepôt et checkpoints
séparés. Il conserve les artefacts. Deux exceptions sont intentionnelles,
l'une à l'entrée du MERGE des transactions, l'autre juste après toutes les
écritures. Le test vérifie l'absence du commit 0 dans les deux cas, puis
le succès du rejeu. Une interruption contrôlée et une publication pendant
l'arrêt testent ensuite la reprise. Les fichiers v1 sont comparés par SHA-256.

Exécution 39355a3927be. Les 1 808 occurrences correspondent à 1 804 UUID
acceptés, deux doublons identiques et deux rejets (JSON malformé et conflit).
Les UUID concordent exactement avec Cassandra. Les coordonnées, les octets,
les horodatages Kafka et les champs des transactions ont été comparés aux
entrées. Le test de débit a livré 1 800 messages en 59,97 s et attendu le
dernier commit Spark à 64,91 s, soit 27,73 tx/s. Le rapprochement final
est hors chronométrage. Le détecteur n'était pas exécuté en parallèle.

| Table | Snapshots | Fichiers actifs | Octets actifs |
|---|---:|---:|---:|
| raw_transactions | 12 | 10 | 93 631 |
| transactions | 11 | 10 | 237 145 |
| quarantine | 3 | 1 | 4 362 |

Un rejeu peut ajouter un snapshot sans ajouter de ligne. Une partition
d'entrée par petit MERGE limite la fragmentation mais les fichiers restent
petits. Prévoir ultérieurement une stratégie de maintenance et de rétention.
Aucune compaction ni expiration des snapshots dans cette phase.

L'entrepôt isolé occupait 1 593 344 octets et sa racine storage_v2
466 944 octets. Minimum observé de mémoire disponible dans WSL pendant le
test réussi, 1 567 Mio sur 7 790 Mio. JVM Spark observée jusqu'à 1 051 068 Kio
de mémoire résidente. Ces mesures sont échantillonnées.

Codex a assisté la conception, l'implémentation, la vérification des reprises
et les mesures locales. Les tests complets restent locaux hors CI.
