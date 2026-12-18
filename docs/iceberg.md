# Phase 3 — Fondation Apache Iceberg

## Catalogue partagé

Le module `batch.spark_session` expose `create_spark(app_name)`,
`initialize_namespaces(spark)` et `warehouse_path()`. Créer une session
par application, avant toute autre session Spark, et l'arrêter dans un
bloc finally. L'initialisation exécute CREATE NAMESPACE IF NOT EXISTS.
Les noms complets suivent la convention `paytanja.<couche>.<table>`.
Les tables de test sont réservées à `paytanja.validation.probe_<id>`.

| Paramètre | Valeur |
|---|---|
| Catalogue | paytanja |
| Classe | org.apache.iceberg.spark.SparkCatalog |
| Type | hadoop |
| Entrepôt | PAYTANJA_WAREHOUSE, par défaut ~/paytanja_data/warehouse |
| Extension SQL | org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions |
| Fuseau SQL | UTC |
| Exécution locale | local[2], deux partitions de mélange |
| bronze | Historique brut futur |
| silver | Transactions nettoyées futures |
| gold | Indicateurs et références futurs |

Le catalogue utilise le système de fichiers natif de WSL sans serveur
supplémentaire. Utiliser un chemin Linux absolu, pas une URI, dans la
variable d'environnement. Le module le transforme en URI file pour Spark.
Le chemin par défaut dépend du compte Linux. Pour le futur ordonnanceur,
fixer explicitement le même chemin absolu sur toutes les tâches, avec les
mêmes droits d'accès, le même code et les mêmes versions. Exécuter les
tâches Spark dans WSL ou monter le répertoire dans chaque conteneur au
**même chemin absolu**. Les métadonnées peuvent contenir des URI absolues.
Un volume distinct ou un autre répertoire personnel crée une autre vue du
catalogue. Aucun accès depuis Airflow n'a été testé pendant cette phase.

[HadoopCatalog](https://iceberg.apache.org/javadoc/1.12.0/org/apache/iceberg/hadoop/HadoopCatalog.html)
suppose un renommage atomique du système de fichiers. Conserver un seul
écrivain par table. Deux MERGE simultanés peuvent entrer en conflit et
aucune contrainte d'unicité physique ne protège tx_id. Sérialiser les
écritures, y compris reprises et recalculs manuels. Après un conflit,
relire l'état de la table avant de rejouer. Un catalogue local file ne
fournit pas de coordination entre hôtes. Sauvegarder ensemble données,
manifestes et métadonnées. Aucun nettoyage de snapshots n'est automatique
dans le projet. Ne pas modifier ni déplacer manuellement les fichiers.

## Exécution reproductible

Python 3.12, Java 21, PySpark 4.1.4, Scala 2.13 et Iceberg 1.12.0.
Exemple depuis le poste WSL validé. Adapter l'activation et le chemin du
dépôt sur un autre poste. Le premier téléchargement utilise Maven Central.

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PAYTANJA_WAREHOUSE="$HOME/paytanja_data/warehouse"
export PYSPARK_SUBMIT_ARGS="--driver-memory 768m --conf spark.jars.ivy=$HOME/.local/share/paytanja/ivy --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 pyspark-shell"
python -m batch.spark_session
python tests/iceberg_e2e.py
```

Le dernier script crée une nouvelle table de validation au format v2.
Il insère TX001 puis utilise une vue temporaire comme source du MERGE.
Spark 4.1 refuse une liste d'alias de colonnes directement sur la source
du MERGE. Le lot contient TX001 et TX002 et est appliqué trois fois. Le
test impose une ligne puis deux, deux et deux, et vérifie les valeurs,
le schéma et les microsecondes. Il affiche le nom de la table en fin
d'exécution. Conserver le nom court pour le second processus.

```bash
# Exemple de la table locale validée. Adapter le nom après un nouveau test.
python tests/iceberg_e2e.py --verify probe_b5b3781e88b7
```

Cette commande ouvre une JVM distincte et ne crée ni table ni namespace.
Elle compare les deux lignes attendues, les fichiers actifs et le premier
snapshot en lecture historique. Vérifier que les identifiants d'application
diffèrent. Les tests conservent les tables. Exécuter les deux commandes
sans option Python -O. Ces tests locaux ne font pas partie de la CI légère.

## Résultats locaux du 18 décembre 2026

Table `paytanja.validation.probe_b5b3781e88b7`. Écriture par
`local-1797608871931`, relecture par `local-1797608897219`.
Le schéma comporte tx_id STRING, montant DECIMAL(18,2) et event_time
TIMESTAMP. À la reprise les montants étaient 12,30 et 45,67 et les
instants UTC 1767225600000001 et 1767225600000002 microsecondes Unix.

| Opération | Snapshot | Lignes | Fichiers actifs |
|---|---|---:|---:|
| INSERT | 2786862075938206766 | 1 | 1 |
| MERGE | 4873947195088530433 | 2 | 2 |
| Rejeu 1 | 2350219394688490406 | 2 | 2 |
| Rejeu 2 | 3684377182198374038 | 2 | 2 |

Les quatre snapshots indiquent append. Les deux rejeux ont créé des
métadonnées sans ajouter de fichier de données ni de ligne logique.
La lecture VERSION AS OF du premier snapshot a renvoyé TX001 uniquement.
Les métadonnées courantes sont dans metadata/v5.metadata.json.
Le premier essai interrompu par l'erreur d'alias a conservé sa table
`probe_5eecbbee63dd` dans validation. Les trois couches restent vides.

## Conception proposée pour Bronze, non implémentée

1. Garder le DataFrame Kafka original dans `streaming/storage.py` avant
   `select_valid`. Préserver les octets exacts de key et value, topic,
   partition, offset et ajouter timestamp Kafka et timestampType lors de
   la lecture. Distinguer heure Kafka, heure événementielle et ingestion.
   Conserver les deux labels injectés pour l'évaluation, jamais comme
   entrées des règles. Aucun watermark de détection.
2. Avant le filtrage, journaliser chaque occurrence brute avec une clé
   stable (source, topic, partition, offset). Prévoir des écritures
   idempotentes pour ce journal et pour les rejets. Conserver les octets
   illisibles et les motifs. Ainsi les doublons de transport et les conflits
   restent traçables même si la table des transactions est unique par tx_id.
3. Dédupliquer les candidats valides du lot par UUID avant le MERGE.
   Respecter la première identité acceptée par le stockage existant.
   Comparer empreinte et contenu également avec l'historique Bronze pour
   détecter un identifiant réutilisé avec un contenu différent. Envoyer
   les conflits en quarantaine. MERGE sur tx_id avec insertion des absents
   uniquement. Une réservation SQLite ne prouve aucune écriture distante.
4. En cas de succès Cassandra suivi d'un échec Iceberg, propager l'erreur
   jusqu'à Spark. Au redémarrage, rejouer le lot complet, y compris les
   upserts Cassandra identiques, les journaux et le MERGE. Contrôler
   indépendamment les identifiants, les offsets et les rejets dans chaque
   destination. Tester aussi une panne après le MERGE avant le commit Spark.
   Chaque table a ses propres commits. Aucune atomicité distribuée ni
   garantie exactement une fois de bout en bout n'est établie.
5. Pour migrer, arrêter proprement la requête Cassandra et sauvegarder
   ensemble son checkpoint et son index. Relever par partition les offsets
   déjà validés, les bornes Kafka disponibles et une borne de rattrapage.
   Préparer une nouvelle racine et un checkpoint distinct pour le flux
   double. Amorcer et contrôler l'index avec les identités existantes,
   sans modifier l'original. Relire depuis les premiers offsets disponibles
   avec des écritures idempotentes. Comparer les plages et les identités
   jusqu'à la borne, puis continuer avec ce même nouveau checkpoint.
   Ne pas réutiliser l'ancien checkpoint en espérant que startingOffsets
   relira l'historique. Si Kafka a expiré des messages, signaler les trous,
   chercher une archive brute et bloquer la déclaration de complétude.
   Cassandra et les empreintes SQLite ne reconstruisent pas les labels.

Codex a assisté la configuration du catalogue, les essais de reprise,
l'analyse des snapshots et la rédaction. Les mesures concernent un seul
écrivain local et deux transactions de test.
