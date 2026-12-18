# Historique Bronze des alertes — Phase 5

Le traitement indépendant ne modifie ni le moteur de fraude ni sa publication Kafka.
Il consomme le topic `alertes` et utilise le catalogue Hadoop Iceberg déjà configuré.
Par défaut, le mode Structured Streaming **AvailableNow** traite les offsets disponibles
puis s'arrête (préparation du DAG quotidien). Le consommateur d'alertes ne participe
pas à la latence de publication des alertes dans Kafka.

## Tables et contrat

- `paytanja.bronze.alertes` : une alerte logique par `alert_id`. Les onze champs
  de l'alerte sont conservés, dont `details` sous forme d'objet JSON sérialisé
  (chaîne), `montant` et `score` en DOUBLE conformément au producteur.
  `timestamp` et `detected_at` conservent leurs valeurs textuelles, et
  `event_time` et `detection_time` contiennent les instants UTC typés.
- `paytanja.bronze.raw_alertes` : chaque occurrence Kafka, clé et payload binaires
  exacts, topic, incarnation de source, partition, offset, horodatage Kafka
  et instant d'ingestion.
- `paytanja.bronze.quarantine_alertes` : les mêmes métadonnées brutes et un motif.

L'identifiant doit correspondre à SHA-256 de `tx_id:regle`, et la clé Kafka
doit correspondre à cet identifiant. Le score est fini, entre 0 et 1 inclus.
Les quatre règles existantes sont acceptées. Les labels de fraude injectée ne sont
pas requis. Une alerte sans transaction Bronze correspondante n'est pas rejetée :
elle pourra être rapprochée dans Silver une fois la transaction reçue.

## Idempotence et reprise

Chaque lot est borné à 500 offsets, trié par topic/partition/offset pour sélectionner
la première occurrence d'une alerte dans ce lot. Le premier contenu accepté et
commité est conservé ; les replays avec un autre `detected_at` et le même contenu
substantiel sont des doublons logiques, pas des conflits. Une réévaluation avec
score/détails différents est conservée dans les données brutes et signalée comme
conflit en quarantaine, sans écraser la première alerte. L'empreinte inclut les
données de l'alerte hors `detected_at`, et les détails JSON triés.

Les tables brutes et de quarantaine sont dédupliquées par
`(source_id, topic, kafka_partition, kafka_offset)`, tandis que la table
`alertes` utilise un MERGE insertion-only sur `alert_id`.
Les erreurs d'écriture remontent à Spark. Le checkpoint ne valide le micro-lot
qu'après retour réussi du callback. Il n'y a pas de transaction atomique entre
les tables : une lecture intermédiaire peut observer un lot partiellement écrit.

Le répertoire persistant par défaut `~/paytanja_data/alerts_v1` contient
`checkpoint/` et `alert_source.json` à conserver ensemble. Le manifeste fixe
l'incarnation Kafka et le warehouse, et refuse des changements silencieux.
La perte de messages due à la rétention Kafka n'est pas récupérable ici.
Un verrou local protège le même répertoire contre deux lancements CLI simultanés.
Respecter un seul écrivain par table, y compris avec des répertoires différents.
Aucune suppression automatique ni expiration de snapshots n'est mise en place.

## Exécution locale

Depuis PowerShell, vérifier que les trois brokers Kafka sont démarrés avec le
profil kafka et que le topic alertes existe. Si nécessaire, le créer avec le
script existant `scripts/create_topics.sh` dans un environnement disposant de
Docker, ou via Docker Desktop :

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --if-not-exists --topic alertes --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```

Depuis Ubuntu WSL, avec les versions validées et les connecteurs présents :

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PAYTANJA_WAREHOUSE="$HOME/paytanja_data/warehouse"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --packages $PAYTANJA_PACKAGES pyspark-shell"
python -m batch.bronze_alerts
```

Relancer la même commande après production de nouvelles alertes ; les offsets
commités sont repris. L'option `--continuous` laisse le job actif.
L'option `--topic` et `--root` permet les tests isolés. Les variables
`PAYTANJA_ALERTS_TOPIC`, `PAYTANJA_ALERTS_ROOT`, `PAYTANJA_WAREHOUSE` et
`KAFKA_BOOTSTRAP_SERVERS` sont également utilisables.

Ne pas démarrer le mode continu simultanément avec le job quotidien sur les mêmes
tables. Éviter de lancer plusieurs JVM si la RAM WSL est limitée.

## Validation

```bash
python -m pytest -q tests/test_bronze_alerts.py
python -u tests/bronze_alerts_e2e.py
```

Le test d'intégration crée un topic et un warehouse isolés dans
`~/paytanja_data/alert_tests/<run>` et ne nécessite pas Cassandra.
Il injecte volontairement un échec après le MERGE, reprend le même checkpoint,
publie des messages supplémentaires à l'arrêt du traitement puis vérifie
les identifiants, payloads, quarantaines et absence de doublon.
Il n'efface aucun artefact et ne fournit pas de mesure de performance du système
intégré. Les alertes de test utilisent le format produit par le détecteur, pas
un lancement complet de celui-ci.

Les tests unitaires sont couverts par GitHub Actions. Les tests Kafka/Iceberg
restent à exécuter sur le poste équipé de ces services et des JAR.
Le prochain traitement Silver devra attendre que les offsets des alertes et
transactions soient rapprochés avant de calculer les faux négatifs définitifs.

## Assistance IA

ChatGPT a aidé à préparer le code, les tests et la documentation. Les résultats
de validation doivent être ceux des exécutions réellement effectuées.
