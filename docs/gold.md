# Gold — indicateurs quotidiens et référence de détection

## Tables

`paytanja.gold.kpis_daily` : une ligne par (`jour` UTC, `ville`).

| Colonne | Signification |
|---|---|
| jour, ville | Clé métier |
| nb_transactions | Nombre de transactions uniques |
| montant_total | Somme des montants MAD (DECIMAL, pas DOUBLE) |
| nb_transactions_suspectes | Nombre de transactions déclenchant au moins une règle |
| nb_alertes_total | Somme des nombres d'alertes |
| nb_alertes_<règle> | Une colonne pour chacune des quatre règles |
| source_snapshot_id | Snapshot Silver effectivement utilisé |

Une transaction peut déclencher plusieurs règles ; son montant est compté
une seule fois. Les règles sont agrégées à partir des booléens Silver, et non
par une jointure multipliant les lignes.

`paytanja.gold.card_means` : une ligne par carte disponible.

| Colonne | Type |
|---|---|
| carte_id | STRING |
| montant_moyen | DOUBLE |
| nb_transactions | BIGINT |
| date_calcul | TIMESTAMP UTC |
| source_reference | STRING : observee ou provisoire |
| source_snapshot_id | BIGINT nullable (NULL lors du bootstrap) |

### Politique de la moyenne

Calculer la moyenne sur tout l'historique Silver validé disponible au moment
du batch, en excluant les transactions ayant une alerte quelconque. Les
moyennes ne lisent ni fraude_injectee ni type_fraude_injectee. Si une carte
n'a aucune transaction non signalée, utiliser la valeur initiale du fichier
JSON de Student 1 et nb_transactions = 0. Une nouvelle carte sans référence
initiale mais avec un historique non signalé reçoit une moyenne observée.
Sans aucun de ces deux éléments, ne pas inventer de moyenne : la carte est
absente de la référence et comptabilisée dans cards_without_reference.
Les références initiales sont des paramètres synthétiques de simulation,
pas des moyennes mesurées.

Limites : une fraude manquée peut contaminer la moyenne, un faux positif
peut écarter une transaction normale, et un petit historique est peu fiable.
Il n'y a pas de filtre fondé sur la vérité terrain, ni de seuil minimal de
volume imposé. La référence est calculée avant les nouvelles décisions
streaming ; ne pas utiliser a posteriori les nouvelles moyennes pour
réécrire les alertes déjà émises.

## Exécution manuelle (Ubuntu WSL)

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --packages $PAYTANJA_PACKAGES pyspark-shell"
```

Pour la première initialisation uniquement, vérifier la présence de
`~/paytanja_data/reference/card_means.json` (500 cartes, générateur existant).
S'il manque, utiliser `python -m scripts.init_reference` après coordination
avec Student 1 ; ce script écrit aussi risky_merchants.json.

```bash
python -m batch.gold --bootstrap
```

Le bootstrap ne produit aucun KPI et n'écrase jamais une référence existante.
Il est indépendant de Silver/DQ car aucune transaction n'est encore utilisée.
Il ne doit pas être exécuté simultanément avec le batch quotidien.

Après rattrapage de Bronze, publication de Silver et réconciliation des flux :

```bash
python -m batch.gold
```

Le calcul vérifie DQ lui-même avant toute écriture. Il relit exactement le
snapshot Silver validé ; `--expected-snapshot-id <id>` permet au futur DAG
de refuser une version différente de celle du contrôle précédent.
Un échec DQ laisse les deux tables Gold intactes.
Les deux tables sont réécrites entièrement avec commits Iceberg séparés.
Un rejeu ne crée pas de doublons ; date_calcul est une métadonnée du nouveau
calcul et peut changer. Les données tardives corrigent les jours concernés
au prochain calcul. Un échec entre les deux commits peut laisser des versions
différentes ; comparer source_snapshot_id, relancer le batch avant utilisation.
Une seule instance Gold à la fois, ne pas expirer les snapshots utilisés.

## Intégration Student 1 (à coordonner)

Le streaming actuel lit une référence JSON. Le helper
`batch.gold.load_card_reference(spark)` renvoie une DataFrame statique Iceberg
avec carte_id et montant_moyen, valide son contenu et fixe son snapshot.
Aucun fichier de Student 1 n'est modifié dans cette phase.

Modification proposée après accord : dans le constructeur Spark existant
de streaming/main.py, conserver notamment RocksDB, UTC et les paramètres
streaming, et ajouter les propriétés Iceberg du module batch/spark_session.py :

```python
from batch.spark_session import CATALOG, EXTENSION, warehouse_path

# Ajouter sur le builder avant getOrCreate():
# .config("spark.sql.extensions", EXTENSION)
# .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
# .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
# .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse_path().as_uri())
```

Dans load_references, remplacer seulement la lecture du JSON des moyennes
(et le contrôle d'existence de ce fichier) par :

```python
from batch.gold import load_card_reference
means = load_card_reference(spark)
```

Conserver la lecture de risky_merchants.json, la jointure broadcast existante,
la gestion de l'état et le checkpoint ; adapter le message de log
« JSON provisoire ». Démarrer avec les JAR Kafka ET Iceberg compatibles,
le même PAYTANJA_WAREHOUSE que le batch. Après un batch Gold réussi et les
snapshots cohérents, arrêter proprement le détecteur puis le relancer avec
le même checkpoint pour charger la nouvelle référence. Tester cette migration
et les reprises sur un environnement isolé avant la soutenance.
La compatibilité de ce changement avec le checkpoint du détecteur réel
n'est pas encore validée.

## Tests

```bash
python -m pytest -q tests/test_gold.py
python -u tests/gold_e2e.py
```

Le test crée un warehouse et un JSON de référence indépendants sous
`~/paytanja_data/gold_tests/<id>`. Il vérifie le bootstrap, les KPIs,
les moyennes et références manquantes, l'indépendance des labels, le rejeu,
le blocage effectif du job Gold et la correction des données tardives.
Aucun Kafka, Cassandra ou Airflow nécessaire pour ce test.

## Assistance IA

ChatGPT a aidé à réaliser le code, les tests et cette documentation.
