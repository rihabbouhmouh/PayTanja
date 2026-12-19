# Intégration Gold → Spark Streaming

Cette modification est proposée à la revue des deux membres du binôme,
car elle concerne `streaming/main.py` (Student 1). Elle ne change pas les
quatre règles, le schéma de leur état, les topics, le watermark ou le trigger.

## Architecture

```mermaid
flowchart LR
    B["Silver validé"] --> G[("Iceberg Gold : card_means")]
    G -. "snapshot statique au démarrage" .-> S["Spark Structured Streaming"]
    K[("Kafka transactions")] --> S
    S --> A[("Kafka alertes")]
```

Un argument `--reference-source gold` active la jointure flux–table statique
demandée par le sujet. Le mode JSON reste volontairement le défaut des anciens
scripts de Student 1 pour préserver leur compatibilité. Pour la soutenance
intégrée, utiliser explicitement le mode Gold.

En mode Gold, le catalogue Hadoop Iceberg, le warehouse local et
les extensions Spark sont exactement ceux de `batch.spark_session`.
Le programme lit `paytanja.gold.card_means`, sélectionne un snapshot,
contrôle sa validité puis enrichit le flux avec `carte_id, montant_moyen`.
Une table absente, vide ou invalide bloque le démarrage ; aucun fallback JSON
silencieux. La liste de commerçants à risque reste en JSON.

## Première exécution sur le warehouse principal

Dans Ubuntu WSL (après démarrage Kafka dans PowerShell) :

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PAYTANJA_WAREHOUSE="$HOME/paytanja_data/warehouse"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --conf spark.hadoop.fs.defaultFS=file:/// --packages $PAYTANJA_PACKAGES pyspark-shell"
```

Initialiser les références JSON seulement si nécessaire :

```bash
if [ ! -f "$HOME/paytanja_data/reference/card_means.json" ] || [ ! -f "$HOME/paytanja_data/reference/risky_merchants.json" ]; then
    python scripts/init_reference.py
fi
python -m batch.gold --bootstrap
```

Le bootstrap est idempotent et ne remplace pas les moyennes Gold existantes.
Il crée des références provisoires pour les cartes du générateur (500).
Il ne crée pas encore Silver. Le pipeline de stockage transactions,
l'ingestion des alertes et le DAG doivent alimenter Silver avant le calcul
quotidien des moyennes observées.

Pour un **nouveau run de démonstration Gold**, sur les nouveaux événements
publiés après l'initialisation du lecteur : arrêter un éventuel détecteur
JSON actif avant de lancer :

```bash
python -u -m streaming.main \
  --reference-source gold \
  --starting-offsets latest \
  --checkpoint "$HOME/paytanja_data/checkpoints/gold_demo_v1"
```

Attendre l'initialisation du lecteur Kafka puis lancer le producteur dans un
autre terminal (même environnement Spark). Le log doit afficher
`Gold card reference snapshot=<id>` et `Reference : gold`.
Le mode latest ne garantit pas le traitement des anciens messages ; ce
démarrage n'est donc pas une réconciliation historique. Ne pas utiliser
deux détecteurs en même temps sur le même flux. Pour reprendre un checkpoint
d'un run Gold existant, réutiliser exactement son chemin, sans le supprimer.

## Actualisation quotidienne

Choix : redémarrage propre après le batch, plutôt que relire Gold à chaque
micro-batch. Cela évite une lecture Iceberg supplémentaire par micro-batch.

1. Arrêter la production temporairement et laisser le détecteur terminer les
   offsets déjà publiés. Vérifier les commits et offsets ; ne pas supposer
   la vidange du simple fait d'avoir arrêté le producteur.
2. Arrêter proprement le détecteur (Ctrl+C) en gardant le checkpoint.
3. Laisser le stockage Bronze rattraper Kafka, puis lancer le DAG quotidien.
   Attendre Gold réussi (contrôle qualité obligatoire).
4. Relancer le détecteur **avec le même checkpoint Gold**, le même entrepôt
   et `--reference-source gold`. Il charge le nouveau snapshot.
5. Reprendre le producteur. Les offsets et l'historique d'état sont conservés ;
   les transactions déjà en mémoire gardent leur moyenne d'origine.

La table statique d'une requête déjà lancée reste liée à son snapshot initial.
L'arrêt/redémarrage n'est pas encore automatisé par Airflow ; c'est une
procédure d'exploitation documentée. Si une panne laisse un micro-batch
non validé, il faut le récupérer avec l'ancienne référence avant la mise à
jour quotidienne ; un changement de référence pendant un replay peut changer
les décisions. Le test ci-dessous ne prouve pas un exactly-once Kafka lors
d'une panne ni la migration d'un ancien checkpoint JSON vers Gold.

## Test intégré isolé

```bash
python -u tests/gold_streaming_e2e.py
```

Le test utilise un warehouse et un checkpoint isolés dans
`~/paytanja_data/gold_streaming_tests/`. Il remplace uniquement la source Kafka
par des fichiers JSON et le sink Kafka par Parquet, mais utilise le même
plan de jointure, le même watermark et le même détecteur stateful que le
pipeline normal. Il initialise Gold avec une moyenne de 10 MAD, exécute
cinq transactions de la même carte, puis calcule une nouvelle moyenne
de 100 MAD via le vrai batch Gold. Il vérifie qu'un redémarrage avec le même
checkpoint conserve le compteur de rafale et emploie le nouveau seuil.

Ce test ne modifie pas les topics Kafka, Cassandra ou le warehouse principal.
La reprise Kafka et la réconciliation Cassandra/Iceberg doivent encore être
testées lors de la validation de bout en bout.

IA : assistance à l'intégration, aux tests et à la documentation ; revue
du code commun par les deux étudiants avant merge.
