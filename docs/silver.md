# Silver — transactions enrichies par les alertes

## Contrat

- Entrées : `paytanja.bronze.transactions` et `paytanja.bronze.alertes`.
- Sortie : `paytanja.silver.transactions`, une ligne par `tx_id`.
- Conserver les treize colonnes métier de Bronze (y compris les deux labels
  d'injection, le timestamp original et l'instant UTC à la microseconde).
- Ajouter `jour` (DATE, UTC), `nb_alertes` (BIGINT), `alerte` (BOOLEAN),
  `score_max` (DOUBLE nullable), et pour chaque règle `r` :
  `alerte_r` (BOOLEAN) et `score_r` (DOUBLE nullable).
  Les suffixes sont `montant_anormal`, `rafale`, `voyage_impossible` et
  `commercant_risque`. Une absence d'alerte a un score NULL, pas zéro :
  une véritable alerte de score zéro reste une alerte.
- Les données brutes et métadonnées Kafka restent dans Bronze.
  Les montants restent DECIMAL(38,18), sans conversion en DOUBLE.

## Nettoyage et publication

Les doublons métier identiques sont supprimés (`distinct` sur les colonnes
utiles, pas sur les coordonnées Kafka). Les doublons contradictoires, valeurs
obligatoires invalides, labels incohérents, montants négatifs, dates incohérentes
et scores hors [0,1] bloquent la publication plutôt que d'être silencieusement
supprimés. Bronze conserve les messages écartés à l'ingestion dans ses tables
de quarantaine. Le contrôle qualité indépendant Silver → Gold sera ajouté
dans la phase suivante.

Une agrégation des alertes par tx_id précède la jointure gauche, pour conserver
les transactions sans alerte et éviter les multiplications de lignes. Les labels
ne déterminent jamais les colonnes d'alerte. La date est celle de l'événement,
non celle de sa réception.

Le job fixe séparément les snapshots Iceberg courants des deux sources et
reconstruit l'intégralité de Silver. En cas de succès, il crée la table ou
remplace toutes ses lignes dans un commit Iceberg (overwrite), jamais un append.
La répétition du job sur les mêmes sources donne les mêmes lignes, même si
Iceberg crée éventuellement de nouveaux fichiers/snapshots. Une alerte tardive
peut modifier une transaction ancienne lors du prochain job. Une alerte orpheline
est conservée en Bronze et comptée dans le log, pas transformée en transaction.

Les snapshots des deux entrées **ne constituent pas une transaction atomique
inter-tables** : lancer ce traitement après avoir rattrapé les offsets Bronze
et ceux du détecteur. La présence d'une ligne sans alerte signifie uniquement
« aucune alerte observée dans le snapshot » ; elle ne prouve pas une absence
définitive de fraude. Les métriques de rappel ne sont définitives qu'après
réconciliation temporelle des flux. Airflow devra gérer cette orchestration.

Hypothèses : une seule instance Silver à la fois et pas d'expiration des
snapshots sources pendant le traitement. La reconstruction complète est simple
et déterministe pour le TP, mais coûteuse sur un historique volumineux ; une
évolution incrémentale devra gérer les jours affectés par les arrivées tardives.
Pas de suppression automatique des anciens snapshots.

## Exécution WSL

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --packages $PAYTANJA_PACKAGES pyspark-shell"
python -m pytest -q tests/test_silver.py
python -u tests/silver_e2e.py
```

Le test crée un entrepôt indépendant dans `~/paytanja_data/silver_tests/<id>`.
Il ne nécessite aucun conteneur ni accès aux topics de production. Il vérifie
une source vide, doublons, plusieurs règles, score zéro, labels, date UTC,
idempotence, alertes tardives/orphelines et blocage des conflits.

Pour exécuter sur le vrai warehouse, uniquement après ingestion des transactions
et alertes et vérification du rattrapage des flux :

```bash
python -m batch.silver
```

Ne pas changer le warehouse de production pour utiliser le dossier d'un test.

## Assistance IA

ChatGPT a aidé à produire le code, les tests et la documentation.
