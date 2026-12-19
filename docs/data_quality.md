# Contrôle qualité bloquant — Phase 7

## Objectif

`batch/data_quality.py` contrôle indépendamment la table
`paytanja.silver.transactions` avant tout calcul Gold. Il ne modifie pas
Silver et n'efface aucune anomalie. Il lit le snapshot courant (branche main)
via le mécanisme de lecture de Silver.

## Contrôles critiques

| Code | Vérification |
|---|---|
| schema_errors | Types exacts Silver, y compris DECIMAL(38,18), colonnes manquantes |
| timezone_not_utc | Le fuseau de la session Spark doit être UTC |
| transaction_id | UUID canonique non nul |
| duplicate_tx_id | Occurrences surnuméraires de tx_id non nuls |
| required_identifiers | carte_id et commercant_id non nuls, non vides |
| amount | Montant strictement positif |
| currency_city | MAD et six villes du générateur |
| coordinates | Latitude et longitude dans les limites géographiques |
| event_date | ISO 8601 avec fuseau explicite, instant, jour UTC et microsecondes cohérents |
| injection_labels | Booléen réel et type de fraude cohérent (NULL pour une transaction normale) |
| alert_count | De 0 à 4, égal au nombre de drapeaux de règle vrais |
| alert_flag | Drapeau global cohérent avec le nombre d'alertes |
| max_score | Score maximal identique au maximum des scores de règles |
| score_<règle> | Score dans [0,1], NULL si et seulement si absence d'alerte |
| empty_silver | Par défaut, absence totale de transactions = erreur bloquante |
| missing_snapshot | Aucune publication Gold sans snapshot Silver identifiable |

Les scores NaN et infinis sont rejetés. Un score de zéro reste valide
si une alerte a effectivement été émise. Aucun seuil de montant maximal
n'est imposé : les transactions anormalement élevées sont justement l'objet
du détecteur. Les dates futures de plus de cinq minutes sont rejetées
(tolérance au décalage d'horloge pour notre générateur temps réel).
La liste des villes correspond au générateur actuel ; si son contrat évolue,
adapter la validation.

Les prédicats sont compilés en expressions Spark SQL. Les compteurs de
violations sont calculés dans une agrégation distribuée, sans collecter les
transactions dans le driver. Une ligne peut déclencher plusieurs règles ;
la somme des compteurs n'est donc pas un nombre de transactions uniques.
Un schéma incompatible ou un fuseau incorrect bloque avant l'évaluation
des expressions métier. Les colonnes supplémentaires sont autorisées.

## Rapport et orchestration

`validate_silver(spark)` imprime une ligne JSON préfixée `DATA_QUALITY`
avec table, snapshot_id, row_count, schema_errors, violations et passed.
Elle renvoie le dictionnaire uniquement en cas de succès et lève une
`DataQualityError` sinon (rapport disponible dans `exc.report`).
Une lecture impossible, une table manquante ou une erreur Spark remontent
également : elles ne sont jamais interprétées comme un succès.

Le futur DAG devra chaîner Silver → DQ → Gold avec la règle de dépendance
all_success, sans masquer les exceptions. Il devra donner à Gold l'identifiant
du snapshot validé (ou effectuer à nouveau le contrôle dans le processus
Gold), afin de ne pas valider une version puis calculer sur une autre.
La Phase 7 apporte le verrou logique ; l'intégration dans le véritable DAG
et les jobs Gold est prévue aux phases suivantes.

Ce contrôle ne prouve pas que tous les événements Kafka ont été consommés,
ni que toutes les alertes tardives sont arrivées. Le rattrapage des flux
et la réconciliation des alertes orphelines restent des préconditions d'une
évaluation définitive. Ne pas expirer le snapshot validé avant usage par Gold.

## Exécution et tests

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --packages $PAYTANJA_PACKAGES pyspark-shell"
python -m pytest -q tests/test_data_quality.py
python -u tests/data_quality_e2e.py
```

Le test réel construit Silver via la transformation de Phase 6,
dans `~/paytanja_data/quality_tests/<id>`. Il valide une table correcte,
puis publie volontairement des données corrompues dans ce warehouse de
test uniquement : doublon, identifiant nul, montant négatif, date invalide,
labels incohérents et scores invalides. Il vérifie le blocage et la
conservation du snapshot antérieur, les erreurs de schéma, la table vide
et une nouvelle validation après correction. Aucun broker Kafka ou nœud
Cassandra n'est requis.

En exploitation, après avoir produit Silver et réconcilié les flux :

```bash
python -m batch.data_quality
```

Le processus termine avec un code non nul si le contrôle échoue.
Il ne lance ni Gold ni Airflow directement.

## Assistance IA

ChatGPT a aidé à préparer le code, les tests et la documentation.
