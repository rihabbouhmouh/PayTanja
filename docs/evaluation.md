# Évaluation des règles de fraude

## Contrat et méthode

Le job `batch/evaluation.py` contrôle la qualité de Silver et lit exactement le snapshot
Iceberg validé, sans écriture dans les tables. Toutes les matrices sont calculées dans
une seule agrégation Spark, après le contrôle qualité. La population correspond à
l'intégralité de ce snapshot (pas uniquement au dernier jour).

Pour chaque règle `r`, la vérité positive est
`fraude_injectee = true AND type_fraude_injectee = r` et la prédiction est
`alerte_<r>`. Pour la mesure globale, les deux colonnes utilisées sont
`fraude_injectee` et `alerte`. Les labels d'injection ne servent qu'à évaluer
les alertes déjà produites, jamais à détecter ou calculer la référence Gold.

| | Vérité positive | Vérité négative |
|---|---|---|
| Alerte | TP | FP |
| Pas d'alerte | FN | TN |

Précision = TP / (TP + FP) ; rappel = TP / (TP + FN) ;
F1 = 2 TP / (2 TP + FP + FN). Un dénominateur nul donne N/A (JSON null),
pas une performance de zéro ou de 100 %. Le support est TP + FN.
Une alerte de score zéro reste une alerte. Les alertes multiples d'une transaction
ne sont pas additionnées dans la mesure globale. Les faux positifs par règle
incluent les fraudes d'un autre type si elles déclenchent cette règle.

## Exécution

Dans Ubuntu WSL, réutiliser l'environnement déjà installé :

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --packages $PAYTANJA_PACKAGES pyspark-shell"
python -m batch.evaluation --output "$HOME/paytanja_data/reports/evaluation.json"
```

Exécuter après le DAG quotidien réussi, en utilisant le même catalogue/warehouse.
Le rapport inclut le snapshot ID, la période UTC, la population, les quatre matrices,
la matrice globale, les métriques et dix lignes d'analyse critique générées à partir
des résultats. Les mesures sont provisoires tant que les offsets du générateur,
du détecteur et des deux sinks Bronze n'ont pas été rapprochés, que les événements
tardifs ne sont pas traités et que Silver n'a pas été reconstruit.
L'option `--reconciled` enregistre seulement une déclaration explicite de l'opérateur,
après ces vérifications ; elle ne déclenche aucun contrôle Kafka automatique.
La présence d'un snapshot Silver valide ne prouve pas l'exhaustivité des alertes.

## Validation isolée

```bash
python -m pytest -q tests/test_evaluation.py
python -u tests/evaluation_e2e.py
```

Le test d'intégration crée un warehouse distinct sous
`~/paytanja_data/evaluation_tests/` et utilise huit transactions artificielles.
Les résultats attendus ci-dessous ne sont **pas des mesures du détecteur réel**.

| Règle | TP | FP | TN | FN | Précision | Rappel |
|---|---:|---:|---:|---:|---:|---:|
| montant_anormal | 1 | 1 | 5 | 1 | 50 % | 50 % |
| rafale | 1 | 1 | 5 | 1 | 50 % | 50 % |
| voyage_impossible | 1 | 0 | 7 | 0 | 100 % | 100 % |
| commercant_risque | 0 | 1 | 6 | 1 | 0 % | 0 % |
| global | 4 | 1 | 1 | 2 | 80 % | 66,67 % |

Le test vérifie aussi un rerun en lecture seule, les dénominateurs nuls
et le refus d'un snapshot corrompu. Aucun besoin de démarrer Kafka,
Cassandra ou Airflow pour ce test. Les tests unitaires sont intégrés à CI.

Pour le rapport universitaire, conserver la sortie obtenue sur le pipeline complet
avec données générées par le producteur et adapter l'analyse critique aux résultats
réels. Les labels synthétiques ne prouvent pas une fraude bancaire réelle.
La latence doit être mesurée séparément sur le streaming.

Assistance IA : aide à la conception, au code, aux tests et à la documentation ;
les résultats réels et leur interprétation doivent être vérifiés par le binôme.
