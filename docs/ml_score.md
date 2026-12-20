# Bonus : score appris avec Spark MLlib

## Objectif et périmètre

Une forêt aléatoire supervisée et pondérée apprend à estimer un score de fraude
entre 0 et 1 sur un snapshot de `paytanja.silver.transactions`. C'est un job
batch indépendant : il ne change ni les règles obligatoires, ni Gold, ni le DAG,
ni les offsets Kafka. Le score est une probabilité produite par le modèle, pas
une probabilité de fraude réelle calibrée. Aucune décision bancaire n'est prise.

```mermaid
flowchart LR
  S["Iceberg Silver"] --> Q["Contrôle qualité + snapshot"]
  Q --> P["Séparation chronologique"]
  P --> T["Train : passé"]
  P --> H["Test : futur"]
  T --> M["Pipeline MLlib : Random Forest pondéré"]
  M --> H
  H --> R["Scores + comparaison ML / règles"]
```

## Features et prévention du data leakage

| Donnée disponible à la transaction | Transformation |
|---|---|
| montant | log(1 + montant) |
| event_time (UTC) | heure du jour, sinus et cosinus |
| ville | StringIndexer + OneHotEncoder |
| commercant_id | StringIndexer + OneHotEncoder |

Les identifiants de transaction et de carte, les scores et flags des règles,
le type de fraude injectée et les agrégats Gold ne sont pas des features.
La cible de l'apprentissage supervisé est `fraude_injectee` (0/1). Le type
d'injection n'est pas utilisé. Le modèle ne reçoit pas le label ni les
décisions des règles pendant la prédiction.

On calcule une frontière temporelle proche du quantile 80 % des timestamps
en microsecondes. Le train contient uniquement les dates strictement
antérieures à la frontière, le test les dates égales ou postérieures.
Les timestamps égaux ne peuvent jamais chevaucher train/test.
Le ratio final peut différer de 80/20 (ties, approximation du quantile).
Les deux classes doivent être présentes dans chaque ensemble ; sinon
le programme refuse de produire des métriques trompeuses.
Il faut alors collecter davantage de données, pas inventer des performances.

Les vocabulaires des catégories et le classifieur sont ajustés uniquement sur
le train. Les nouvelles villes et commerçants utilisent une catégorie inconnue.
Le modèle est un RandomForestClassifier (30 arbres, profondeur maximale 5,
seed=42). Chaque classe reçoit un poids N/(2*N_classe), calculé uniquement
sur le train. Le poids n'est pas une feature et n'est pas requis à la prédiction.
Le seuil par défaut est 0,5 ; le score pondéré n'est pas une probabilité calibrée.

Le choix remplace la régression logistique initiale après les diagnostics
du 20 décembre 2026 : optimisation numérique dégénérée (AUC-ROC 0,50),
puis forêt non pondérée sans prédictions positives au seuil 0,5.
Sur une validation chronologique interne de 481 transactions (46 fraudes),
la forêt pondérée a obtenu TP=32, FP=156, TN=279, FN=14, rappel 69,57 %,
précision 17,02 %, F1 27,35 %, AUC-ROC 0,7147. Les règles sur la même validation
ont obtenu F1 64,44 %. Il s'agit d'un diagnostic de sélection, pas d'un nouveau
test indépendant. Les données déjà examinées et les générateurs à graine fixe
peuvent se recouper ; une future validation indépendante reste nécessaire.

## Mesures et artefacts

Sur exactement les mêmes transactions du test chronologique :

- ML : score >= seuil comparé à la cible.
- Règles : présence d'au moins une alerte Silver comparée à la cible.
- TP, FP, TN, FN, précision, rappel et F1 pour les deux méthodes.
- AUC-ROC et AUC-PR du modèle uniquement ; AUC-PR est utile en cas de déséquilibre.
- Étendue des scores, état des prédictions (constant, aucune positive, toutes positives ou non dégénéré) et poids de classes.
- Les ratios indéfinis sont N/A (JSON null).

Les métriques des règles peuvent être provisoires si des alertes tardives
n'ont pas encore rejoint Silver. L'option `--reconciled` est seulement une
déclaration manuelle, à utiliser après les contrôles de rattrapage des flux.
Aucune conclusion de supériorité a priori : comparer les résultats réels.

Chaque exécution réussie crée un répertoire distinct
`~/paytanja_data/ml_runs/snapshot_<id>_<run>` :

- `model/` : PipelineModel MLlib réutilisable pour transformer des transactions
  contenant les quatre colonnes d'entrée.
- `holdout_scores/` : Parquet avec une ligne par transaction du test, score,
  décision ML, label et décision des règles pour l'évaluation.
- `report.json` : métadonnées du snapshot, date de coupure en microsecondes,
  effectifs, hyperparamètres, métriques et limites.

On n'ajoute pas de lignes à Silver ou Gold. Pas de publication Kafka.
Les répertoires sont distincts pour conserver les résultats expérimentaux ;
les nouveaux résultats ne remplacent pas les anciens. La publication locale
se fait après réussite des écritures dans un répertoire temporaire.

## Exécution (Ubuntu WSL)

Dans l'environnement Spark existant, sans installer Streamlit ou Airflow :

```bash
source ~/.local/share/paytanja/activate
cd /mnt/d/PayTanja
export PYTHONPATH="$PWD"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --conf spark.hadoop.fs.defaultFS=file:/// --packages $PAYTANJA_PACKAGES pyspark-shell"
python -m pytest -q tests/test_ml_score.py
python -u tests/ml_score_e2e.py
```

Le test crée un warehouse séparé sous
`~/paytanja_data/ml_tests/` et entraîne un modèle sur 120 transactions
synthétiques contrôlées. Il vérifie la séparation des dates, les scores,
les catégories inconnues, la comparaison, la sauvegarde/relecture du modèle,
l'absence de modification Silver et le refus des données invalides.
Les résultats de ce test ne sont pas les performances du pipeline réel.

Pour le rapport après intégration et reconstruction de Silver sur les
vraies données générées par le producteur :

```bash
python -m batch.ml_score
```

Ce job exige une table Silver valide avec suffisamment de données des deux
classes dans le train et le test. Il n'est pas nécessaire de démarrer Kafka,
Cassandra ou Airflow pour l'entraînement une fois Silver alimentée.

## Limites

- Le modèle est entraîné sur des simulations, pas des transactions bancaires
  réelles. Les relations du générateur peuvent donner des résultats optimistes.
- Les features sont instantanées : pas de compteur historique de rafales,
  ni de distance depuis la précédente transaction. Le modèle ne remplace pas
  ces règles stateful ; un rappel inférieur est possible.
- Le seuil de 0,5 reste fixé par défaut et peut produire trop de faux positifs.
  Une validation chronologique supplémentaire serait nécessaire pour le régler.
- Aucun entraînement automatique avec Airflow ou déploiement temps réel du
  modèle n'est prévu dans ce bonus. MLlib ne démontre pas la latence du streaming.

IA : assistance au développement, aux tests et à la documentation ; les métriques
du pipeline du binôme doivent être mesurées et interprétées lors de l'intégration.
