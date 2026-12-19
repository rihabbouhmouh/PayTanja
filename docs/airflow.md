# Orchestration quotidienne Airflow — Phase 9

## Architecture

Airflow 3.1.8 est installé dans un environnement Python indépendant de Spark
sous Ubuntu WSL (Python 3.12 recommandé). SQLite + LocalExecutor sont suffisants
pour le TP, pas pour une mise en production multi-machine. Pas de conteneur
Airflow ni de service Postgres supplémentaire. L'installation suit les
[contraintes officielles](https://airflow.apache.org/docs/apache-airflow/3.1.8/installation/installing-from-pypi.html).

DAG `paytanja_daily` : calendrier 02:00 UTC chaque jour, catchup désactivé,
une exécution active, une tâche à la fois, une relance après 2 minutes,
timeout de 45 minutes par tâche, dépendances all_success.

1. **drain_alerts** : Kafka alertes → Bronze avec AvailableNow et checkpoint
   persistant. Le flux transactions → Bronze reste le service streaming
   indépendant (ne pas démarrer de second écrivain depuis Airflow).
2. **silver** : reconstruire Silver sur les snapshots Bronze disponibles.
3. **quality** : valider Silver ; exception et code non nul en cas d'erreur.
   Le dernier message stdout est PAYTANJA_SNAPSHOT_ID=<identifiant>, transmis
   par XCom uniquement si la tâche réussit.
4. **gold** : refuser un XCom absent/invalide, revalider la qualité et vérifier
   que le snapshot correspond exactement à celui du contrôle. En cas d'échec
   de la tâche quality, Gold est upstream_failed et ne s'exécute pas.

Chaque tâche lance un processus Python/Spark séparé en activant
`~/.local/share/paytanja/activate`. Les secrets et paramètres Kafka viennent
de l'environnement local, pas du DAG. Scheduler et jobs tournent sur le même
poste WSL, avec les mêmes chemins de warehouse et de checkpoint.

Le job réécrit l'historique disponible par jour et ville, il ne fait pas
un append du seul jour Airflow. Deux exécutions sur les mêmes données ne
créent donc pas de doublons ; les arrivées tardives corrigent les jours
précédents. Les snapshots et date_calcul peuvent changer, pas les résultats
métier si les entrées sont identiques. Les deux commits Gold restent séparés.

## Préconditions importantes

- Kafka, Cassandra, stockage Bronze transactions et détecteur fonctionnels.
- Le détecteur et stockage doivent avoir traité les transactions attendues
  avant l'exécution quotidienne. Vérifier leurs offsets/lag avant la démo.
  Le DAG draine les alertes disponibles mais **ne garantit pas un cut-off
  Kafka commun** aux trois flux. Les résultats restent révisables lors des
  prochains batchs. La réconciliation des alertes tardives et des offsets
  est nécessaire avant de publier des métriques d'évaluation définitives.
- Même PAYTANJA_WAREHOUSE pour tous les jobs, mêmes racines de checkpoint.
- Ne pas lancer un autre job Bronze alertes, Silver ou Gold simultanément.
- Référence initiale créée avec scripts.init_reference et batch.gold
  --bootstrap avant de lancer le détecteur intégré (voir gold.md).
- Éviter de lancer des JVM supplémentaires en cas de RAM insuffisante.

## Installation (une commande dans Ubuntu WSL)

```bash
cd /mnt/d/PayTanja
bash scripts/install_airflow.sh
```

Le venv est créé sous `~/.local/share/paytanja/airflow-venv` ; il n'installe
ni Spark ni Kafka. Le téléchargement de dépendances Airflow est nécessaire.
Le cache pip est désactivé pour économiser l'espace.

## Vérification et serveur local

```bash
source scripts/activate_airflow.sh
airflow version
python tests/airflow_dag_check.py
airflow db migrate
airflow standalone
```

Ouvrir http://localhost:8085 dans le navigateur Windows. Utiliser les
identifiants générés par Airflow et affichés localement (ne pas les commiter).
Si le port est déjà utilisé, choisir un autre port en modifiant les trois
variables API cohérentes du script d'activation. Arrêter le standalone avec
Ctrl+C. Les métadonnées et logs de production restent dans
`~/.local/share/paytanja/airflow`.

Ne pas activer publiquement ce serveur de développement. Airflow standalone
est prévu ici pour le poste individuel, et ne doit pas être exposé au réseau.

Dans l'interface, chercher `paytanja_daily`. Le DAG doit être activé pour
son planning quotidien. Pour la soutenance, déclencher manuellement un run
après avoir préparé les flux et le warehouse de production. Vérifier les
quatre tâches en vert et les logs de qualité et Gold. En cas d'échec, corriger
la cause avant de relancer ; ne pas marquer artificiellement les tâches comme
réussies sur un run de production.

## Validation isolée

Dans Ubuntu, depuis le dépôt :

```bash
bash tests/airflow_e2e.sh
```

Le test crée deux warehouses et deux bases SQLite Airflow dans de nouveaux
dossiers `~/paytanja_data/airflow_tests/`. Aucune donnée de production ni
aucun topic n'est touché. Avec des transactions/alertes Bronze préparées
par le test, il marque seulement drain_alerts comme réussie (Kafka n'est pas
nécessaire), et exécute réellement Silver → DQ → Gold dans Airflow.

Le second scénario prépare volontairement Silver corrompue, contourne
les deux étapes amont uniquement pour ce test et vérifie que quality échoue,
Gold devient upstream_failed et aucune table Gold n'est créée. Les retries
sont désactivés uniquement au cours de ces tests locaux pour ne pas attendre.
Les deux scénarios vérifient aussi le résultat Iceberg réel.

Le test ne valide donc pas le rattrapage simultané des vrais flux Kafka, ni
la latence streaming sous charge. Ces points restent à tester en intégration
complète. Ne pas utiliser ces options de contournement en production.

### Tests unitaires sans Airflow

```bash
source ~/.local/share/paytanja/activate
python -m pytest -q tests/test_daily_stage.py
```

Vérification du dispatch, des erreurs de sous-processus, du passage de
l'identifiant de snapshot et du refus de l'XCom invalide. CI utilise ces tests
légers ; Airflow réel est validé séparément.

## Assistance IA

ChatGPT a aidé à préparer le DAG, les scripts, les tests et la documentation.
