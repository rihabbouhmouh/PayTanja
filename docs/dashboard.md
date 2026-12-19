# Tableau de bord des alertes en temps réel (bonus)

## Architecture

```mermaid
flowchart LR
    S["Spark Streaming (détecteur)"] --> K[("Kafka : alertes")]
    K --> B["Ingestion Iceberg Bronze"]
    K --> D["Streamlit : suivi des alertes"]
```

Le tableau de bord lit directement les messages JSON publiés par Student 1 sur
`alertes`, avec le même validateur que l'ingestion Bronze (y compris la clé
Kafka, l'identifiant d'alerte déterministe et le score entre 0 et 1).
Il ne démarre pas Spark, ne lit pas les labels d'injection, ne publie rien
et ne modifie aucun checkpoint ni offset durable. Chaque lecture emploie
une assignation explicite des partitions, un groupe indépendant et désactive
l'auto-commit, l'enregistrement automatique d'offsets et la création automatique
de topics. Le consommateur est fermé à la fin de chaque lecture.

## Installation et démarrage (Ubuntu WSL)

Les dépendances sont isolées du venv Spark et Airflow. Python 3.12 recommandé,
comme pour les autres tests du projet. Depuis la racine du dépôt :

```bash
python3 -m venv ~/.local/share/paytanja-dashboard/venv
source ~/.local/share/paytanja-dashboard/venv/bin/activate
cd /mnt/d/PayTanja
python -m pip install -r dashboard/requirements.txt
export PYTHONPATH="$PWD"
python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

Ouvrir http://localhost:8501 dans le navigateur Windows. Le topic par défaut
est `alertes`. Les brokers sont ceux de `producer/config.py`, ou la variable
`KAFKA_BOOTSTRAP_SERVERS` si elle est définie. Démarrer le cluster Kafka avec
les commandes habituelles du projet, puis le générateur et le détecteur pour
observer de nouvelles alertes. Cassandra, Iceberg et Airflow ne sont pas requis
pour le dashboard lui-même.

Le dashboard est destiné à la démonstration locale avec des données synthétiques ;
il n'a pas d'authentification et ne doit pas être exposé sur un réseau public.

## Indicateurs et comportement

- Rafraîchissement toutes les 3 secondes (si le broker répond assez vite) ;
  possibilité de pause et d'actualisation manuelle.
- Au premier rafraîchissement, lecture des 100 derniers offsets par partition,
  ou des offsets encore retenus s'il y en a moins.
- Jusqu'à 500 messages consommés par tour. Les prochains offsets sont
  conservés dans la session du navigateur seulement.
- Mémoire limitée aux 2 000 dernières alertes uniques reçues. Rejeu et conflit
  d'identifiant sont comptés tant que l'identifiant est dans cette mémoire.
- Comptage des alertes par type, par ville et des transactions uniques.
- p95 (méthode nearest-rank) des valeurs non négatives de
  `detected_at - timestamp` issues du payload. Ce n'est pas la latence
  de réception Kafka et ne prouve pas à lui seul l'objectif de 5 secondes.
- Tableau des 100 alertes les plus récentes par heure de détection parmi
  les résultats filtrés (règle, ville, score minimum).
- Les compteurs de rejet/rejeu/éviction sont propres à la session. Les
  indicateurs ne représentent que le contenu de la mémoire actuelle.
- Sans Kafka, une erreur explicite est affichée et les anciennes alertes restent
  visibles. Si les offsets retenus ont avancé ou reculé, une alerte de
  discontinuité est affichée. Après suppression/recréation d'un topic,
  réinitialiser la vue, car la session ne vérifie pas l'identité du topic.

Cette vue n'est pas un historique exhaustif : l'audit et les déduplications
durables sont assurés par Iceberg Bronze. Les KPIs journaliers sont dans Gold.
Une autre session dispose de sa propre fenêtre et de ses propres offsets.
La cadence de l'interface n'est pas une garantie de latence de détection.

## Tests

Dans le venv Dashboard :

```bash
python -m pip install pytest==9.2.0
python -m pytest -q tests/test_dashboard.py
python -u tests/dashboard_ui_check.py
```

Les tests unitaires vérifient la déduplication, les conflits, la limite mémoire,
les compteurs, les filtres, le suivi d'offsets et la fermeture du consommateur
en cas d'erreur. Le test Streamlit utilise des alertes contrôlées avec une
lecture Kafka simulée ; il vérifie l'affichage, les filtres, la pause et le
message d'erreur de connexion.

Pour tester la vraie lecture Kafka, démarrer les trois brokers puis lancer :

```bash
python -u tests/dashboard_kafka_e2e.py
```

Ce dernier test crée un topic temporaire unique à trois partitions et RF 3,
y publie uniquement des messages de test, vérifie deux sessions indépendantes,
l'arrivée d'une nouvelle alerte et le traitement des replays/invalides.
Le topic de test est supprimé en fin d'exécution. Le topic `alertes` n'est
jamais modifié par ce test. Ne pas interpréter ses valeurs synthétiques
comme une mesure de la latence du détecteur réel.

Pour la soutenance, montrer le dashboard et injecter de nouvelles fraudes
avec le générateur normal. Capturer les nouvelles lignes, pas seulement le
contenu initial. Les tests de récupération de l'historique restent distincts.

Assistance IA : aide au développement, aux tests et à la documentation ;
la vérification finale sur le cluster du binôme reste nécessaire.
