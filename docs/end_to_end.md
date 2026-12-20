# PayTanja — Validation End-to-End du 20 décembre 2026

Ce document présente les observations du test d'intégration exécuté sur le
poste Windows/Ubuntu WSL de Student 2, à partir des sorties terminal et
des états Airflow communiqués pendant le test. Le pipeline obligatoire
était sur main après la PR #13 (7ecb74d) ; le modèle pondéré a ensuite été
validé dans la PR #14. Les chiffres ci-dessous sont des mesures de ce
scénario, pas des garanties générales ni des résultats de tests CI.
Toutes les transactions et les identifiants sont fictifs.

## 1. Architecture validée

```mermaid
flowchart LR
    P[Producteur Python] -->|carte_id| K[(Kafka transactions)]
    K --> D[Spark Structured Streaming : détection]
    K --> S[Spark Structured Streaming : stockage]
    D --> A[(Kafka alertes)]
    A --> V[Dashboard Streamlit]
    S --> C[(Cassandra latest-20)]
    S --> B[(Iceberg Bronze transactions)]
    A --> BA[(Iceberg Bronze alertes)]
    B --> SI[(Silver)]
    BA --> SI
    SI --> Q{Contrôle qualité}
    Q -->|OK| G[(Gold KPIs et moyennes)]
    Q -->|Échec| X[Gold bloqué]
    G -. snapshot statique au démarrage .-> D
    SI --> E[Évaluation des règles et MLlib offline]
```

Le stockage des transactions est un consommateur Spark indépendant du
détecteur. Le DAG Airflow orchestre drain_alerts → silver → quality → gold.
La référence de carte est chargée au démarrage du détecteur. Une fois
le batch terminé, l'opérateur le relance proprement avec le même checkpoint.

## 2. Configuration et périmètre

| Composant | Configuration observée |
|---|---|
| Kafka | 3 brokers, 4.4.0, KRaft |
| Topic transactions | 6 partitions, RF 3, min.insync.replicas=2, ISR complet |
| Topic alertes | 3 partitions, RF 3, min.insync.replicas=2 |
| Producteur | acks=all, idempotence activée, clé carte_id |
| Spark | 4.1.4, micro-batch 2 s, watermark 10 s pour la détection |
| Iceberg | 1.12.0, catalogue Hadoop local, checkpoints persistants |
| Cassandra | 5.0.9, un nœud dc_tanger, RF 1, LOCAL_ONE |
| Airflow | DAG paytanja_daily, exécutions manuelles de validation |
| Données | 500 cartes de référence, 6 villes, transactions synthétiques |

En production, recommander RF 3 dans le datacenter local et LOCAL_QUORUM
en lecture et écriture (2 réponses sur 3). La configuration RF 1 du TP
n'offre aucune redondance Cassandra. Le stockage Iceberg local n'est pas
un stockage distribué hautement disponible en production.

## 3. Démarrage et scénario de reprise

Les instructions d'installation détaillées sont dans
[storage.md](storage.md), [iceberg.md](iceberg.md),
[gold_streaming.md](gold_streaming.md), [airflow.md](airflow.md),
et [dashboard.md](dashboard.md). Le scénario nécessite l'environnement
Spark déjà installé, les conteneurs Docker et les topics initialisés.

PowerShell, depuis le dépôt :
```powershell
docker compose --profile kafka up -d
docker compose up -d cassandra-1
docker exec cassandra-1 cqlsh -f /schema.cql
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic transactions
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic alertes
```

Ubuntu WSL, dans chaque terminal Spark :
```bash
cd /mnt/d/PayTanja
source ~/.local/share/paytanja/activate
export PYTHONPATH="$PWD:$PAYTANJA_HOME/packages"
export PAYTANJA_WAREHOUSE="$HOME/paytanja_data/warehouse"
export PAYTANJA_STORAGE_V2_ROOT="$HOME/paytanja_data/storage_v2"
export PYSPARK_SUBMIT_ARGS="--driver-memory 900m --conf spark.jars.ivy=$PAYTANJA_HOME/ivy --conf spark.hadoop.fs.defaultFS=file:/// --packages $PAYTANJA_PACKAGES pyspark-shell"
```

Initialiser les références si absentes, puis Gold avec
`python -m batch.gold --bootstrap` (voir gold_streaming.md). Sur un nouveau
run, choisir un checkpoint Gold dédié. Le checkpoint ci-dessous est celui
effectivement utilisé le 20 décembre ; ne jamais le supprimer pour reprendre
le run. Ne pas lancer deux détecteurs sur le même topic.

```bash
python -u -m streaming.main --reference-source gold --starting-offsets latest \
  --checkpoint "$HOME/paytanja_data/checkpoints/e2e_20261220_v1"
```

Attendre que le lecteur Kafka soit réellement initialisé, puis lancer dans
un autre terminal avec l'environnement préparé :

```bash
python -u -m producer.producteur --rate 25 --duration 60
```

Attendre la fin de production, comparer les offsets du dernier batch
confirmé au high watermark Kafka, puis arrêter le détecteur proprement.
Rattraper le stockage (`python -u -m streaming.storage --available-now`)
et lancer le DAG Airflow (voir airflow.md). Vérifier que les tâches
réussissent et que Silver/Gold sont cohérents.

Pour tester le rattrapage, arrêter les traitements, laisser Kafka et
Cassandra disponibles, et relancer le stockage sans nouvelles données :
la population Bronze doit être inchangée. Pendant que le détecteur est
arrêté, exécuter une nouvelle production de 20 s à 25 tx/s. Vérifier les
offsets Kafka, puis reprendre le même checkpoint :

```bash
python -u -m producer.producteur --rate 25 --duration 20
python -u -m streaming.main --reference-source gold --starting-offsets latest \
  --checkpoint "$HOME/paytanja_data/checkpoints/e2e_20261220_v1" --available-now
python -u -m streaming.storage --available-now
```

Le mode latest ne réinitialise pas les offsets d'un checkpoint existant.
La référence Gold actualisée est relue à la reprise. Mesurer les offsets
effectivement confirmés, puis relancer le DAG. Les commandes ne supposent
pas qu'un ancien topic soit vide ; les valeurs attendues dépendent du point
de départ relevé. Ne pas supprimer les volumes ni les checkpoints existants.

## 4. Résultats de l'ingestion et de la reprise

Au début du test, 1 501 transactions et 217 messages d'alerte étaient déjà
présents dans Kafka (run précédent). La production normale du 20 décembre
a ajouté 1 501 transactions confirmées à environ 25 tx/s, sans échec, et
217 nouveaux messages d'alerte. Bronze contenait alors 3 002 transactions
uniques et 434 alertes uniques. Le stockage relancé sans nouveaux messages
a conservé exactement ces 3 002 transactions, sans doublon ni rejet.

Pendant l'arrêt du détecteur, 501 transactions supplémentaires ont été
confirmées en 20 secondes (25,04 tx/s), zéro échec, zéro message en attente,
dont 60 fraudes injectées. Les six partitions ont évolué ainsi :

| Partition transactions | Avant interruption | Après reprise | Ajout |
|---|---:|---:|---:|
| 0 | 634 | 745 | 111 |
| 1 | 598 | 689 | 91 |
| 2 | 422 | 486 | 64 |
| 3 | 478 | 555 | 77 |
| 4 | 446 | 522 | 76 |
| 5 | 424 | 506 | 82 |
| Total | 3002 | 3503 | 501 |

Les offsets sont des bornes exclusives, pas des identifiants de transactions.
Les offsets bruts Bronze couvrent chacun des intervalles [0, fin), avec
autant de messages que d'offsets distincts. Le dernier batch confirmé
du détecteur est passé de 24 à 27, lag final 0 sur les six partitions.
Checkpoint e2e_20261220_v1 ; query ID observé après reprise :
5e9e2c13-3d45-4354-928f-964e66d75ee3. Snapshot de référence Gold chargé :
8633030401827663538. L'identifiant de requête avant interruption n'a pas
été consigné dans ce bilan.

| Partition alertes | Avant interruption | Final |
|---|---:|---:|
| 0 | 129 | 139 |
| 1 | 147 | 170 |
| 2 | 158 | 168 |
| Total | 434 | 477 |

43 messages d'alerte supplémentaires ont été publiés lors du rattrapage.
Les trois partitions Bronze alertes couvrent intégralement les offsets
0 à 138, 0 à 169 et 0 à 167 respectivement, sans offset répété.

### Stockage final et réconciliation

| Contrôle | Résultat |
|---|---:|
| Bronze transactions / tx_id distincts | 3503 / 3503 |
| Bronze raw_transactions | 3503 |
| Bronze transactions rejetées | 0 |
| Cassandra lignes pour les cartes Bronze | 3503 |
| Cartes vérifiées dans Cassandra | 464 |
| Cassandra identifiants/timestamps manquants ou supplémentaires | 0 / 0 |
| Erreurs de tri latest-20 | 0 |
| Bronze alertes / alert_id distincts | 477 / 477 |
| Rejets d'alertes / alertes orphelines | 0 / 0 |
| Silver transactions / tx_id distincts | 3503 / 3503 |
| Fraudes injectées / transactions signalées | 418 / 444 |
| Alertes Silver (somme nb_alertes) | 477 |
| Références Gold / cartes distinctes | 500 / 500 |

La comparaison Cassandra porte sur les clés carte_id, event_time_us et
tx_id, ainsi que les 20 derniers résultats dans l'ordre attendu pour
chacune des 464 cartes présentes dans Bronze ; elle ne compare pas toutes
les colonnes métier et exclut les anciennes cartes réservées aux tests.
Les résultats démontrent l'absence de perte ou doublon observé dans ce
scénario de reprise contrôlée. Ils ne constituent pas une preuve
d'exactly-once générale pour Kafka, notamment après un crash entre la
publication et le commit du checkpoint.

## 5. Airflow, contrôle qualité et idempotence

| Run manuel du 20/12/2026 (UTC) | Durée | Résultat |
|---|---:|---|
| 16:35:48 | 1 min 28 s | 4 tâches Success |
| 17:34:01 | 1 min 55 s | 4 tâches Success |
| 17:42:37 | 1 min 33 s | 4 tâches Success |

Le dernier run a été réalisé sans nouvelles transactions ni alertes.
Un SHA-256 calculé sur les lignes JSON triées par clé a comparé le
contenu avant et après. Les métadonnées Gold date_calcul et
source_snapshot_id (susceptibles de changer) ont été exclues de la
comparaison des valeurs métier.

| Table | Lignes avant/après | SHA-256 identique |
|---|---:|---|
| Bronze transactions | 3503 / 3503 | Oui |
| Bronze alertes | 477 / 477 | Oui |
| Silver transactions | 3503 / 3503 | Oui |
| Gold KPIs | 12 / 12 | Oui |
| Gold moyennes | 500 / 500 | Oui |

Sortie : PASS : Pipeline batch idempotent.
Le contrôle qualité final Silver a réussi, 0 violation, snapshot
5877848132882670451. Le refus de Silver corrompue et le blocage de Gold
ont été vérifiés par les tests isolés des phases précédentes (voir
[data_quality.md](data_quality.md), [airflow.md](airflow.md)).

### KPI Gold (agrégés par jour, toutes villes)

| Jour UTC | Transactions | Montant total MAD | Alertes |
|---|---:|---:|---:|
| 2026-12-19 | 1501 | 971886,25 | 217 |
| 2026-12-20 | 2002 | 1300717,66 | 260 |
| Total | 3503 | 2272603,91 | 477 |

Les 12 lignes de Gold correspondent aux agrégats jour/ville. Les 500
références cartes incluent les moyennes observées et les valeurs
provisoires pour les cartes sans transaction non signalée.

## 6. Latence en fonctionnement normal

Périmètre : les 217 alertes du run normal du 20 décembre, offsets Kafka
alertes [62,129), [72,147), [83,158) sur les partitions 0,1,2.
Les 43 alertes de rattrapage ont été exclues pour ne pas assimiler le temps
d'arrêt volontaire à la latence en régime normal.

| Mesure (ms) | Création alerte Spark | Timestamp Kafka |
|---|---:|---:|
| Moyenne | 3251,20 | 3318,88 |
| Minimum | 1571,99 | 1627,22 |
| P50 (approché) | 3033,23 | 3095,58 |
| P95 (approché) | 4946,62 | 5065,96 |
| P99 (approché) | 10483,98 | 10625,24 |
| Maximum | 10768,08 | 11131,30 |
| Sous 5000 ms | 207/217 (95,39 %) | 206/217 (94,93 %) |
| Valeurs négatives | 0 | 0 |

Latence de détection = detection_time - event_time. Latence de publication
estimée = kafka_timestamp - event_time. Les 217 timestamps sont de type
CreateTime (0), pas un temps de réception d'acquittement au broker.
L'objectif 5 s est atteint en moyenne, et pour le P95 estimé de création
d'alerte ; il est légèrement dépassé pour le P95 Kafka et non respecté
systématiquement. L'initialisation des traitements et la charge CPU/RAM
sont des hypothèses à mesurer, pas des causes établies. Le résultat ne
doit pas être présenté comme une garantie de 5 s.

## 7. Évaluation des règles

Snapshot Silver 5877848132882670451, 3503 transactions, 418 fraudes
injectées. Statut reconciled_declared après réconciliation opérateur.
La vérité terrain est utilisée uniquement pour mesurer les performances
des règles, jamais pour leur prise de décision.

| Règle | TP | FP | TN | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Montant anormal | 35 | 0 | 3468 | 0 | 100 % | 100 % | 100 % |
| Rafale | 150 | 150 | 3045 | 158 | 50,00 % | 48,70 % | 49,34 % |
| Voyage impossible | 39 | 67 | 3397 | 0 | 36,79 % | 100 % | 53,79 % |
| Commerçant à risque | 36 | 0 | 3467 | 0 | 100 % | 100 % | 100 % |
| Global | 260 | 184 | 2901 | 158 | 58,56 % | 62,20 % | 60,32 % |

### Analyse critique (10 points)

1. Le test traite 3503 transactions synthétiques dont 418 fraudes injectées.
2. Montant anormal réussit sur les montants injectés de ce scénario ; la qualité de la référence Gold influence son seuil.
3. La rafale signale 150 fraudes ; les cinq premiers paiements d'une séquence peuvent être étiquetés avant que le seuil métier soit atteint.
4. Voyage impossible a un rappel de 100 % mais une précision de 36,79 % ; une transaction légitime peut aussi sembler incompatible.
5. Le commerçant à risque atteint 100 % ici, résultat dépendant de la liste et du processus d'injection simulé.
6. Globalement, 260 des 418 fraudes sont détectées, mais 184 transactions normales sont signalées.
7. Une alerte d'une autre règle peut être fausse pour cette règle et correcte globalement ; l'union compte chaque transaction une seule fois.
8. Un taux élevé de vrais négatifs ne suffit pas à juger la détection en présence de classes déséquilibrées.
9. Le rattrapage des flux a été vérifié avant de déclarer l'évaluation réconciliée ; le programme d'évaluation ne le garantit pas à lui seul.
10. La graine fixe du générateur, le watermark et les moyennes Gold influencent les mesures ; il faut plusieurs scénarios indépendants avant généralisation.

Rapport JSON local : ~/paytanja_data/reports/e2e_final_evaluation.json.

## 8. Bonus MLlib et tableau de bord

Après le diagnostic de la régression logistique dégénérée, la PR #14
utilise une forêt aléatoire pondérée (30 arbres, profondeur 5, seed 42,
seuil 0,5). Les poids sont calculés exclusivement sur l'entraînement
(2802 transactions dont 348 fraudes), environ 0,571 pour la classe normale
et 4,026 pour la classe fraude. Le test chronologique contient 701
transactions dont 70 fraudes.

| Méthode sur le même test | TP | FP | TN | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| ML pondéré | 46 | 170 | 461 | 24 | 21,30 % | 65,71 % | 32,17 % |
| Règles métier | 42 | 37 | 594 | 28 | 53,16 % | 60,00 % | 56,38 % |

AUC-ROC ML 0,7613 ; AUC-PR 0,2946 ; scores entre 0,2666 et 0,6533,
état nondegenerate. Le modèle détecte 4 fraudes supplémentaires mais
produit 133 faux positifs supplémentaires. Les règles restent en ligne,
MLlib reste une expérience offline. Le modèle a été choisi après des
diagnostics sur une population recouvrant partiellement le jeu final :
les chiffres ne constituent pas une validation indépendante et les
scores ne sont pas des probabilités calibrées. Voir [ml_score.md](ml_score.md).

Le dashboard Streamlit a reçu des alertes Kafka pendant le run normal ;
il affiche également les filtres, les métriques et les latences de
détection sur une fenêtre limitée en mémoire. Il ne remplace pas
l'historique Bronze. Voir [dashboard.md](dashboard.md).

## 9. Preuves à conserver avant soutenance

Les captures d'écran ne sont pas incluses dans ce document ; elles
doivent être collectées à partir des sorties réellement observées :

- Kafka : description des topics, offsets avant/après, résumé du producteur.
- Spark : chargement Gold, batch confirmé et lag nul.
- Bronze : total/uniques, couverture offsets et absence de rejets.
- Cassandra : requête LIMIT 20 et réconciliation complète des cartes Bronze.
- Airflow : trois runs Success, sortie du contrôle qualité et KPIs Gold.
- Idempotence : sortie PASS et empreintes du contenu.
- Latence, évaluation des règles, MLlib et dashboard.

Les fichiers de checkpoint, warehouses, modèles, identifiants/mots de
passe Airflow et volumes Docker ne doivent pas être committés.

## 10. Limites restantes et déclaration IA

- Reprise contrôlée démontrée sur ce poste ; pas de garantie de reprise
  après destruction des volumes, panne simultanée ou crash à chaque point
  possible. Cassandra RF 1 n'est pas tolérant à la perte de son nœud.
- La configuration et l'installation entièrement reproductible depuis un
  poste vierge en une commande restent à vérifier avec le binôme ; les
  tests précédents utilisent des environnements déjà préparés.
- Le redémarrage quotidien Gold est une opération documentée, pas
  encore une tâche automatisée du DAG.
- Le délai de 5 s n'est pas systématiquement respecté ; ne pas confondre
  la latence de publication estimée avec une mesure d'acquittement.
- Les règles de voyage impossible et de commerçant à risque, le dashboard
  et MLlib sont implémentés ; pseudonymisation et Flink SQL ne font pas
  partie des fonctionnalités validées dans ce bilan. La note reste du
  ressort de l'enseignant.

Des assistants IA ont été utilisés pour préparer du code, des tests,
des diagnostics et des éléments de documentation. Les commandes et les
observations du test complet ont été exécutées sur le poste de Student 2.
La revue des changements communs et l'interprétation des résultats
restent de la responsabilité du binôme.
