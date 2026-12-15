
# PayTanja — Évaluation des performances du Streaming

## 1. Objectifs

Cette étude expérimentale vise à :

- Garantir un débit minimal de 20 transactions par seconde.
- Détecter les transactions suspectes en temps réel.
- Viser une latence de détection inférieure à 5 secondes.
- Vérifier l'absence de doublons dans les alertes observées.
- Évaluer l'impact de différentes optimisations Spark.
- Identifier la configuration la plus adaptée au pipeline.
- Documenter les performances et les limites expérimentales.

## 2. Environnement expérimental

Les expérimentations ont été réalisées dans l'environnement suivant :

| Composant | Configuration |
|---|---|
| Système d'exploitation | Windows avec WSL 2 |
| Distribution Linux | Ubuntu 24.04 |
| Python | 3.12.3 |
| Java | OpenJDK 21 |
| Apache Spark | 4.1.4 |
| Apache Kafka | 4.4.0 |
| Cluster Kafka | 3 brokers |
| Processeurs logiques accessibles dans WSL | 8 |
| Mémoire totale accessible dans WSL | 7,7 Gio |

Le pipeline est exécuté dans un environnement local disposant
de ressources matérielles limitées et partagées.

Les performances observées sont donc propres aux conditions
expérimentales de cette étude.

## 3. Configuration du pipeline

### Configuration Kafka

| Paramètre | Valeur |
|---|---|
| Nombre de brokers | 3 |
| Partitions du topic transactions | 6 |
| Partitions du topic alertes | 3 |
| Facteur de réplication | 3 |
| Minimum de réplicas synchronisés | 2 |
| Idempotence du producteur | Activée |
| Accusé de réception | acks=all |
| Débit cible | 25 transactions/seconde |

### Configuration Spark

| Paramètre | Valeur |
|---|---|
| Watermark | 10 secondes |
| Trigger | 2 secondes |
| Gestion de l'état | RocksDB |
| Publication des alertes | foreachBatch et sink Kafka natif |
| Historique utile | 30 minutes |
| Fuseau horaire | UTC |
| Références provisoires | 500 moyennes par carte |
| Commerçants surveillés | 10 |

Le nombre de threads Spark et de partitions Shuffle varie selon
la configuration expérimentée.

### Règles de détection

Les quatre règles suivantes sont actives pendant les benchmarks :

1. Montant anormal.
2. Rafale de transactions.
3. Voyage impossible.
4. Commerçant à risque.

## 4. Protocole expérimental

Chaque benchmark utilise un producteur configuré pour générer
environ 25 transactions par seconde pendant 120 secondes.

Le protocole comprend les étapes suivantes :

1. Démarrer le pipeline Spark Structured Streaming.
2. Relever les offsets Kafka avant le benchmark.
3. Exécuter le générateur de transactions pendant 120 secondes.
4. Attendre la fin du traitement des transactions.
5. Relever les offsets Kafka après le benchmark.
6. Lire les alertes comprises dans les plages d'offsets identifiées.
7. Vérifier l'unicité des identifiants d'alertes.
8. Calculer les statistiques de latence.
9. Comparer les résultats obtenus.

Pour les versions V2.1 et V2.2, une phase d'échauffement
de 60 secondes précède le benchmark officiel.

Les conditions de démarrage, l'historique conservé et la charge
de la machine ne sont pas strictement identiques entre tous
les essais.

### 4.1. Latence de détection

La latence de détection correspond à la différence entre
l'instant de création de l'alerte et le timestamp de la transaction.

```text
Latence_detection = detected_at - timestamp_transaction
```

Elle mesure le délai observé entre le timestamp de la transaction
et la génération de l'alerte par le pipeline.

### 4.2. Latence estimée de publication

La latence estimée de publication est calculée comme suit :

```text
Latence_publication = timestamp_Kafka_alerte - timestamp_transaction
```

Le timestamp Kafka constitue une approximation temporelle
de la publication de l'alerte.

Il ne représente pas nécessairement l'instant exact d'écriture
côté broker, notamment lorsque Kafka utilise CreateTime.

Cette mesure ne correspond pas non plus au délai de réception
de l'alerte par une application cliente.

### 4.3. Indicateurs statistiques

Les indicateurs utilisés sont :

- Minimum : plus petite latence observée.
- Moyenne : moyenne arithmétique des latences.
- Médiane : valeur séparant les mesures en deux groupes égaux.
- P95 : seuil sous lequel se situent environ 95 % des mesures.
- P99 : seuil sous lequel se situent environ 99 % des mesures.
- Maximum : plus grande latence observée.
- Taux sous 5 secondes : proportion des alertes dont la latence
  est strictement inférieure à 5 secondes.

## 5. Résultats expérimentaux

### 5.1. Latence de détection

| Configuration | Alertes | Moyenne (s) | Médiane (s) | P95 (s) | P99 (s) | Maximum (s) | Sous 5 s (%) |
|---|---:|---:|---:|---:|---:|---:|---:|
| V1 initiale | 712 | 4,624 | 4,140 | 8,340 | 13,476 | 17,590 | 66,29 |
| V1 optimisée | 868 | 5,486 | 4,075 | 17,704 | 25,002 | 26,878 | 67,28 |
| V1 optimisée — essai complémentaire | 725 | 7,220 | 5,805 | 18,754 | 26,126 | 27,931 | 36,41 |
| V2 local[4] | 664 | 9,171 | 6,219 | 26,990 | 39,662 | 43,425 | 32,68 |
| V2.1 local[2] | 820 | 8,619 | 7,927 | 18,439 | 25,228 | 30,087 | 18,66 |
| V2.2 RocksDB Changelog | 888 | 8,789 | 8,267 | 15,576 | 18,509 | 20,525 | 11,15 |

La V1 initiale présente la meilleure latence moyenne de détection.

La V1 optimisée présente la meilleure proportion d'alertes
détectées en moins de 5 secondes.

### 5.2. Latence estimée de publication dans Kafka

| Configuration | Alertes | Moyenne (s) | Médiane (s) | P95 (s) | P99 (s) | Maximum (s) | Sous 5 s (%) |
|---|---:|---:|---:|---:|---:|---:|---:|
| V1 initiale | 712 | 5,858 | 5,414 | 9,745 | 15,200 | 19,461 | 44,52 |
| V1 optimisée | 868 | 5,735 | 4,325 | 18,488 | 25,554 | 28,036 | 64,98 |
| V1 optimisée — essai complémentaire | 725 | 7,832 | 6,195 | 21,156 | 27,538 | 31,291 | 31,17 |
| V2 local[4] | 664 | 9,531 | 6,662 | 27,344 | 40,024 | 44,047 | 29,97 |
| V2.1 local[2] | 820 | 8,886 | 8,205 | 18,695 | 25,851 | 30,156 | 15,61 |
| V2.2 RocksDB Changelog | 888 | 9,134 | 8,594 | 15,877 | 18,874 | 20,973 | 9,68 |

La V1 optimisée présente la meilleure moyenne de latence
estimée de publication ainsi que la meilleure proportion
d'alertes publiées en moins de 5 secondes.

La V1 initiale présente cependant les meilleurs P95 et P99
de publication parmi les configurations expérimentées.

### 5.3. Débit du producteur

| Configuration | Transactions confirmées | Échecs | Débit réel (tx/s) |
|---|---:|---:|---:|
| V1 initiale | 3001 | 0 | 25,00 |
| V1 optimisée | 2997 | 0 | 24,97 |
| V1 optimisée — essai complémentaire | 3000 | 0 | 24,95 |
| V2 local[4] | 2873 | 0 | 23,93 |
| V2.1 local[2] | 3001 | 0 | 25,01 |
| V2.2 RocksDB Changelog | 3001 | 0 | 25,00 |

L'objectif minimal de 20 transactions par seconde est atteint
dans les six essais.

Aucun échec de livraison Kafka n'a été observé.

### 5.4. Vérification des doublons

| Configuration | Alertes lues | Alertes uniques | Doublons observés |
|---|---:|---:|---:|
| V1 initiale | 712 | 712 | 0 |
| V1 optimisée | 868 | 868 | 0 |
| V1 optimisée — essai complémentaire | 725 | 725 | 0 |
| V2 local[4] | 664 | 664 | 0 |
| V2.1 local[2] | 820 | 820 | 0 |
| V2.2 RocksDB Changelog | 888 | 888 | 0 |

Aucun doublon d'identifiant d'alerte n'a été observé dans
les plages d'offsets analysées.

Ce résultat ne constitue pas une garantie d'absence de doublons
dans toutes les situations de panne ou de redémarrage.

## 6. Optimisations et expérimentations

### 6.1. V1 initiale

La première version constitue la configuration de référence.

Elle utilise :

- Spark local[2].
- Deux partitions Shuffle.
- RocksDB pour la gestion de l'état.
- Une publication des alertes via foreachBatch.
- Des opérations de comptage et d'affichage des alertes
  dans les micro-batches.

### 6.2. V1 optimisée

Cette optimisation consiste à supprimer les actions Spark
redondantes lors du traitement des micro-batches :

- count()
- groupBy().count().show()
- persist() et unpersist() devenus inutiles pour une seule action.

La publication Kafka reste l'action principale qui déclenche
le traitement du micro-batch.

Commit de référence :

```text
1493f41 — perf: remove redundant Spark micro-batch actions
```

La latence moyenne estimée de publication passe de
5,858 secondes à 5,735 secondes.

Le gain moyen observé est de :

```text
Gain = ((5,858 - 5,735) / 5,858) x 100
     = 2,10 %
```

La proportion d'alertes publiées sous 5 secondes passe
de 44,52 % à 64,98 %, soit une augmentation de
20,46 points de pourcentage.

Cependant, les P95 et P99 augmentent.

L'optimisation améliore donc certains indicateurs, mais pas
l'ensemble de la distribution des latences.

### 6.3. V1 optimisée — essai complémentaire

Un benchmark supplémentaire est réalisé avec la configuration
V1 optimisée.

La latence moyenne estimée de publication observée est
de 7,832 secondes.

La différence avec le premier essai V1 optimisé montre
une variabilité importante des mesures.

Cette variabilité peut notamment être liée :

- Aux conditions d'exécution.
- À la charge de la machine.
- À l'état accumulé par le pipeline.
- Au contenu des micro-batches.
- Aux coûts d'initialisation et de traitement.

Ce résultat est conservé afin de ne pas limiter l'analyse
aux expériences les plus favorables.

### 6.4. V2 — Optimisation du traitement stateful

La version V2 introduit :

- Une optimisation des fonctions de détection.
- Une optimisation de la gestion de l'historique par carte.
- Une configuration Spark local[4].
- Quatre partitions Shuffle.
- Un checkpoint expérimental dédié.

Une vérification d'équivalence entre V1 et V2 a été réalisée
sur des micro-batches simulés.

| Indicateur | Résultat |
|---|---:|
| Micro-batches comparés | 100 |
| Transactions soumises | 819 |
| Alertes comparées | 1772 |
| Règles couvertes | 4 |

Les identifiants, les scores, les détails des alertes,
l'état persistant, les timeouts, les événements tardifs,
les doublons et le nettoyage de l'historique ont été contrôlés.

Cette vérification confirme l'équivalence sur les scénarios
simulés testés.

Cependant, le benchmark en conditions réelles n'a pas montré
d'amélioration globale de la latence.

La modification simultanée de la logique de traitement et
du parallélisme ne permet pas d'attribuer précisément
le résultat à un seul facteur.

### 6.5. V2.1 — Réduction du parallélisme

La version V2.1 réduit le nombre de threads Spark de quatre
à deux, tout en conservant les quatre partitions du state store
et le checkpoint V2.

```text
Spark Master : local[2]
Shuffle partitions : 4
```

La latence moyenne estimée de publication passe
de 9,531 secondes à 8,886 secondes.

Le gain observé par rapport à V2 est de 6,77 %.

Cette configuration reste toutefois moins performante
que la V1 optimisée selon la latence moyenne de publication.

### 6.6. V2.2 — RocksDB Changelog Checkpointing

La version V2.2 active le mécanisme Changelog Checkpointing
de RocksDB.

```text
spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true
```

Cette configuration vise à réduire certains coûts liés
à la persistance de l'état.

| Indicateur | V2.1 | V2.2 |
|---|---:|---:|
| Moyenne publication | 8,886 s | 9,134 s |
| P95 publication | 18,695 s | 15,877 s |
| P99 publication | 25,851 s | 18,874 s |
| Maximum publication | 30,156 s | 20,973 s |

La latence moyenne augmente d'environ 2,79 %.

En revanche, les latences élevées deviennent moins importantes :

- Réduction du P95.
- Réduction du P99.
- Réduction de la latence maximale.

L'optimisation améliore certains comportements en fin de
distribution, mais ne permet pas d'atteindre l'objectif
de latence globale.

## 7. Diagnostic avec Spark UI

L'analyse des métriques de Spark Structured Streaming
a permis d'identifier les opérations les plus coûteuses.

Les observations principales sont les suivantes :

- L'opération addBatch représente la majeure partie du temps
  de traitement des micro-batches.
- Certains micro-batches dépassent largement le trigger configuré
  à 2 secondes.
- Le stage comprenant le traitement stateful et l'écriture
  des alertes est le plus coûteux parmi les stages analysés.
- Les volumes de Shuffle observés sont faibles.
- Aucun spill mémoire ou disque n'a été observé dans les
  stages sélectionnés.
- Les coûts de traitement diminuent après les premiers batches,
  mais certaines variations persistent.

Les mesures du temps CPU JVM ne couvrent pas nécessairement
l'ensemble du travail effectué dans les processus Python.

Il n'est donc pas possible d'attribuer le coût du stage
exclusivement à l'écriture Kafka, aux fonctions Python
ou au state store à partir de ces seules métriques.

## 8. Vérification fonctionnelle de la V2.2

### 8.1. Transactions

| Indicateur | Résultat |
|---|---:|
| Transactions confirmées | 3001 |
| Transactions distinctes | 3001 |
| Transactions échouées | 0 |
| Débit confirmé | 25,00 tx/s |
| Fraudes injectées | 334 |
| Taux réel de fraude injectée | 11,13 % |
| Lag Kafka final | 0 |

### 8.2. Alertes

| Indicateur | Résultat |
|---|---:|
| Alertes lues | 888 |
| Alertes uniques | 888 |
| Doublons observés | 0 |
| Alertes hors benchmark | 0 |
| Latences négatives | 0 |

### 8.3. Répartition des alertes par règle

| Règle | Alertes |
|---|---:|
| Montant anormal | 26 |
| Rafale | 494 |
| Voyage impossible | 334 |
| Commerçant à risque | 34 |
| Total | 888 |

Une transaction peut déclencher plusieurs règles.

Le nombre total d'alertes ne correspond donc pas nécessairement
au nombre de transactions frauduleuses injectées.

Ces résultats ne constituent pas une mesure de précision,
de rappel ou de F1-score.

Ces indicateurs devront être calculés lors de la phase
d'évaluation, en respectant les conventions définies dans
le contrat de données.

### 8.4. Tests unitaires

Les tests du producteur et des règles de fraude ont été
exécutés avec succès pendant les expérimentations :

```text
36 passed
```

## 9. Validation fonctionnelle de la version retenue

Après les expérimentations, la version V1 optimisée
a été restaurée pour la suite du projet.

Des validations complémentaires ont été réalisées sur
cette version.

### 9.1. Test de bout en bout

| Indicateur | Résultat |
|---|---:|
| Transactions contrôlées | 12 |
| Alertes attendues | 4 |
| Alertes obtenues | 4 |
| Alertes uniques | 4 |
| Doublons observés | 0 |
| Règles validées | 4/4 |

Test :

```text
tests/test_streaming_e2e.py
```

### 9.2. Test de récupération après redémarrage

Le scénario consiste à traiter cinq transactions d'une même
carte, arrêter Spark, publier une sixième transaction
pendant l'arrêt, puis redémarrer Spark avec le même checkpoint.

| Indicateur | Résultat |
|---|---|
| Récupération de l'historique | OK |
| Transaction publiée pendant l'arrêt | Traitée |
| Règle déclenchée | rafale |
| Alertes attendues | 1 |
| Alertes obtenues | 1 |
| Republications observées | 0 |
| Lag final | 0 |

Test :

```text
tests/test_streaming_restart_e2e.py
```

Ce test valide la récupération après un arrêt contrôlé.
Il ne valide pas toutes les situations de crash brutal
pendant un micro-batch.

## 10. Configuration recommandée

La version V1 optimisée est retenue pour la suite du projet.

### Configuration retenue

| Paramètre | Valeur |
|---|---|
| Spark Master | local[2] |
| Shuffle partitions | 2 |
| Watermark | 10 secondes |
| Trigger | 2 secondes |
| State store | RocksDB |
| Max offsets per trigger | 500 |
| Publication | foreachBatch |

### Principaux résultats observés

| Indicateur | Résultat |
|---|---:|
| Débit confirmé | 24,97 tx/s |
| Latence moyenne de détection | 5,486 s |
| Médiane de détection | 4,075 s |
| Détections sous 5 secondes | 67,28 % |
| Latence moyenne estimée de publication | 5,735 s |
| Médiane de publication | 4,325 s |
| Publications sous 5 secondes | 64,98 % |
| P95 de publication | 18,488 s |
| Échecs producteur | 0 |
| Doublons d'alertes observés | 0 |

Cette version représente un compromis entre la simplicité
du pipeline et les performances de publication observées.

Elle est retenue selon la latence moyenne de publication
et la proportion d'alertes sous 5 secondes, sans prétendre
être optimale pour tous les indicateurs.

La V1 initiale obtient notamment de meilleurs résultats
pour certaines latences extrêmes et pour la moyenne
de détection.

Les expérimentations V2 sont conservées sous forme de résultats
documentés. Elles ne constituent pas la configuration active
retenue pour l'intégration.

## 11. Analyse critique et limites

### Objectifs atteints

- Le débit minimal de 20 transactions par seconde est atteint
  dans les benchmarks réalisés.
- Toutes les transactions soumises par le producteur ont été
  confirmées dans Kafka pour les essais présentés.
- Les quatre règles de fraude produisent des alertes.
- Aucun doublon d'alerte n'a été observé dans les plages analysées.
- La récupération des offsets et de l'état métier après un
  arrêt contrôlé a été validée.
- Le pipeline est fonctionnel dans l'environnement testé.

### Objectif de latence

L'objectif d'une latence de détection inférieure à 5 secondes
n'est pas satisfait pour l'ensemble des transactions alertées.

La V1 initiale présente une latence moyenne de détection
de 4,624 secondes, mais seulement 66,29 % des alertes
sont détectées sous 5 secondes.

La V1 optimisée présente une moyenne de détection
de 5,486 secondes et 67,28 % des alertes sous 5 secondes.

Pour la publication estimée dans Kafka, la meilleure moyenne
observée est de 5,735 secondes.

Les performances ne permettent donc pas de garantir
un délai systématiquement inférieur à 5 secondes.

### Limites expérimentales

- Les benchmarks ont été réalisés dans un environnement
  local WSL2 avec des ressources limitées.
- Les conditions des six essais ne sont pas strictement identiques.
- Les phases d'échauffement diffèrent selon les versions.
- L'état accumulé dans les checkpoints influence le traitement.
- Le contenu et la taille des micro-batches varient.
- Le nombre d'alertes générées diffère selon les essais.
- L'étude ne repose pas sur un rejeu strictement identique
  d'un même jeu de transactions.
- Les résultats ne permettent pas d'isoler rigoureusement
  l'effet de chaque optimisation.
- Les données de référence utilisées sont provisoires.
- Les résultats sont spécifiques à des transactions simulées.

### Garanties de livraison

L'idempotence Kafka réduit les doublons liés aux nouvelles
tentatives d'envoi du producteur.

Le pipeline Spark utilisant foreachBatch et le sink Kafka natif
reste soumis à une garantie de livraison at-least-once.

En cas de panne après la publication des alertes et avant
la validation du checkpoint, un micro-batch peut être retraité.

L'identifiant déterministe alert_id facilite la déduplication
dans les systèmes consommateurs, mais ne garantit pas à lui seul
l'absence de republications dans Kafka.

## 12. Travaux futurs et intégration

Les prochaines étapes concernent principalement l'intégration
avec la partie stockage et analytique :

- Intégration des références issues de la couche Gold Iceberg.
- Stockage des transactions dans Cassandra.
- Construction des couches Bronze, Silver et Gold.
- Déduplication des données dans le stockage analytique.
- Contrôle qualité des données.
- Orchestration des traitements batch.
- Évaluation de la précision, du rappel et du F1-score.
- Validation de la cohérence entre streaming et batch.
- Mesure des performances du pipeline complet.

Des expérimentations complémentaires pourront également
être réalisées pour mieux caractériser la variabilité
des latences et les comportements après un arrêt brutal.

Ces travaux ne sont pas présentés comme déjà réalisés
ou validés dans cette étude.

## 13. Conclusion

Les expérimentations menées sur PayTanja montrent que
le pipeline Kafka-Spark est capable de traiter un flux
de transactions bancaires simulées à un débit supérieur
à 20 transactions par seconde et de générer des alertes
selon quatre règles de détection de fraude.

La version V1 optimisée a été retenue pour la suite du projet
en raison de sa simplicité et de ses performances observées
jusqu'à la publication Kafka.

Les tests unitaires, les scénarios de bout en bout et le test
de redémarrage contrôlé confirment le fonctionnement
des principaux composants de cette version.

L'objectif de débit est atteint, tandis que l'objectif
de latence inférieur à 5 secondes pour toutes les alertes
reste non satisfait.

Cette limite devra être prise en compte lors de l'intégration
du pipeline complet et de l'analyse finale des performances.

## 14. Documents associés

- [README du projet](../README.md)
- [Contrat de données et interfaces d'intégration](data_contract.md)
