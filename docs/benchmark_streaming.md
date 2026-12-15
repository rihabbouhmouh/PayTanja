
# PayTanja — Evaluation des performances Streaming

## 1. Objectifs

- Garantir un debit minimal de 20 transactions par seconde.
- Detecter les transactions suspectes en temps reel.
- Viser une latence inferieure a 5 secondes.
- Verifier l'absence de doublons observes.
- Evaluer l'impact des optimisations Spark.

## 2. Environnement experimental

- Windows avec WSL 2 et Ubuntu 24.04.
- Python 3.12.3.
- OpenJDK 21.
- Apache Spark 4.1.4.
- Apache Kafka 4.4.0.
- Cluster Kafka de trois brokers.
- 8 processeurs logiques disponibles dans WSL.
- 7,7 Gio de memoire disponibles dans l'environnement WSL.

## 3. Configuration du pipeline

- Topic transactions : 6 partitions, replication 3.
- Topic alertes : 3 partitions, replication 3.
- Producteur Kafka idempotent avec acks=all.
- Debit cible : 25 transactions par seconde.
- Watermark : 10 secondes.
- Trigger Spark : 2 secondes.
- Gestion de l'etat avec RocksDB.
- Publication des alertes via foreachBatch.
- Reference provisoire : 500 moyennes simulees par carte.

Les quatre regles de detection sont actives :

1. Montant anormal.
2. Rafale.
3. Voyage impossible.
4. Commercant a risque.

## 4. Protocole experimental

Chaque benchmark utilise un producteur configure pour
generer environ 25 transactions par seconde pendant
120 secondes.

Les alertes sont lues dans des plages d'offsets Kafka
identifiees avant et apres chaque test.

Deux mesures de latence sont distinguees :

- Latence de detection : detected_at - timestamp.
- Latence estimee de publication :
  timestamp Kafka de l'alerte - timestamp de la transaction.

Le timestamp Kafka constitue une approximation de
l'instant de publication, pas une mesure de la reception
par une application cliente.

Pour V2.1 et V2.2, une phase d'echauffement de
60 secondes precede le benchmark officiel.

## 5. Resultats experimentaux

| Version | Alertes mesurees | Moyenne publication (s) | P95 (s) | P99 (s) | Maximum (s) | Alertes sous 5 s (%) |
|---|---:|---:|---:|---:|---:|---:|
| V1 initiale | 712 | 5,858 | 9,745 | 15,200 | 19,461 | 44,52 |
| V1 optimisee | 868 | 5,735 | 18,488 | 25,554 | 28,036 | 64,98 |
| V1 sans CyberSOC | 725 | 7,832 | 21,156 | 27,538 | 31,291 | 31,17 |
| V2 local[4] | 664 | 9,531 | 27,344 | 40,024 | 44,047 | 29,97 |
| V2.1 local[2] | 820 | 8,886 | 18,695 | 25,851 | 30,156 | 15,61 |
| V2.2 RocksDB Changelog | 888 | 9,134 | 15,877 | 18,874 | 20,973 | 9,68 |

Aucun doublon d'identifiant d'alerte n'a ete observe
dans les plages mesurees.

## 6. Optimisations et experimentations

### V1 optimisee

Suppression des actions Spark redondantes :

- count()
- groupBy().count().show()
- persistance devenue inutile pour une seule action.

Commit de reference : 1493f41.

### V2

Optimisation des fonctions de detection et de la gestion
de l'historique par carte.

Passage a local[4] avec quatre partitions Shuffle.

Une verification d'equivalence sur des micro-batches
simules a ete realisee entre V1 et V2.

### V2.1

Reduction du nombre de threads Spark de quatre a deux,
tout en conservant les quatre partitions du state store
et le checkpoint V2.

### V2.2

Activation du Changelog Checkpointing de RocksDB :

spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true

Cette optimisation a reduit le P95 par rapport a V2.1,
mais n'a pas ameliore la latence moyenne.

## 7. Diagnostic Spark UI

Les analyses Spark UI ont montre que l'operation
addBatch represente la majeure partie du temps des
micro-batches.

Le stage comprenant le traitement stateful et
l'ecriture des alertes est le plus couteux.

Aucun spill memoire ou disque n'a ete observe lors
de l'analyse des stages selectionnes.

Les volumes de Shuffle observes sont faibles.

## 8. Verification fonctionnelle V2.2

- Transactions confirmees : 3001.
- Transactions distinctes : 3001.
- Debit confirme : 25,00 transactions/seconde.
- Transactions echouees : 0.
- Lag Kafka final : 0.
- Alertes distinctes : 888.
- Doublons d'alertes observes : 0.
- Tests unitaires : 36 reussis.
- Watermark : 10 secondes.
- Checkpoint conserve lors des redemarrages V2.

### Repartition des alertes V2.2

| Regle | Alertes |
|---|---:|
| Montant anormal | 26 |
| Rafale | 494 |
| Voyage impossible | 334 |
| Commercant a risque | 34 |
| Total | 888 |

Ces nombres ne constituent pas une mesure de precision
ou de rappel. Ces indicateurs devront etre calcules
par comparaison avec les labels des transactions Silver.

## 9. Configuration recommandee

La V1 optimisee constitue la meilleure candidate
observee selon la latence moyenne de publication
et la proportion d'alertes produites sous 5 secondes.

Ses resultats sont :

- Latence moyenne estimee : 5,735 secondes.
- Alertes sous 5 secondes : 64,98 %.
- Aucun doublon d'alerte observe pendant le benchmark.

La configuration devra etre reevaluee apres
integration de Cassandra et Iceberg.

## 10. Analyse critique et limites

1. Le debit minimal demande est atteint.
2. Les quatre regles produisent des alertes dans Kafka.
3. L'objectif de latence inferieure a 5 secondes
   n'est pas entierement atteint.
4. La suppression des actions Spark redondantes
   constitue une optimisation relativement simple.
5. L'augmentation du parallelisme n'a pas donne
   de gain dans les conditions observees.
6. Le Changelog Checkpointing a reduit certaines
   latences extremes sans ameliorer la moyenne.
7. Les conditions des six benchmarks ne sont pas
   strictement identiques.
8. L'historique, l'echauffement et la charge de la
   machine influencent la comparaison.
9. L'absence de doublons observes ne constitue pas
   une garantie exactly-once apres toute panne.
10. Les performances finales devront etre mesurees
    sur le pipeline complet avec Cassandra et Iceberg.

## 11. Travaux restants

- Integration de la reference Gold Iceberg.
- Integration du stockage Bronze avec MERGE.
- Integration du sink Cassandra.
- Tests complets de reprise apres panne.
- Evaluation de la precision et du rappel.
- Mesure des performances du pipeline integre.
