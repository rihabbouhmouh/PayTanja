
# PayTanja — Contrat de donnees entre Student 1 et Student 2

## 1. Objectif

Ce document definit les schemas, les formats et les interfaces
permettant d'integrer la partie streaming developpee par Student 1
avec la partie stockage et traitement batch de Student 2.

Ce contrat constitue une proposition technique a valider
ensemble avant l'integration finale.

## 2. Repartition des responsabilites

### Student 1

- Generation des transactions.
- Ingestion Kafka.
- Detection de fraude avec Spark Structured Streaming.
- Gestion du temps evenementiel et de l'etat.
- Publication des alertes dans Kafka.
- Tests fonctionnels et mesures de performance.

### Student 2

- Cassandra et sink Cassandra.
- Stockage historique Iceberg Bronze.
- Transformations Silver.
- Controle qualite.
- Tables Gold.
- DAG Airflow.
- Evaluation de la precision et du rappel.

### Travail commun

- Integration des composants.
- Validation des interfaces.
- Actualisation de la reference Gold.
- Tests du pipeline complet.
- Tests de reprise apres panne.
- Rapport et soutenance.

## 3. Configuration Kafka

### Brokers externes

localhost:9092,localhost:9094,localhost:9095

### Broker interne Docker

kafka-1:19092

### Topics

| Topic | Partitions | Replication | Cle |
|---|---:|---:|---|
| transactions | 6 | 3 | carte_id |
| alertes | 3 | 3 | alert_id |

Les deux topics utilisent min.insync.replicas=2.

Le producteur utilise acks=all et l'idempotence.

## 4. Schema du topic transactions

Les messages sont serialises en JSON UTF-8.

| Champ | Type logique | Description |
|---|---|---|
| tx_id | String UUID | Identifiant unique de transaction |
| carte_id | String | Identifiant fictif de la carte |
| commercant_id | String | Identifiant du commercant |
| timestamp | String ISO 8601 | Temps evenementiel UTC |
| montant | Double | Montant de la transaction |
| devise | String | Devise MAD |
| ville | String | Ville de la transaction |
| latitude | Double | Latitude GPS |
| longitude | Double | Longitude GPS |
| fraude_injectee | Boolean | Label reserve a l'evaluation |
| type_fraude_injectee | String nullable | Type de fraude injectee |

### Exemple de transaction normale

{
  "tx_id": "8d291aaf-9131-4dc4-a56e-3a6740a0ea34",
  "carte_id": "CARD_0001",
  "commercant_id": "MERCHANT_001",
  "timestamp": "2026-12-15T16:46:01.873149+00:00",
  "montant": 150.00,
  "devise": "MAD",
  "ville": "Tanger",
  "latitude": 35.7595,
  "longitude": -5.8340,
  "fraude_injectee": false,
  "type_fraude_injectee": null
}

### Contraintes

- tx_id doit etre unique.
- carte_id est la cle Kafka.
- Les timestamps doivent etre interpretes en UTC.
- Les montants normaux doivent etre strictement positifs.
- Les identifiants sont des donnees fictives.
- Les labels sont reserves a l'evaluation.
- Aucune regle de detection ne doit lire les labels.

## 5. Schema du topic alertes

| Champ | Type logique | Description |
|---|---|---|
| alert_id | String | Identifiant deterministe de l'alerte |
| tx_id | String UUID | Transaction concernee |
| carte_id | String | Carte concernee |
| commercant_id | String | Commercant concerne |
| timestamp | String ISO 8601 | Temps de la transaction |
| detected_at | String ISO 8601 | Temps de detection UTC |
| ville | String | Ville de la transaction |
| montant | Double | Montant concerne |
| regle | String | Regle declenchee |
| score | Double | Score compris entre 0 et 1 |
| details | Objet JSON | Informations propres a la regle |

### Exemple d'alerte

{
  "alert_id": "identifiant_sha256_deterministe",
  "tx_id": "8d291aaf-9131-4dc4-a56e-3a6740a0ea34",
  "carte_id": "CARD_0001",
  "commercant_id": "MERCHANT_001",
  "timestamp": "2026-12-15T16:46:01.873149+00:00",
  "detected_at": "2026-12-15T16:46:03.200000+00:00",
  "ville": "Tanger",
  "montant": 4500.00,
  "regle": "montant_anormal",
  "score": 1.0,
  "details": {
    "information": "Exemple illustratif"
  }
}

La structure interne de details varie selon la regle.
Le champ doit pouvoir etre conserve sous forme de JSON
ou de chaine JSON sans perte d'information.

### Identifiant d'alerte

alert_id est calcule de maniere deterministe a partir
de tx_id et du nom de la regle.

Une transaction peut declencher plusieurs alertes.

Le meme couple (tx_id, regle) doit correspondre au
meme alert_id.

## 6. Noms officiels des regles

Les noms utilises dans les alertes et les labels
doivent rester compatibles.

| Regle | Code |
|---|---|
| Montant anormal | montant_anormal |
| Rafale | rafale |
| Voyage impossible | voyage_impossible |
| Commercant a risque | commercant_risque |

Ces noms sont sensibles a la casse.

Ils doivent etre conserves dans Kafka, Iceberg Silver,
Iceberg Gold et lors de l'evaluation.

## 7. Definition des regles de detection

### Montant anormal

Montant strictement superieur a dix fois la moyenne
habituelle de la carte.

### Rafale

Plus de cinq transactions distinctes pour une carte
dans une fenetre evenementielle de 60 secondes.

### Voyage impossible

Deux transactions d'une meme carte dans des villes
distantes de plus de 300 kilometres, en moins de
30 minutes.

### Commercant a risque

Transaction effectuee chez un commercant present
dans la liste de surveillance.

## 8. Event time et watermark

Le streaming utilise le timestamp de la transaction
comme temps evenementiel.

Watermark configure : 10 secondes.

Trigger Spark : 2 secondes.

Le watermark permet de gerer les evenements tardifs
et de limiter la conservation de l'etat.

Une transaction peut etre trop tardive pour participer
a la detection sans pour autant devoir etre supprimee
de l'historique Bronze.

Le stockage historique ne doit donc pas dependre
uniquement de la sortie des regles de fraude.

## 9. Interface proposee pour Cassandra et Iceberg

Le streaming actuel de Student 1 produit uniquement
des alertes en sortie de la detection stateful.

Cette sortie ne contient pas toutes les transactions.

### Proposition d'integration

Requete streaming 1 :

- Lecture de transactions.
- Detection des fraudes.
- Publication dans alertes.
- Checkpoint independant.

Requete streaming 2 :

- Lecture de transactions.
- Ecriture Cassandra.
- Ecriture Iceberg Bronze.
- Checkpoint independant.

L'ingestion des alertes dans Iceberg peut etre realisee
par une requete dediee ou un traitement batch utilisant
des offsets persistants, selon les ressources disponibles.

Cette organisation devra etre validee par les deux
etudiants avant l'integration.

### Cassandra

Toutes les transactions valides doivent etre
accessibles pour la requete des 20 dernieres
transactions d'une carte.

Proposition de modele :

- Cle de partition : carte_id.
- Clustering : timestamp et tx_id.
- Ordre temporel decroissant.
- Lecture avec LIMIT 20.

Le schema CQL, le sink et les niveaux de coherence
seront implementes par Student 2.

### Iceberg Bronze transactions

La table doit conserver toutes les transactions,
qu'elles declenchent ou non une alerte.

Cle logique : tx_id.

Strategie demandee :

- foreachBatch.
- MERGE sur tx_id.
- Checkpoint persistant.
- Absence de doublons apres reprise.

Les labels d'evaluation doivent etre conserves.

Les donnees invalides ou trop tardives doivent
faire l'objet d'une politique explicite d'audit
ou de quarantaine, sans perte silencieuse.

### Iceberg alertes

Une table d'alertes est recommandee pour conserver
les resultats de la detection.

Cle logique : alert_id.

Strategie proposee :

- MERGE sur alert_id.
- Deduplication des alertes.
- Conservation du tx_id pour la jointure analytique.

L'implementation du stockage appartient a Student 2.

## 10. Interface Silver et evaluation

Silver devra permettre d'associer chaque transaction
aux alertes correspondantes via tx_id.

Une transaction sans alerte doit rester presente.

Une jointure gauche ou une agregation prealable
des alertes par tx_id est recommandee.

Attention : une jointure directe avec plusieurs alertes
par transaction peut multiplier artificiellement
le nombre de transactions et les montants.

Il faut garantir une seule ligne par tx_id dans la
table Silver des transactions.

Les resultats de detection peuvent etre representes
par des indicateurs booleens :

- detect_montant_anormal
- detect_rafale
- detect_voyage_impossible
- detect_commercant_risque

Ces champs doivent etre derives des alertes reelles,
jamais des labels injectes.

## 11. Definition des labels positifs

L'evaluation principale proposee est une evaluation
par transaction et par regle.

Pour chaque regle r :

Label positif :

fraude_injectee = true
ET type_fraude_injectee = r

Prediction positive :

Une alerte de regle r existe pour le tx_id considere.

Cette definition permet de construire les vrais positifs,
faux positifs, vrais negatifs et faux negatifs.

### Limite du scenario rafale

Le generateur peut marquer plusieurs transactions
d'une meme rafale comme fraudees.

Cependant, la regle ne peut declencher une alerte
qu'a partir de la sixieme transaction de la fenetre.

Les cinq premieres transactions peuvent donc etre
etiquetees comme frauduleuses sans etre detectables
individuellement par cette regle a cet instant.

Cette difference doit etre expliquee lors de
l'interpretation du rappel.

### Limite du voyage impossible

La fraude est detectable apres observation
d'une seconde transaction incompatible avec la premiere.

Si les deux transactions du scenario sont etiquetees
comme frauduleuses, cela peut diminuer le rappel
calcule par transaction.

Une evaluation supplementaire par episode de fraude
pourrait etre envisagee, mais elle necessiterait un
identifiant de scenario explicite dans le generateur.

Il ne faut pas inventer cet identifiant a partir
des donnees actuelles.

## 12. Interface Iceberg Gold

Schema propose pour la table des moyennes par carte :

| Champ | Type Spark | Description |
|---|---|---|
| carte_id | String | Identifiant unique de carte |
| montant_moyen | Double | Moyenne habituelle utilisee |
| nb_transactions | Long | Nombre de transactions de reference |
| date_calcul | Timestamp | Date UTC du dernier calcul |

Contraintes :

- Une seule ligne par carte_id.
- montant_moyen strictement positif.
- nb_transactions positif pour une moyenne observee.
- Les references manquantes doivent etre identifiees.
- Les references provisoires doivent etre distinguees
  des moyennes calculees.
- Les mises a jour doivent etre idempotentes.

### Initialisation

Au premier lancement, la table Gold peut ne pas
encore exister.

Student 1 fournit une reference JSON provisoire :

~/paytanja_data/reference/card_means.json

Cette reference contient les moyennes simulees
pour les 500 cartes.

Une fois Iceberg disponible, il faudra definir une
initialisation Gold commune, ou utiliser des
transactions historiques normales de reference.

### Contamination des moyennes

Les fortes valeurs suspectes peuvent augmenter
artificiellement les moyennes habituelles.

La politique de calcul devra etre justifiee, par exemple
en utilisant une moyenne historique et une exclusion
prudente des transactions signalees comme suspectes.

Cette exclusion peut introduire un biais et devra
etre documentee.

Le champ fraude_injectee ne doit pas servir au calcul
des references utilisees par les regles de detection.

### Actualisation quotidienne

La jointure actuelle utilise une reference statique
chargee au demarrage de Spark.

Strategie proposee pour l'integration :

1. Airflow termine le traitement Gold.
2. Le controle qualite confirme la validite de Gold.
3. Spark Streaming est arrete proprement.
4. Spark est redemarre avec son checkpoint existant.
5. La nouvelle reference Gold est chargee.

La compatibilite de cette actualisation avec l'etat
historique Spark devra etre testee.

La nouvelle moyenne ne doit pas modifier silencieusement
les anciennes decisions de detection.

## 13. Indicateurs quotidiens

Les indicateurs de risque Gold doivent inclure :

- Jour UTC.
- Ville.
- Nombre de transactions uniques.
- Montant total.
- Nombre d'alertes uniques par regle.

Le nombre d'alertes peut etre superieur au nombre
de transactions suspectes, car une transaction
peut declencher plusieurs regles.

Les agregations doivent eviter le double comptage
des montants lors des jointures avec les alertes.

## 14. Fiabilite et redemarrage

Les checkpoints Spark permettent la recuperation
des offsets et de l'etat du traitement.

Student 1 a valide un scenario d'arret controle :

- Cinq transactions traitees.
- Arret complet de Spark.
- Sixieme transaction publiee pendant l'arret.
- Redemarrage avec le meme checkpoint.
- Une seule alerte rafale observee.
- Lag final nul.

Ce test confirme la reprise dans le scenario teste.

Le sink Kafka peut presenter une semantique
at-least-once lors de certaines pannes.

L'idempotence Kafka et alert_id deterministe ne
garantissent pas automatiquement un exactly-once
de bout en bout.

La deduplication durable des transactions devra
s'appuyer sur tx_id dans Bronze.

La deduplication durable des alertes devra
s'appuyer sur alert_id dans la table des alertes.

## 15. Points a valider ensemble

- Nom du catalogue Iceberg.
- Noms definitifs des tables Bronze, Silver et Gold.
- Emplacement partage du warehouse.
- Dependances Spark Iceberg.
- Schema exact Cassandra.
- Nombre de requetes streaming simultanees.
- Strategie de stockage durable des alertes.
- Politique de calcul des moyennes.
- Actualisation de la reference Gold.
- Gestion des donnees tardives et invalides.
- Separation des donnees de tests et d'evaluation.
- Tests de reprise du pipeline complet.
- Performances sur la machine disponible.

## 16. Statut du document

Ce contrat decrit les interfaces existantes de
Student 1 et les interfaces recommandees pour
Student 2.

Il ne signifie pas que Cassandra, Iceberg ou
Airflow sont deja implementes.

Ces composants seront developpes par Student 2,
puis integres et testes conjointement.
