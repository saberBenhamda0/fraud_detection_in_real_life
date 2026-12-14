# PayTanja — Producer et tests Spark

## 1. Objectifs

- **Mission 1.** Produire un trafic normal régulier et quatre scénarios de fraude synthétiques, fiabiliser la soumission à Kafka et couvrir le Producer par des tests permanents.
- **Mission 2.** Tester les quatre règles Spark de production, le contrat des alertes, l'indépendance du label et le nettoyage Bronze → Silver. Reproduire les écarts métier sur des données synthétiques.

La base des deux missions est le commit `563b57fd5278d25304fe7859fd5aa49b6336f724`. La branche de travail est `producer-and-tests`.

## 2. Architecture concernée

```text
Producer -> Kafka transactions -> Spark Structured Streaming -> Kafka alertes
                                      |                           |
                                      +-> Bronze transactions     +-> Bronze alertes
                                      +-> Cassandra
Bronze transactions -> Silver transactions -> Gold (traitements planifiés par Airflow)
```

Le parseur Spark normalise les transactions. `detection_frame()` fournit les colonnes métier aux quatre règles. Le sink des transactions conserve `evaluation_label` dans Bronze pour l'évaluation. Le sink des alertes prépare une clé et une valeur JSON pour Kafka. La topologie et les points d'entrée sont décrits dans [streaming/app.py](../streaming/app.py), [streaming/sinks.py](../streaming/sinks.py) et le [DAG Airflow](../infra/airflow/dags/paytanja_daily.py).

## 3. État initial du Producer

Les défauts Python étaient de 40 cartes et 5 transactions/s. Les réglages 500/20 figuraient déjà dans l'environnement Compose. Le générateur contenait huit villes et 30 commerçants normaux, sélectionnait aléatoirement la carte et la ville du trafic normal et dormait après chaque lot. L'envoi utilisait `kafka-python` avec `acks=all`, cinq retries configurés, sans idempotence active ni traitement du résultat asynchrone de `send()`.

## 4. Améliorations apportées

[Les défauts Python](../config/settings.py#L111) et le [gabarit d'environnement](../infra/.env.example) fixent la cible à 500 cartes et 20 transactions/s. Le gabarit expose les paramètres nécessaires et laisse vides les champs sensibles. [Le point d'entrée du Producer](../producer/main.py) rythme chaque soumission, y compris au sein d'un lot injecté, à partir d'une horloge monotone. Le temps passé dans les appels Kafka entre dans l'intervalle. Après un blocage, la cadence repart de la dernière mise en file réussie.

## 5. Configuration Kafka et garanties de livraison

| Élément | Comportement |
|---|---|
| Client | `confluent-kafka==2.16.2`, installé par le Dockerfile existant via `producer/requirements.txt`. |
| Paramètres | `bootstrap.servers` selon `KAFKA_BOOTSTRAP_SERVERS`, `acks=all`, `enable.idempotence=True` et `linger.ms=50`. |
| Contrat | Sujet configuré par `KAFKA_TRANSACTIONS_TOPIC`. Clé Kafka et champ JSON `card_id` identiques après pseudonymisation HMAC-SHA-256. Les dix champs obligatoires sont vérifiés avant soumission. |
| Livraison | `poll(0)` traite les callbacks. Le bilan distingue les messages mis en file, confirmés, échoués et non finalisés. Un échec de livraison journalise l'identifiant de transaction et le code Kafka, puis arrête le Producer. |
| Saturation | Si la file refuse le message, le Producer retente la même soumission jusqu'à cinq tentatives au total, avec jusqu'à quatre appels à `poll(0.1)`. Il s'arrête en erreur si la file reste pleine. |
| Arrêt | Un `flush(5.0)` dans `finally` traite les messages en attente. Des messages non finalisés ou un callback d'échec donnent un statut d'échec, y compris quand `flush()` retourne zéro. |

L'idempotence protège contre les doublons issus des retries du client dans une session Producer. La livraison après redémarrage et la sémantique de bout en bout restent des sujets d'intégration. Le constructeur natif a accepté `acks=all` avec l'idempotence et rejeté `acks=1` avec `_INVALID_ARG` en local. [Implémentation](../producer/main.py#L27) · [Tests Kafka](../tests/test_kafka_producer.py#L149)

## 6. Génération des transactions normales et injectées

Le [générateur](../producer/generator.py) répartit 500 cartes sur Paris, Lyon, Marseille, Lille, Toulouse et Bordeaux. Le trafic normal parcourt les cartes à tour de rôle. Le numéro de carte fixe sa ville et ses coordonnées. Les 100 commerçants normaux, de `m-0001` à `m-0100`, restent distincts de la watchlist. La rotation normale continue sans saut lors des injections.

| Scénario injecté | Données vérifiées |
|---|---|
| Montant inhabituel | Montant entre 4 000 et 9 000 EUR. Ville habituelle de la carte. |
| Burst | Six transactions de la même carte et de la même ville, avec cinq secondes entre événements, soit 25 s au total. |
| Déplacement impossible | Même carte, de Paris à Marseille en huit minutes. Distance Haversine de 660,478 km. |
| Commerçant risqué | Identifiant issu de la watchlist du projet. |

`fraude_injectee` vaut `False` pour le trafic normal et `True` pour les injections. Il sert à l'évaluation. La graine du sondage fixe les sélections aléatoires. Les UUID et les horodatages générés à l'exécution ont leurs propres sources.

## 7. Organisation des tests

- [Générateur](../tests/test_generator.py) et [Producer Kafka](../tests/test_kafka_producer.py) couvrent les données, le protocole de soumission et les cas d'échec. Le client natif est utilisé pour la validation de configuration. Les envois, l'horloge et les callbacks sont simulés avec des doubles de test.
- [Smoke tests Spark](../tests/test_spark_environment.py) vérifient le démarrage, les DataFrames, l'agrégation, la jointure et les timestamps. La [fixture](../tests/conftest.py) ouvre Spark sur demande.
- [Règles](../tests/test_rules.py), [alertes et labels](../tests/test_alerts.py) et [Silver](../tests/test_silver.py) appellent les fonctions de production sur des DataFrames synthétiques, avec des schémas explicites.

Les tests d'indépendance comparent des multisets d'alertes pour `True`, `False`, `null`, label absent et labels mixtes. Ils comparent les identifiants métier, la règle, le score, le timestamp d'événement et les détails. Seuls l'UUID d'alerte et `detected_at` varient à l'exécution.

## 8. Environnement local

| Composant | Version validée |
|---|---|
| CPython | 3.12.10 |
| Java | Eclipse Temurin 21.0.13.1+2, Windows x64 |
| PySpark | 4.1.2, avec Py4J 0.10.9.9 |
| pytest | 9.2.0 |
| confluent-kafka | 2.16.2 |

`requirements-test.txt` installe les dépendances Python requises, y compris celles du Producer. Spark utilise `local[2]`, UTC, deux partitions de shuffle et l'interface Web désactivée. Le [guide Spark local](local-spark-tests.md) décrit la vérification du JDK et les avertissements Windows observés.

## 9. Commandes d'exécution

Depuis la racine du dépôt, adapter `JAVA_HOME` au JDK 21 installé sur la machine. Les variables ci-dessous ont la portée du terminal courant.

**PowerShell**

```powershell
# Utiliser une installation Python 3.12.10.
python --version
python -m venv .venv
.\.venv\Scripts\Activate.ps1
$env:JAVA_HOME = 'C:\chemin\vers\le-jdk-21'
$env:Path = "$(Join-Path $env:JAVA_HOME 'bin');$env:Path"
$env:PYSPARK_PYTHON = (Resolve-Path '.\.venv\Scripts\python.exe').Path
# Reproduire la session Windows utilisée pour cette validation locale.
Remove-Item Env:HADOOP_HOME -ErrorAction SilentlyContinue
java -version
.\.venv\Scripts\python.exe -m pip install -r requirements-test.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m pytest tests/ -v -rxX --junitxml=.pytest_cache/final-results.xml
```

L'activation est facultative lorsque les commandes appellent directement l'interpréteur du `.venv`. Les commandes Linux ci-dessous sont l'équivalent proposé. La validation rapportée a été réalisée sous Windows.

**Linux**

```bash
python3.12 --version
python3.12 -m venv .venv
source .venv/bin/activate
export JAVA_HOME=/chemin/vers/le-jdk-21
export PATH="$JAVA_HOME/bin:$PATH"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
java -version
.venv/bin/python -m pip install -r requirements-test.txt
.venv/bin/python -m pip check
.venv/bin/python -m pytest tests/ -v -rxX --junitxml=.pytest_cache/final-results.xml
```

## 10. Résultats détaillés

Validation finale du code au commit `7851d0c3d3cb20e466473ba155be4d8427bd429d`. `pip check` a réussi et aucune JVM Spark de test n'est restée active. Le rapport JUnit a été écrit dans `.pytest_cache/final-results.xml`.

| Module | Collectés | Réussis | XFail stricts |
|---|---:|---:|---:|
| Générateur | 16 | 16 | 0 |
| Producer Kafka | 18 | 18 | 0 |
| Environnement Spark | 5 | 5 | 0 |
| Règles de fraude | 28 | 26 | 2 |
| Alertes et indépendance du label | 14 | 14 | 0 |
| Silver | 14 | 13 | 1 |
| **Total** | **95** | **92** | **3** |

Bilan pytest **92 passed, 3 xfailed in 262.24s**, avec 0 échec inattendu, 0 test ignoré ordinaire et 0 XPASS. Dans JUnit, les trois XFail sont encodés par des éléments `skipped` de type `pytest.xfail`.

## 11. Matrices de conformité

### Mission 1 — Producer

| Exigence | Statut | Fichier et preuve | Limite |
|---|---|---|---|
| 500 cartes | Conforme | [Défauts](../config/settings.py#L111) et [catalogue sur 10 000 transactions](../tests/test_generator.py#L63) | Échantillon synthétique. |
| 6 villes | Conforme | [Catalogue et coordonnées](../tests/test_generator.py#L63) | Villes prédéfinies. |
| 100 commerçants normaux | Conforme | [IDs m-0001 à m-0100 et séparation de la watchlist](../tests/test_generator.py#L63) | Catalogue synthétique. |
| Cible de 20 transactions/s | Conforme en configuration et simulation | [Défaut Python](../tests/test_generator.py#L59) et [50 soumissions espacées de 50 ms](../tests/test_kafka_producer.py#L343) | Débit Kafka réel à mesurer. |
| Ville fixe par carte | Conforme | [Une ville par carte](../tests/test_generator.py#L75) | Trafic normal testé. |
| Round-robin normal | Conforme | [Rotation et continuité sous injection](../tests/test_generator.py#L109) | Suite synthétique. |
| Absence de burst naturel dans les cas testés | Conforme sur l'échantillon | [Maximum de 3 transactions par carte sur 8 801 fenêtres glissantes de 1 200 positions](../tests/test_generator.py#L131) | Fenêtre par position à cadence théorique. |
| Quatre scénarios injectés | Conforme | [Tests Burst, Travel, Amount et Merchant](../tests/test_generator.py#L145) | Déclenchement de bout en bout à mesurer. |
| Coordonnées géographiques | Conforme | [Cohérence de la ville et distance Haversine](../tests/test_generator.py#L75) | Coordonnées du catalogue. |
| Conservation du label de fraude | Conforme côté Producer | [Contrat des transactions et labels](../tests/test_generator.py#L88), [valeur Kafka simulée](../tests/test_kafka_producer.py#L170) | La conservation dans Silver a son propre défaut. |
| Migration vers confluent-kafka | Conforme | [Version épinglée](../producer/requirements.txt), [construction native](../tests/test_kafka_producer.py#L158) | Image Docker et cluster à vérifier. |
| `acks=all` | Conforme en configuration | [Config constructeur](../tests/test_kafka_producer.py#L149) | Acquittements réels à vérifier. |
| `enable.idempotence=True` | Conforme en configuration | [Configurations valide et contradictoire](../tests/test_kafka_producer.py#L158) | Pannes, redémarrages et doublons réels à vérifier. |
| Clé `card_id` | Conforme en simulation | [Clé UTF-8 et sujet](../tests/test_kafka_producer.py#L170) | Distribution entre partitions à mesurer. |
| JSON UTF-8 | Conforme en simulation | [JSON accentué et dix champs](../tests/test_kafka_producer.py#L170) | Échange Kafka/Spark réel à vérifier. |
| Callbacks de livraison | Conforme en simulation | [Confirmation, compteurs et échec](../tests/test_kafka_producer.py#L202) | Confirmation du cluster à vérifier. |
| Gestion des erreurs | Conforme en simulation | [Champ manquant](../tests/test_kafka_producer.py#L193) et [exception d'envoi](../tests/test_kafka_producer.py#L314) | Scénarios de panne réels à exécuter. |
| Saturation de la file | Conforme en simulation | [Reprise de la même soumission et arrêt après cinq tentatives](../tests/test_kafka_producer.py#L252) | Sous pression réelle à vérifier. |
| Flush final | Conforme en simulation | [Arrêt et messages encore en attente](../tests/test_kafka_producer.py#L202) | Arrêt conteneur à tester en charge. |
| Configuration reproductible | Vérifiée sous Windows | [Gabarit](../infra/.env.example), [dépendances](../requirements-test.txt) et `pip check` | Équivalent Linux proposé. |
| Tests permanents | Conforme | [Générateur](../tests/test_generator.py) et [Kafka](../tests/test_kafka_producer.py), 34 réussites | Validation unitaire. |

### Mission 2 — Règles Spark et Silver

| Exigence | Statut | Fichier et preuve | Limite |
|---|---|---|---|
| Unusual Amount | Conforme localement | [Seuil strict, Gold absent et jointure par carte](../tests/test_rules.py#L65) | Actualisation de Gold à vérifier en streaming. |
| Transaction Burst | Partiel | [Cardinalité et isolement des cartes](../tests/test_rules.py#L116) | Fenêtres fixes, défaut PT-01. |
| Impossible Travel | Partiel | [Temps, carte, Haversine et dernières transactions](../tests/test_rules.py#L161) | Borne inclusive à 30 min, défaut PT-02. |
| Risky Merchant | Conforme localement | [Présence effective, appartenance, raison et watchlist vide](../tests/test_rules.py#L210) | Watchlist synthétique en test. |
| Contrat des alertes | Conforme localement | [Schéma positif et négatif](../tests/test_alerts.py#L161) | DataFrames locaux. |
| Scores de fraude | Conforme localement | [Scores, bornes et détails sur les quatre règles](../tests/test_alerts.py#L161) | Scénarios synthétiques. |
| JSON des alertes | Conforme localement | [Sérialiseur réel](../tests/test_alerts.py#L270) | Transport Kafka réel à vérifier. |
| Indépendance du label | Conforme sur les chemins testés | [Cinq variantes](../tests/test_alerts.py#L192) et [projection](../streaming/spark_parse.py#L53) | Audit limité aux transformations testées. |
| Parsing des transactions | Conforme localement | [Parsing réel, alias et projection](../tests/test_alerts.py#L234) | Entrée Kafka synthétique. |
| Qualité et contrat Silver | Conforme hors label | [Schéma, lot mixte et lot vide](../tests/test_silver.py#L162) | Transformation locale en mémoire. |
| Filtrage des invalides | Conforme localement | [Identifiants, montants et coordonnées](../tests/test_silver.py#L96), [indépendance du label](../tests/test_silver.py#L194) | Valeurs vides et nulles détaillées ci-dessous. |
| Déduplication | Conforme sur la cardinalité | [Doublons identiques et en conflit](../tests/test_silver.py#L140) | Choix du survivant sans priorité définie. |
| Conservation des données valides | Conforme localement | [Valeurs métier et horodatages](../tests/test_silver.py#L69) | Écriture Iceberg à vérifier. |
| Conservation de `evaluation_label` | Non conforme | [XFail strict du label](../tests/test_silver.py#L216) | Défaut PT-03. |

[`clean_transactions()`](../batch/bronze_to_silver.py#L32) extrait la projection, les filtres et la déduplication. `run()` utilise cette fonction et conserve la lecture Bronze, le filtre journalier UTC, les compteurs, le cache et l'écriture. Les expressions de filtre et la clé ont été comparées à la base M07. Sur un même lot synthétique, les deux versions ont compté neuf lignes dans la journée et produit les mêmes quatre lignes Silver avec le même schéma.

## 12. Défauts métier confirmés

### PT-01 — Burst à cheval sur deux minutes

- **Exigence et entrée.** Détecter plus de cinq transactions d'une carte en 60 s. Six transactions d'une même carte le 1er décembre 2026 à `10:00:50`, `10:00:55`, `10:01:00`, `10:01:05`, `10:01:10` et `10:01:15` UTC.
- **Attendu et observé.** Six alertes selon le contrat actuel d'une alerte par transaction. Spark en produit zéro. Les fenêtres fixes répartissent les 25 secondes du burst en groupes de deux et quatre. Impact potentiel sur la détection des bursts qui traversent une frontière de minute. [Agrégation Spark](../streaming/rules/burst.py#L15)
- **Reproduction.** XFail strict [`test_transaction_burst_within_60_seconds_across_minute_boundary`](../tests/test_rules.py#L128).
- **Correction proposée.** Décompte glissant de 60 s par carte ou mécanisme équivalent, avec une identité d'alerte qui déduplique les recouvrements. Après correction, rejouer les seuils, les cas à cheval, les événements tardifs et la reprise. Mesurer le coût d'état et la latence par micro-lot.

### PT-02 — Impossible Travel à exactement 30 minutes

- **Exigence et entrée.** Alerter au-delà de 300 km pour un intervalle strictement inférieur à 30 minutes. Même carte de Paris à `10:00:00` UTC vers Marseille à `10:30:00` UTC le 1er décembre 2026, à 660,478 km.
- **Attendu et observé.** Zéro alerte attendu. Spark en produit une sur `txn-later`, avec 660,5 km dans les détails et un score de 1. L'autojointure utilise `<=` pour sa borne haute, ce qui peut créer des alertes à exactement 30 min. [Prédicat temporel](../streaming/rules/travel.py#L22)
- **Reproduction.** XFail strict [`test_impossible_travel_requires_strictly_less_than_30_minutes`](../tests/test_rules.py#L193).
- **Correction proposée.** Utiliser `<`. Vérifier 29 min 59 s, 30 min, 30 min 01 s et la limite de 300 km. Valider la jointure streaming avec ses watermarks et l'impact sur les alertes.

### PT-03 — Perte du label dans Silver

- **Exigence et entrée.** Conserver la vérité terrain pour l'évaluation. Trois transactions valides `label-true`, `label-false` et `label-null` contiennent un `evaluation_label` booléen valant `True`, `False` ou `null` dans Bronze.
- **Attendu et observé.** Les lignes et leurs labels sont attendus dans Silver. Les trois lignes survivent, mais la colonne entière disparaît. La projection `COLUMNS` et le `SELECT` qui définit la table Silver omettent le champ. Silver seul ne permet donc pas de calculer la précision et le rappel à partir de cette vérité terrain. [Schéma Bronze](../storage/iceberg/tables.sql#L8) · [Projection](../batch/bronze_to_silver.py#L26) · [DDL Silver](../batch/common.py#L48)
- **Reproduction.** XFail strict [`test_silver_preserves_the_bronze_evaluation_label`](../tests/test_silver.py#L216).
- **Correction proposée.** Ajouter `evaluation_label` à la projection et au schéma Silver. Vérifier les lecteurs et les écritures, préparer le rattrapage depuis Bronze et vérifier les valeurs historiques. Rejouer l'indépendance du nettoyage, le DAG et un calcul de précision et rappel sur vérité terrain connue.

Ces trois attentes métier sont encodées par des `xfail(strict=True)` limités à leurs sorties reproduites. Une correction future qui satisfait un de ces tests déclenche un XPASS strict, ce qui rend explicite le retrait du marqueur associé.

## 13. Observations complémentaires et risque hérité

- Silver accepte une chaîne vide comme `transaction_id`. Le parseur streaming normal exige un identifiant non vide avant l'entrée en Bronze. Clarifier la politique pour les autres producteurs de Bronze avant d'élargir le filtre.
- Latitude et longitude nulles sont acceptées par Silver. Les bornes valides sont inclusives. Impossible Travel requiert des coordonnées présentes pour les deux transactions.
- `dropDuplicates(["transaction_id"])` conserve une seule ligne. En présence de deux lignes valides différentes, aucun critère de sélection n'est défini. Une éventuelle politique doit préciser la priorité, par exemple à partir de `ingestion_timestamp`, et prévoir un départage stable.
- Les fenêtres fixes sont alignées en temps événementiel. Les tests batch caractérisent les frontières temporelles sur les événements fournis. Les délais de clôture, la gestion des événements tardifs et le coût de l'état relèvent du mode streaming.
- **Risque hérité.** `infra/.env` est suivi depuis `563b57f` et contient quatre variables sensibles renseignées. Le décompte élargi inclut la clé Fernet. La règle `.env` de `.gitignore` couvre les fichiers non suivis et n'enlève pas ce fichier de l'historique. Coordonner avec Saber la rotation des valeurs réellement utilisées et décider de leur gestion future. Aucune valeur sensible n'est reproduite ici.

L'audit des sept commits M02 à M08 couvre 15 fichiers (+1 739 / −87 lignes), auxquels s'ajoute ce guide M09. Les règles et la configuration Spark, les DAGs Airflow, Docker Compose, Cassandra, les schémas Iceberg, la watchlist, le README et `infra/.env` correspondent à la base. Le contrôle des ajouts dans chaque commit n'a identifié aucune affectation sensible renseignée, signature de token ou de clé privée, ni URI avec identifiants. Aucun binaire ou cache n'a été ajouté. Le plus grand blob modifié avant ce guide mesure 13 469 octets. Ce contrôle est borné aux fichiers et motifs examinés.

## 14. Limites des tests locaux

Les tests utilisent des données synthétiques et vérifient les transformations Spark batch, le constructeur Kafka sans broker, un Producer simulé et une horloge simulée. Le résultat de trois événements au maximum par carte est calculé sur des fenêtres de **positions** correspondant à 60 secondes à la cadence théorique. Le débit Kafka, la livraison et la latence de bout en bout, l'état streaming, les checkpoints, les partitions Iceberg, les `MERGE` et les effets du DAG relèvent de la validation d'intégration.

## 15. Checklist d'intégration avec Saber — à réaliser

- [ ] Construire réellement l'image Docker du Producer et vérifier l'import du client dans l'image.
- [ ] Vérifier la connexion aux trois brokers, mesurer le débit réel et contrôler la cible de **20 transactions/s**.
- [ ] Confirmer la livraison Kafka, contrôler l'ordre par carte et la répartition entre partitions.
- [ ] Vérifier les alertes Kafka et mesurer la latence de détection sur les scénarios synthétiques.
- [ ] Tester les watermarks, les événements tardifs et les frontières de fenêtre en streaming.
- [ ] Vérifier les checkpoints, la reprise après interruption et les éventuels doublons.
- [ ] Contrôler les écritures et la déduplication Bronze, puis le stockage des dernières transactions dans Cassandra.
- [ ] Contrôler les écritures, schémas et partitions Iceberg Silver et Gold.
- [ ] Rejouer le DAG Airflow pour en vérifier l'idempotence.
- [ ] Calculer la précision et le rappel sur une vérité terrain connue.
- [ ] Rejouer les validations ciblées et complètes après correction approuvée de PT-01, PT-02 et PT-03.

## 16. Historique des commits

| Étape | Commit | Objet |
|---|---|---|
| M02 | `5e47f8af600bd08f34c9e2d701070fd188f56d25` | Génération réaliste et cadence du trafic. |
| M03 | `ee127e82ef85a30a3045270bc5cabe500e1c7ae7` | Client Confluent idempotent et remontée des erreurs. |
| M04 | `390e95591750fe2bcc3a2b81407d079844be07ef` | Tests permanents du générateur et du Producer Kafka. |
| M05 | `0d1ee8018595074bda1797fcd351cf11bdac0b50` | Environnement Spark local et smoke tests. |
| M06 | `961b67d01464011fca726a1109d674777de4ab2b` | Tests des quatre règles et deux défauts de frontière. |
| M07 | `bf68bf557653b6f373091da828cf3d5894a14d6f` | Contrat des alertes et indépendance du label. |
| M08 | `7851d0c3d3cb20e466473ba155be4d8427bd429d` | Extraction et tests Silver, défaut de conservation du label. |
| M09 | `docs: document producer upgrades and Spark test validation` | Audit, validation finale et documentation. |

## 17. Transmission et recommandations

Présenter à Saber `producer-and-tests` à partir de `563b57f`, le bilan de 95 tests et les trois écarts identifiés. Valider conjointement la checklist d'intégration et l'ordre des corrections. La rotation des valeurs sensibles et la gestion future de `infra/.env` méritent une décision séparée avec Saber. Un lien vers ce guide depuis le README peut être proposé lors de la revue.

## 18. Déclaration d'utilisation de l'IA

ChatGPT et Codex ont assisté l'analyse du dépôt, la préparation et l'implémentation des changements, l'écriture des tests, l'interprétation des résultats et la rédaction de ce guide. Les nombres et durées de tests proviennent des exécutions locales de pytest. Les corrections futures et la checklist d'intégration sont des propositions. Inass a indiqué avoir relancé la suite Producer en M04, avec 34 réussites en 0,64 s.
