# PayTanja · Benchmark de latence Spark et Flink SQL

**État de la livraison** · Développement et audit statique terminés. Les tests, la validation d'intégration et les mesures restent à exécuter sur la machine de Saber. Le [guide de validation](benchmark-tests.md) regroupe les commandes, les diagnostics et la checklist.

## Objectif

Le bonus PayTanja consiste à réimplémenter une règle de détection en Flink SQL et à comparer sa latence de bout en bout avec Spark Structured Streaming. La règle **Risky Merchant** se décide immédiatement, transaction par transaction, par appartenance du commerçant à une watchlist. Cette décision ne dépend ni d'une fenêtre temporelle ni de moyennes historiques dans Iceberg Gold. Les deux moteurs peuvent donc traiter le même dataset avec la même vérité terrain. Le benchmark s'exécute dans un projet Compose indépendant. Le pipeline Spark métier continue de gérer ses quatre règles et ses propres sinks. [Plan initial de comparaison](latency-comparison-plan.md)

## Architecture

```mermaid
flowchart LR
    P["Producer instrumenté ou rejeu contrôlé"] --> T["Kafka · transactions"]
    W["Watchlist figée · SHA-256"] --> S["Spark Structured Streaming"]
    W --> F["Flink SQL"]
    T --> S
    T --> F
    S --> AS["Kafka · alerts-spark-benchmark"]
    F --> AF["Kafka · alerts-flink-benchmark"]
    AS --> M["Latency Monitor"]
    AF --> M
    M --> DB[("SQLite · WAL")]
    DB --> X["Collecteur /metrics"]
    X --> PR["Prometheus"]
    PR --> G["Dashboard Grafana"]
    DB --> R["Rapports expérimentaux"]
    I["Manifeste, vérité terrain et confirmations Kafka"] --> R
```

Le topic d'entrée utilise normalement la clé Kafka `card_id`. Les sondes de readiness ciblent chacune une partition d'entrée explicitement. Chaque moteur écrit dans son propre topic avec `transaction_id` comme clé, conservé aussi dans le JSON. Les groupes Spark, Flink et moniteur ont des préfixes dédiés et un identifiant de run. Spark génère son identifiant de groupe effectif à partir du préfixe. En mode simultané, les deux moteurs lisent le même flux de transactions publié une seule fois.

## Instrumentation

| Champ | Rôle |
|---|---|
| `event_timestamp` | Date métier. Le dataset figé la génère de façon déterministe. Le champ participe à la validation de la transaction. |
| `sent_at` | Date UTC capturée juste avant la sérialisation pour la première soumission Kafka. Six décimales suivies de `Z`. Le timestamp et les octets restent identiques lors d'un `BufferError`. Le rejeu le renouvelle à chaque campagne. |
| `received_at` | Date UTC capturée par le moniteur après le retour de `poll()` sur le topic d'alertes. |

**Latence de bout en bout = `received_at − sent_at`**, conservée en microsecondes entières. Elle couvre le temps avant l'envoi réussi, Kafka, le traitement du moteur, la publication de l'alerte et son arrivée au moniteur. Une valeur vide, mal formée, dépourvue de fuseau ou donnant une durée négative produit une anomalie. Une alerte dont l'identité est conservée peut compter dans la couverture sans fournir une mesure valide. Le dépassement correspond strictement à `latency_us > 5_000_000`. Une mesure égale à cinq secondes reste dans le seuil. `sent_at` est facultatif dans le schéma d'entrée, ce qui permet de lire les anciennes transactions métier. [Schéma des transactions](../schemas/transaction.json) · [Schéma des alertes benchmark](../schemas/benchmark_alert.json)

## Parité Spark/Flink

Les moteurs sélectionnent uniquement les transactions dont le `run_id` texte correspond à la campagne, normalisent les champs canoniques et les alias historiques, valident les transactions puis testent l'appartenance du `merchant_id` à la même watchlist. Les copies montées proviennent du même fichier et sont vérifiées par le même SHA-256. Le score attendu est **0,7** et la règle est `risky_merchant`. Aucun des labels `fraude_injectee`, `fraud_injected` et `evaluation_label` ne décide d'une alerte. L'alerte de benchmark contient `transaction_id`, `run_id`, `phase`, `sent_at`, `engine`, `rule` et `fraud_score`. Les phases prises en charge sont `warmup` et `measure`. Une phase absente ou invalide devient `null` pour que le moniteur puisse la signaler.

La fixture L07 décrit **29 cas communs et 15 alertes attendues par moteur**. Cette vérité terrain a été définie indépendamment des sorties des moteurs. Elle couvre l'appartenance à la watchlist, les montants, les coordonnées, les alias, les phases, des dates valides et les métadonnées manquantes ou incorrectes. Trois cas restent dans le jeu de compatibilité.

| Cas | Attente Spark en mode ANSI | Attente Flink |
|---|---|---|
| Date impossible | Erreur de conversion | Pas d'alerte avec le contrôle de date et `TRY_CAST` |
| Montant texte invalide | Erreur de conversion | Pas d'alerte avec `TRY_CAST` |
| Date seule | Date acceptée à minuit | Pas d'alerte avec le format temporel explicite |

Les conversions atypiques, les formats permissifs et les valeurs non finies sont hors périmètre du dataset de performance. Les attentes de parité, la soumission SQL et les résultats sur Kafka réel restent à vérifier. [Fixture de parité](../tests/fixtures/risky-merchant-parity.json) · [Intégration Kafka Spark](https://spark.apache.org/docs/4.1.2/streaming/structured-streaming-kafka-integration.html) · [SQL Client Flink](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/interfaces/sql-client/)

## Persistance et fiabilité

Le moniteur garde une base SQLite par run, en mode WAL sur stockage local. Une transaction SQLite écrit le message et ses anomalies et avance l'offset local. Le moniteur confirme ensuite l'offset à Kafka avec un commit synchrone. Si l'écriture échoue, l'offset n'est pas confirmé. Au redémarrage, il rapproche les positions de Kafka du registre local et refuse un saut d'offset ou une position requise expirée.

La même position Kafka reconsommée est une **relecture**. Un autre offset avec la même identité logique `(engine, rule, transaction_id)` est un **doublon**. SQLite conserve la première mesure valide et signale les métadonnées contradictoires. Un doublon peut fournir la première mesure valide après une première occurrence invalide. Les sinks Kafka peuvent livrer au moins une fois et une interruption peut laisser une confirmation ambiguë. La déduplication du moniteur concerne son registre et ses statistiques. Cette architecture ne fournit pas de garantie exactly-once de bout en bout.

Spark reprend depuis son checkpoint persistant. Flink requiert un checkpoint ou un savepoint du même run lorsqu'il faut soumettre à nouveau le job. Le rejeu empêche une seconde publication sous le même identifiant après le début d'un essai. Une reprise technique sert à restaurer les services et à analyser le journal existant. Une nouvelle publication utilise une nouvelle campagne.

## Observabilité

Le collecteur lit un instantané de SQLite à chaque scrape et peut reconstruire ses compteurs persistants au redémarrage. L'histogramme porte sur les premières mesures valides de la phase `measure`. Les buckets cumulatifs en secondes sont **0,1, 0,25, 0,5, 1, 2, 3, 5, 10, 20, 30, 60 et +Inf**. Les mesures, le comptage strict des dépassements, le maximum exact du run et les compteurs d'exploitation utilisent les labels bornés `engine` et `rule`. Les identifiants de transaction, de carte et de run ne sont pas des labels. Les messages non attribués et d'autres runs sont comptés à part.

Prometheus scrute `latency-monitor:8000/metrics` toutes les cinq secondes, avec un timeout de trois secondes. `collector_up` indique si le collecteur lit correctement SQLite et `collection_errors_total` compte ses erreurs depuis son démarrage. Le TSDB est propre à la campagne pour éviter de mêler des séries sans label de run. Le dashboard `paytanja-latency-comparison` utilise la datasource `paytanja-benchmark-prometheus`. Il affiche des P50/P95 estimés avec l'histogramme, ainsi que les moyennes, maximums, dépassements, débits, doublons et relectures. Les panneaux de campagne et les fenêtres glissantes répondent à des questions différentes. [Configuration Prometheus](../infra/prometheus/prometheus.yaml) · [Tableau de bord](../infra/grafana/benchmark/latency-comparison.json)

## Infrastructure

| Image de base | Version | Digest SHA-256 |
|---|---|---|
| Apache Kafka | `3.9.0` | `fbc7d7c428e3755cf36518d4976596002477e4c052d1f80b5b9eafd06d0fff2f` |
| Apache Spark | `4.1.2-scala2.13-java17-python3-ubuntu` | `7f44fcdd38baa7bb6fdf97f84bc12d282655d8258001a9f60287a70fb9e5033e` |
| Apache Flink | `2.3.1-scala_2.12-java17` | `77d5d88902b5a8e48442b5ceb9ce6d4118c0f041cfb1cdeac6f447dabb649623` |
| Python moniteur et rejeu | `3.12.16-slim-bookworm` | `44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64` |
| Prometheus | `v3.13.6-distroless` | `87693aa00ec4c4460b9ee0d24ae687a456c6c05a3969a6ef094e5252789fd1e7` |
| Grafana | `11.6.1` | `52c3e20686b860c6dc1f623811565773cf51eefa378817a4896dfc863c3c82c8` |

Spark utilise le connecteur Kafka Scala 2.13 en version `4.1.2`. Flink réutilise le connecteur SQL Kafka `5.1.0-2.3`. Python utilise `confluent-kafka==2.16.2` et `prometheus-client==0.26.0`. Les tests épinglent `pytest==9.2.0` et `pyspark==4.1.2`. [Images et services](../infra/docker-compose.benchmark.yaml) · [Image Spark](../infra/benchmark/Dockerfile.spark) · [Image Flink](../infra/flink/Dockerfile) · [Dépendances de test](../requirements-test.txt)

Le socle lance Kafka, l'initialisation des topics et le moniteur. Les profils `spark` et `flink` activent les moteurs. `flink-submit` et `replay` correspondent à des tâches ponctuelles. `observability` ajoute Prometheus et Grafana. Kafka est accessible dans Docker sur `kafka:9092` et depuis l'hôte sur `127.0.0.1:29092` par défaut. Le contrôleur KRaft `9093`, le moniteur `8000`, l'interface Spark `4040` et le REST Flink `8081` restent sur le réseau de campagne. Prometheus et Grafana utilisent les ports hôte locaux `19090` et `13000`.

Chaque projet contient son propre réseau et sept volumes pour Kafka, les deux checkpoints, SQLite, les exports, Prometheus et Grafana. Les volumes de l'application métier ne sont pas montés. Le broker KRaft du benchmark utilise six partitions par topic, une réplique et un ISR minimal de un. Le cluster métier utilise trois brokers et un facteur de réplication de trois. Les deux déploiements ont donc des coûts et une tolérance aux pannes différents.

| Élément | CPU logiques | Plafond Mio |
|---|---:|---:|
| Kafka | 1,5 | 1 536 |
| Kafka init, ponctuel | 0,5 | 384 |
| Latency Monitor | 0,5 | 256 |
| Spark, deux threads | 2 | 2 560 |
| Flink JobManager | 0,5 | 1 152 |
| Flink TaskManager, deux slots | 2 | 1 664 |
| Soumission SQL, ponctuelle | 1 | 1 152 |
| Prometheus | 0,5 | 384 |
| Grafana | 0,5 | 384 |
| Rejeu, ponctuel | 0,5 | 512 |

Les deux moteurs avec Kafka, le moniteur et l'observabilité totalisent **7,5 CPU et 7 936 Mio** de plafonds. Pendant le rejeu, le total est **8 CPU et 8 448 Mio**. Ces budgets excluent Docker, le système, les builds et les caches. La configuration et les ressources effectives doivent être vérifiées sur la machine de Saber. [Variables Compose](../infra/benchmark/.env.example)

## Protocole expérimental

1. Préparer une campagne isolée avec une seed, une watchlist et un dataset déterministes. Consigner le matériel, la révision du code, les limites de ressources et la synchronisation des horloges.
2. Valider les tests, le passage des sondes sur les six partitions et la parité réelle dans une campagne séparée. Faire ensuite un smoke test court pour vérifier le journal, le drainage et la génération des rapports.
3. Pour le premier protocole nominal, proposer **20 transactions/s**, **60 secondes de warm-up**, **300 secondes de mesure** et **30 secondes de drainage**. Le drainage doit être calibré sur le retard Kafka, la consommation du moniteur et les alertes réellement manquantes. Consigner tout ajustement et appliquer le même réglage aux répétitions comparables. Tester 50 ou 100 transactions/s seulement comme configurations séparées si les ressources le permettent.
4. Réaliser **trois répétitions par configuration**. En simultané, publier une seule fois et faire lire les deux moteurs. En séquentiel, utiliser une campagne neuve par moteur et répétition, les mêmes octets métier et de nouveaux `sent_at`. Comparer les résultats de ces modes séparément.
5. Conserver le manifeste, le journal des confirmations et les exports réels. Relever les débits demandés, soumis et confirmés. Le statut `complete` indique que le rejeu et le drainage ont observé les identités attendues. Vérifier séparément la qualité de détection et la couverture de latence avant d'interpréter le seuil. [Procédure exécutable](benchmark-tests.md)

## Statistiques

Les calculs partent des latences brutes de `measure` pour les confirmations de la campagne. Les sondes et le warm-up restent hors des statistiques finales. Le journal de confirmations rattache les mesures au bon `sent_at`. Les manquantes ne reçoivent aucune valeur numérique. Pour `n` mesures valides triées, les percentiles utilisent la méthode **nearest-rank**, sans interpolation, avec `rang = ceil(p × n)` et un rang commençant à 1.

| Indicateur | Calcul |
|---|---|
| Minimum et maximum | Première et dernière latence triée, en µs |
| P50 et P95 | Valeur de rang `ceil(0,50 × n)` ou `ceil(0,95 × n)` |
| Moyenne | Somme des latences entières divisée par `n` |
| Dépassement | Nombre de mesures strictement au-dessus de `5_000_000 µs`, puis `100 × nombre / n` |
| Couverture et rappel | `100 × alertes attendues reçues / alertes attendues parmi les transactions confirmées` |
| Précision | `100 × alertes attendues reçues / (alertes attendues reçues + alertes inattendues)` |
| Couverture de latence | `100 × alertes attendues avec mesure valable / alertes attendues parmi les transactions confirmées` |
| Différence appariée | `latence Spark − latence Flink` pour chaque transaction attendue ayant deux mesures valides |

En l'absence de dénominateur, le taux est indisponible. Les anomalies de transport et les transactions planifiées sans confirmation sont présentées séparément. La comparaison appariée complète les statistiques individuelles pour que les alertes manquantes restent visibles. Un P95 calculé à partir des données brutes diffère de l'estimation par buckets de Prometheus. La moyenne des P95 par répétition diffère du P95 calculé sur le regroupement des latences brutes. Les rapports affichent et nomment ces deux agrégats.

## Éligibilité expérimentale et seuil

Le statut technique `manifest.status` est conservé. `complete` signifie que le rejeu a confirmé les publications et que le drainage a retrouvé les identités attendues. La **couverture de détection** mesure quelles alertes attendues ont été reçues. La **couverture de latence** exige aussi une première mesure valable de phase `measure` et la correspondance du `sent_at` avec le journal Kafka. Les deux utilisent le nombre d'alertes attendues parmi les transactions confirmées.

Un moteur est expérimentalement éligible si le run est techniquement `complete`, si ce moteur était sélectionné et si au moins une alerte est attendue. Toutes les alertes attendues doivent être reçues et mesurées valablement, sans alerte inattendue ni alerte associée à une transaction non confirmée. Les vérifications utilisent les nombres exacts d'identités. Un doublon tardif déjà écarté reste dans les diagnostics quand une mesure valable de l'alerte attendue existe. Une première mesure persistée dont le `sent_at` diffère du journal peut être inutilisable pour le rapport même si une copie correcte arrive ensuite. Le registre SQLite garde ses règles de déduplication.

Le rapport conserve les statistiques descriptives et les motifs, par exemple `missing_valid_latency`, `sent_at_mismatch`, `unexpected_alerts` ou `unconfirmed_input_alerts`. Avec une couverture partielle ou des anomalies qui rendent la répétition inéligible, le statut du seuil reste non concluant. Le compteur des dépassements réellement observés reste visible. Sans mesure valide, les statistiques de latence sont indisponibles. Un moteur éligible avec au moins une mesure supérieure à cinq secondes est concluant avec des dépassements et reste inclus dans les agrégats.

En simultané, la comparaison principale utilise le même ensemble de répétitions admissibles pour Spark et Flink. Les deux moteurs doivent être éligibles et leurs mesures attendues entièrement appariées. Un appariement partiel garde ses différences descriptives et affiche son nombre d'identités appariées, non appariées et leur proportion. Cet écart décrit le sous-ensemble observé. En séquentiel, seuls les runs éligibles et compatibles par configuration alimentent les agrégats de leur moteur. Les tableaux conservent toutes les répétitions avec leurs motifs. Avec moins de trois répétitions éligibles par moteur, le rapport signale des agrégats provisoires.

Les fichiers JSON et CSV exposent le statut technique, les couvertures, `experimental_eligible`, `comparison_eligible`, les deux listes de motifs, `threshold_conclusive` et `threshold_status`. Les tableaux Markdown présentent les mêmes décisions. Le comparateur recalcule ces critères sur les rapports individuels L09 à partir des champs existants. Régénérer un rapport individuel avec la version L10 pour obtenir les nouveaux champs et le motif précis de divergence de `sent_at`. [Code du rapport](../benchmark/report.py)

## Résultats expérimentaux

**Résultats non disponibles à ce stade : benchmarks non exécutés.**

| Mode / répétition | Moteur | Débit demandé (tx/s) | Débit confirmé (tx/s) | Attendues | Reçues attendues | Manquantes | Inattendues | Couverture (%) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| À renseigner | Spark | — | — | — | — | — | — | — |
| À renseigner | Flink | — | — | — | — | — | — | — |

| Mode / répétition | Moteur | P50 (µs) | P95 (µs) | Moyenne (µs) | Maximum (µs) | Dépassements > 5 s (n / %) | CPU observé | RAM observée |
|---|---|---:|---:|---:|---:|---:|---|---|
| À renseigner | Spark | — | — | — | — | — | — | — |
| À renseigner | Flink | — | — | — | — | — | — | — |

## Limites expérimentales

- **Validation à l'exécution.** La construction des images, les permissions des volumes, la soumission SQL, la parité Kafka réelle, les redémarrages et l'observabilité doivent encore être vérifiés. Les digests et les configurations ont été vérifiés sur leurs métadonnées et fichiers.
- **Ordonnancement et ressources.** Spark traite par micro-batches avec un trigger de trois secondes. Flink utilise un checkpoint toutes les dix secondes et une allocation mémoire distincte. Ces paramètres influencent les distributions. Le mode simultané ajoute de la contention sur le broker, les ressources et le moniteur. Le broker unique ne représente pas les garanties du cluster métier.
- **Mesure.** Le décalage d'horloge entre producteur et moniteur peut déformer la latence. Un seul moniteur lit les deux topics, persiste dans SQLite puis confirme synchronement l'offset Kafka. La charge du moniteur, les écritures WAL et les scrapes influencent potentiellement sa capacité de lecture. Les temps unitaires SQLite et de commit ne sont pas instrumentés par le code L05.
- **Couverture partielle.** Les distributions descriptives des répétitions exclues et les paires incomplètes peuvent subir un biais de sélection si les mesures manquantes se concentrent sur les transactions lentes ou un moteur. Le comptage des répétitions éligibles évite de présenter ce sous-ensemble comme une validation du protocole.
- **Important — configuration effective.** Lire les réglages effectifs du Compose, les quotas et le profil d'observabilité avant chaque essai. Le manifeste enregistre les paramètres préparés. Une variable exportée dans le terminal ou un profil différent peut modifier le déploiement sans modifier ces valeurs. Une évolution pourrait enregistrer et contrôler une vue du Compose résolu limitée aux paramètres non sensibles.
- **Périmètre.** Les différences de parsing sont à contrôler avec le jeu de parité. Les conclusions éventuelles portent sur Risky Merchant, le protocole sélectionné et le débit réellement confirmé.

## Déclaration d'utilisation de l'IA

Des outils d'IA ont assisté la conception, l'implémentation, la préparation des tests et la rédaction de la documentation. Le binôme reste responsable des validations expérimentales, de la vérification des résultats et de leur interprétation.
