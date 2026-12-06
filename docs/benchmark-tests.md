# Validation L07 du benchmark PayTanja

Commandes pour Saber, depuis la racine du dépôt, dans un environnement virtuel actif. Les exemples de parité utilisent Bash. L07 a préparé les tests et vérifié les fichiers statiquement. Toutes les validations à l'exécution restent à faire.

## Tests unitaires, fonctionnels et de configuration

Pour Spark local, utiliser Python 3.12 avec un JDK 17 ou 21 et définir `JAVA_HOME`. La [configuration Spark locale sous Windows](local-spark-tests.md) détaille le chemin du JDK et celui de l'interpréteur PySpark. Le reste de la suite préparée utilise des mocks Kafka, SQLite dans des répertoires temporaires et la lecture des fichiers de configuration.

```sh
python -m pip install -r requirements-test.txt
python -m pytest tests/test_generator.py tests/test_kafka_producer.py
python -m pytest tests/test_benchmark_watchlist.py
python -m pytest tests/test_benchmark_spark.py
python -m pytest tests/test_benchmark_flink_sql.py -m "not integration"
python -m pytest tests/test_latency_monitor.py
python -m pytest tests/test_benchmark_metrics.py
python -m pytest tests/test_benchmark_grafana.py
python -m pytest -m "not integration" --junitxml=l07-junit.xml
```

`test_latency_monitor.py` couvre la validation unitaire du message et les scénarios fonctionnels SQLite avec Kafka simulé. Pour ne lancer que la validation de messages et de latence, utiliser `python -m pytest tests/test_latency_monitor.py -k 'observe or latency'`. Les tests Spark locaux portent le préfixe `test_local_spark_`, ce qui permet également de lancer les seuls tests Spark simulés avec `-k 'not local_spark'`. La suite de non-régression inclut les trois `xfail` stricts historiques. Relever leurs statuts dans le rapport JUnit.

## Parité sur Kafka, Spark et Flink réels

Préparer un broker Kafka isolé accessible par les deux moteurs et les tests. Utiliser Spark 4.1.2 avec le connecteur Kafka Scala 2.13 et une session Flink 2.3.1 prête, avec Java 17, les formats JSON et RAW et le JAR Kafka SQL 5.1.0-2.3 de [la configuration Flink](../infra/flink/Dockerfile) dans le classpath du cluster. Le répertoire de checkpoints Flink doit être inscriptible et partagé entre le JobManager et les TaskManagers. Les instructions propres au futur Compose seront finalisées en L08/L09.

Créer les topics sur le broker de test. Réutiliser exactement les mêmes variables dans les trois terminaux. Choisir un identifiant inédit à chaque lancement. Le répertoire `/tmp/paytanja-parity-001` est un exemple pour une session locale.

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export PAYTANJA_PARITY_RUN_ID=parity-saber-001
export PARITY_DIR=/tmp/paytanja-parity-001
mkdir -p "$PARITY_DIR"
cp schemas/risky_merchants.json "$PARITY_DIR/risky_merchants.json"
export WATCHLIST_SHA256="$(sha256sum "$PARITY_DIR/risky_merchants.json" | cut -d ' ' -f 1)"

for topic in transactions alerts-spark-benchmark alerts-flink-benchmark; do
  kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1
done
```

Démarrer Spark dans le premier terminal. Les offsets `earliest` et le même `run_id` côté moteurs évitent que la première sonde arrive avant leur abonnement.

```bash
export PYTHONPATH="$PWD"
spark-submit --master 'local[2]' --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2 \
  streaming/benchmark.py --bootstrap-servers "$KAFKA_BOOTSTRAP_SERVERS" \
  --starting-offsets earliest --run-id "$PAYTANJA_PARITY_RUN_ID" --checkpoint-dir "$PARITY_DIR" \
  --watchlist "$PARITY_DIR/risky_merchants.json" --watchlist-sha256 "$WATCHLIST_SHA256"
```

Soumettre le job Flink en utilisant la session déjà active dans le deuxième terminal. Le client s'attend à trouver `$FLINK_HOME/bin/sql-client.sh`.

```bash
python -m benchmark.flink_sql --bootstrap-servers "$KAFKA_BOOTSTRAP_SERVERS" \
  --run-id "$PAYTANJA_PARITY_RUN_ID" --starting-offsets earliest \
  --checkpoint-dir "file://$PARITY_DIR" --jobmanager localhost \
  --watchlist "$PARITY_DIR/risky_merchants.json" --watchlist-sha256 "$WATCHLIST_SHA256"
```

Dans le troisième terminal, exécuter le test avec une campagne réservée à la parité. Les `sent_at` du jeu sont des valeurs synthétiques fixes. Les alertes de cette campagne ne servent pas à calculer des latences. Sans modification des variables, le test attend jusqu'à 120 s après l'envoi pour observer les résultats et exige une fenêtre de 15 s pour détecter les doublons tardifs. Les valeurs sont réglables par `PAYTANJA_PARITY_TIMEOUT_S` et `PAYTANJA_PARITY_DRAIN_S`.

```bash
RUN_INTEGRATION=1 PAYTANJA_PARITY_BOOTSTRAP="$KAFKA_BOOTSTRAP_SERVERS" \
  python -m pytest tests/test_benchmark_flink_sql.py -m integration --junitxml=l07-parity-junit.xml
```

Chaque moteur est comparé aux sorties attendues de [la fixture commune](../tests/fixtures/risky-merchant-parity.json). Le test contrôle les clés Kafka, le score, les métadonnées, les alertes manquantes ou inattendues, les doublons et la concordance entre moteurs. Les trois cas `compatibility` sont à rejouer séparément, un par un avec un nouvel identifiant de campagne. Le test Spark local établit l'attente à vérifier en mode ANSI. Pour Flink, contrôler l'absence d'alerte et vérifier que le job traite toujours une transaction valide après chaque cas.

## Prometheus, Grafana et reprise réelle

Avec les outils de la version Prometheus retenue et un endpoint de test du moniteur accessible, Saber peut contrôler la configuration et l'exposition des métriques.

```bash
promtool check config infra/prometheus/prometheus.yaml
export MONITOR_METRICS_URL=http://localhost:8000/metrics
curl --fail --silent --show-error "$MONITOR_METRICS_URL" | promtool check metrics
```

- Dans Prometheus, vérifier que le job `paytanja-latency-monitor` scrute `latency-monitor:8000` toutes les 5 s et que `up` et `paytanja_benchmark_collector_up` valent 1 quand le moniteur répond et peut lire SQLite. Vérifier sur des alertes à horodatage contrôlé la cohérence entre `+Inf`, `_count` et les dépassements stricts de 5 s.
- Dans Grafana, vérifier le provisionnement de la datasource et du tableau de bord. Utiliser Query Inspector pour vérifier les requêtes P50/P95, moyenne, maximum, dépassement et débit, sur campagne vide puis alimentée. Contrôler les panneaux cumulés et glissants ainsi que le tableau de bord Kafka métier. Les assertions textuelles de L07 ne valident pas la sémantique PromQL.
- Avec le broker réel, conserver la base SQLite et le groupe au redémarrage. Contrôler la reprise après rupture de l'acquittement Kafka, les offsets, l'expiration selon la rétention, et l'export identique sur plusieurs exécutions. Les mocks couvrent l'ordre des opérations localement. Les garanties de consommation et les opérations réseau restent à confirmer sur le broker réel.
