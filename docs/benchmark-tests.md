# PayTanja · Démarrage et validation du benchmark

Procédure Bash pour Saber, depuis la racine du dépôt. L08 a préparé la configuration. La construction, le démarrage, les tests et les mesures sont à exécuter sur ta machine. Le rejeu de mesure et le protocole statistique sont prévus en L09.

## Préparer une nouvelle campagne

Utiliser Docker Compose v2 ou ultérieur avec les commandes configurées ci-dessous. Chaque campagne utilise un nouveau nom de projet et un nouveau répertoire local. Pour des campagnes concurrentes, attribuer des ports hôte différents. Stocker les fichiers de campagne hors du dépôt, sur le disque local de la machine.

```bash
run_id=bench-saber-001
campaign="$HOME/paytanja-campaigns/$run_id"
(
  set -euo pipefail
  umask 077
  mkdir -p -- "$campaign"
  test ! -e "$campaign/compose.env" && test ! -e "$campaign/risky_merchants.json" || exit 1
  install -m 0444 schemas/risky_merchants.json "$campaign/risky_merchants.json"
  python - "$run_id" "$campaign" <<'PY'
import base64
from hashlib import sha256
from pathlib import Path
import re
import secrets
import sys
from uuid import uuid4

run_id, directory = sys.argv[1:]
if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run_id):
    raise SystemExit("Invalid benchmark run ID")
root = Path(directory).resolve(strict=True)
values = {
    "COMPOSE_PROJECT_NAME": f"paytanja-benchmark-{run_id}",
    "BENCHMARK_RUN_ID": run_id,
    "BENCHMARK_CAMPAIGN_DIR": "'" + str(root).replace("'", "\\'") + "'",
    "BENCHMARK_WATCHLIST_SHA256": sha256((root / "risky_merchants.json").read_bytes()).hexdigest(),
    "BENCHMARK_KAFKA_CLUSTER_ID": base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("="),
    "BENCHMARK_GRAFANA_ADMIN_PASSWORD": secrets.token_hex(24),
}
template = Path("infra/benchmark/.env.example").read_text(encoding="utf-8")
with (root / "compose.env").open("x", encoding="utf-8") as output:
    for line in template.splitlines():
        key, _, _ = line.partition("=")
        output.write(f"{key}={values[key]}\n" if key in values else f"{line}\n")
PY
)
dc() { docker compose --env-file "$campaign/compose.env" -f infra/docker-compose.benchmark.yaml "$@"; }
all_profiles() { dc --profile spark --profile flink --profile observability "$@"; }
kafka_cli() {
  dc exec -T -e 'KAFKA_HEAP_OPTS=-Xms64m -Xmx192m' kafka \
    "/opt/kafka/bin/$1.sh" --bootstrap-server kafka:9092 "${@:2}"
}
all_profiles config --quiet
dc --profile flink --profile flink-submit config --quiet
```

Le fichier local contient le mot de passe Grafana et reste privé. Les deux moteurs montent le même fichier en lecture seule et vérifient le même SHA-256. Conserver la configuration, le nom du projet et l'identifiant Kafka KRaft au redémarrage. Le modèle [.env.example](../infra/benchmark/.env.example) indique les valeurs ajustables. Pour la parité L07, réserver une campagne et régler les offsets comme décrit plus bas avant le premier démarrage.

## Construire les images et démarrer le socle

```bash
docker compose version
all_profiles build spark-benchmark flink-jobmanager latency-monitor
dc up -d --wait kafka
dc up -d kafka-init
dc wait kafka-init
dc logs kafka-init
kafka_cli kafka-topics --describe
dc up -d --wait latency-monitor
dc logs --tail 80 latency-monitor
```

Kafka est un broker unique en mode KRaft. Chaque topic a six partitions, une seule réplique et un ISR minimal de un. Les logs sont append-only, avec politique de rétention `delete`, sans compaction. Le script d'initialisation échoue si un topic existant ne correspond pas à ce contrat. La disponibilité du broker est vérifiée par une requête Kafka réelle. Cette topologie de test simplifie l'expérience par rapport au cluster métier à trois brokers et trois répliques.

Le build Spark utilise l'image Java 17 et Python pour résoudre le package Maven `spark-sql-kafka-0-10_2.13:4.1.2` et ses dépendances, puis conserve les JAR dans l'image. Le job utilise ces fichiers au lancement. JobManager, TaskManager et client SQL partagent l'image Flink préparée avec Kafka SQL 5.1.0-2.3. Le build du moniteur réutilise son image Python avec confluent-kafka et prometheus-client.

## Choisir un mode et contrôler le démarrage

| Mode | Démarrage après le socle |
|---|---|
| Spark seul | `dc --profile spark up -d --no-build spark-benchmark` |
| Flink seul | `dc --profile flink up -d --no-build flink-taskmanager`, puis `dc --profile flink run --rm flink-sql-submit` |
| Deux moteurs simultanés | Démarrer Flink et soumettre son job, puis démarrer Spark avec les mêmes paramètres de campagne. |
| Observabilité | `dc --profile observability up -d prometheus grafana`, combinable avec les autres modes. |

Le profil `flink-submit` est réservé à la tâche ponctuelle. Les démarrages usuels du profil `flink` ne soumettent aucun job. Le lanceur attend des slots libres, verrouille la soumission du run dans le volume partagé et refuse un job homonyme encore actif. Si la soumission échoue après avoir atteint le JobManager, consulter son API avant toute relance.

```bash
all_profiles ps -a
all_profiles logs --tail 100 kafka kafka-init latency-monitor
dc --profile spark logs --tail 100 spark-benchmark
dc --profile flink logs --tail 100 flink-jobmanager flink-taskmanager
dc --profile flink exec -T flink-jobmanager curl -fsS http://127.0.0.1:8081/overview
dc --profile flink exec -T flink-jobmanager curl -fsS http://127.0.0.1:8081/jobs/overview
kafka_cli kafka-consumer-groups --list
kafka_cli kafka-consumer-groups --describe --group "paytanja-latency-monitor-$run_id" --members --verbose
kafka_cli kafka-consumer-groups --describe --group "paytanja-flink-benchmark-$run_id" --members --verbose
docker stats --no-stream $(all_profiles ps -q)
```

Les commandes Kafka montrent les groupes qui apparaissent côté broker. Spark génère un identifiant à partir de son préfixe et peut affecter les partitions via son connecteur sans groupe observable dans la CLI. Le JobManager disponible, deux slots libres, une soumission réussie et un job `RUNNING` sont quatre états distincts. Pour le moniteur, rechercher `Assigned 12 Kafka partitions` avec les topics par défaut. Pour Spark, vérifier que la requête streaming reste active et observer sa progression. Ces signaux ne prouvent pas à eux seuls que tout le trajet des événements est prêt.

Avant une campagne de mesure, émettre manuellement une sonde warm-up sur chacune des six partitions et vérifier une alerte de chaque moteur actif dans les exports du moniteur. La commande suivante utilise les topics et la watchlist de référence. Si la source a été personnalisée, transmettre son nom au lieu de `transactions`. Employer l'environnement Python de test installé plus bas.

```bash
probe="readiness-$(date +%s)-$$"
python - "$(dc port kafka 29092)" "$run_id" "$probe" transactions "$campaign/risky_merchants.json" <<'PY'
from datetime import UTC, datetime
import json
from pathlib import Path
import sys

from confluent_kafka import Producer

bootstrap, run_id, probe, topic, path = sys.argv[1:]
merchant = json.loads(Path(path).read_text(encoding="utf-8"))[0]["merchant_id"]
producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
errors = []

def delivery(error, _message):
    if error is not None:
        errors.append(str(error))

for partition in range(6):
    now = datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    card_id = f"readiness-card-{partition}"
    event = {
        "transaction_id": f"{probe}-{partition}", "card_id": card_id, "merchant_id": merchant,
        "amount": 1, "currency": "TND", "city": "Tunis", "latitude": 36.8, "longitude": 10.2,
        "event_timestamp": now, "sent_at": now, "fraude_injectee": False,
        "phase": "warmup", "run_id": run_id,
    }
    producer.produce(topic, key=card_id, value=json.dumps(event), partition=partition, on_delivery=delivery)
if producer.flush(20) or errors:
    raise SystemExit(f"Kafka did not confirm the readiness probes: {errors}")
PY
```

Une fois les exports copiés, rechercher `grep -F "$probe" "$export_dir/measurements.csv"`. Attendre six lignes `warmup` pour chaque moteur actif. Si elles manquent, diagnostiquer l'affectation ou les logs, puis utiliser un nouvel identifiant de sonde. Le rejeu de mesure ne démarre pas automatiquement.

## Consulter l'observabilité et exporter

```bash
curl -fsS "http://$(dc --profile observability port prometheus 9090)/-/ready"
curl -fsS "http://$(dc --profile observability port grafana 3000)/api/health"
dc --profile observability run --rm --no-deps --entrypoint /bin/promtool prometheus \
  check config /etc/prometheus/prometheus.yml
dc exec -T latency-monitor python -c \
  'from urllib.request import urlopen; import sys; sys.stdout.buffer.write(urlopen("http://127.0.0.1:8000/metrics").read())' \
  | promtool check metrics

sqlite_name="${BENCHMARK_SQLITE_FILENAME:-latency.sqlite}"
export_dir="${BENCHMARK_EXPORT_HOST_DIR:-$campaign/exports}"
mkdir -p -- "$export_dir"
dc run --rm --no-deps latency-monitor export --database "/var/lib/paytanja/$sqlite_name" \
  --csv /exports/measurements.csv --anomalies-csv /exports/anomalies.csv --counts-csv /exports/counts.csv
dc cp latency-monitor:/exports/. "$export_dir/"
```

Pour personnaliser le fichier SQLite, utiliser un nom de fichier simple dans le volume de données. Si le nom SQLite ou le dossier hôte diffère des valeurs par défaut, définir les mêmes variables dans le terminal pour les commandes d'export. Les ports par défaut sont Kafka `127.0.0.1:29092`, Prometheus `127.0.0.1:19090` et Grafana `127.0.0.1:13000`. Le moniteur expose `latency-monitor:8000/metrics` uniquement au réseau Compose. Grafana utilise la datasource `paytanja-benchmark-prometheus` sur `http://prometheus:9090`. Vérifier le tableau de bord et les requêtes dans Query Inspector sur une campagne vide puis alimentée. Le test textuel L07 ne valide pas la sémantique PromQL. Le tableau de bord métier garde son propre provisionnement.

## Arrêt et reprise avec les mêmes données

Mettre en pause les publications. Avant l'arrêt de Flink, relever le `jid` via `/jobs/overview` et demander un savepoint sans `--drain`. Conserver l'URI renvoyée. Vérifier l'export final puis arrêter les conteneurs de la campagne.

```bash
read -r -p 'ID du job Flink actif : ' flink_job_id
dc --profile flink run --rm --no-deps -T flink-sql-submit \
  /opt/flink/bin/flink stop -m flink-jobmanager:8081 --savepointPath "file:///opt/flink/checkpoints/flink-benchmark/run-$run_id/savepoints" "$flink_job_id"
all_profiles stop
```

Pour reprendre, réutiliser le même fichier `compose.env` et redéfinir la fonction `dc` si le terminal a changé. Reprendre uniquement le mode initial de cette campagne. Le broker, les offsets du moniteur, sa base SQLite avec WAL et les checkpoints Spark demeurent dans les mêmes volumes. Spark reprend automatiquement son checkpoint. Si le job Flink est toujours actif, le consulter directement. S'il est arrêté, indiquer l'URI du savepoint ou d'un checkpoint externe du même run. Une session Flink recréée sans cette URI ne reprend pas automatiquement l'ancien état.

```bash
dc up -d --wait kafka
dc up -d --wait latency-monitor
# Pour Spark
dc --profile spark up -d --no-build spark-benchmark
# Pour Flink arrêté
dc --profile flink up -d --no-build flink-taskmanager
read -r -p 'URI file: du savepoint ou checkpoint du même run : ' restore_uri
dc --profile flink run --rm -e "BENCHMARK_FLINK_RESTORE_FROM=$restore_uri" flink-sql-submit
# Si l'observabilité faisait partie de la campagne
dc --profile observability up -d prometheus grafana
```

Les noms de volumes sont préfixés par le projet. Kafka, les deux répertoires de checkpoints, SQLite, les exports, le TSDB Prometheus et les données Grafana ont chacun leur volume. Les répertoires écrits par le moniteur et Flink sont préparés dans leurs images pour l'UID 10001 et l'utilisateur `flink`. Les montages de watchlist et de configuration sont en lecture seule. Garder SQLite et le stockage de checkpoints sur un disque Docker local afin de conserver les garanties du WAL et des écritures atomiques.

## Enveloppe de ressources par défaut

| Service | CPU logiques | Limite MiB | Paramètre du processus |
|---|---:|---:|---|
| Kafka | 1,5 | 1536 | Heap JVM 768 MiB. La sonde réserve jusqu'à 192 MiB de heap. |
| Kafka init | 0,5 | 384 | Tâche temporaire, heap de 192 MiB. |
| Spark | 2 | 2560 | Deux threads et heap driver de 1536 MiB. Le reste couvre JVM et Python. |
| Flink JobManager | 0,5 | 1152 | Processus de 896 MiB. |
| Flink TaskManager | 2 | 1664 | Processus de 1408 MiB et deux slots. |
| Flink SQL | 1 | 1152 | Tâche temporaire, heap de 512 MiB. |
| Latency Monitor | 0,5 | 256 | Python, client Kafka et SQLite. |
| Prometheus | 0,5 | 384 | TSDB dédiée. |
| Grafana | 0,5 | 384 | Instance et données dédiées. |

Socle Kafka et moniteur compris, Spark seul totalise 4 CPU et 4352 MiB. Flink seul totalise 4,5 CPU et 4608 MiB. Le mode simultané totalise 6,5 CPU et 7168 MiB. L'observabilité ajoute 1 CPU et 768 MiB. Pendant une soumission SQL avec le reste des services actifs, le plafond atteint 8,5 CPU et 9088 MiB. Docker, le système hôte, les builds et les caches disque peuvent demander des ressources supplémentaires. Mesurer l'usage réel sur la machine de Saber. Les essais simultanés partagent Kafka et les ressources de la machine, tandis que les essais séquentiels doivent utiliser des campagnes distinctes avec les mêmes réglages d'entrée. Conserver le mode dans le rapport.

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

## Parité L07 sur les moteurs réels

Préparer une campagne dédiée avec les trois noms de topics par défaut. Définir `BENCHMARK_STARTING_OFFSETS=earliest` dans son `compose.env` avant de créer le premier checkpoint Spark ou Flink. Démarrer les deux moteurs selon les commandes ci-dessus. Les horodatages du jeu sont des valeurs synthétiques fixes. Les alertes de cette campagne sont réservées à la parité.

```bash
RUN_INTEGRATION=1 PAYTANJA_PARITY_BOOTSTRAP="$(dc port kafka 29092)" \
  PAYTANJA_PARITY_RUN_ID="$run_id" \
  python -m pytest tests/test_benchmark_flink_sql.py -m integration --junitxml="$campaign/l07-parity-junit.xml"
```

Le test vérifie d'abord une sonde, puis attend les alertes du jeu commun. Les plafonds d'attente sont réglables par `PAYTANJA_PARITY_TIMEOUT_S` et `PAYTANJA_PARITY_DRAIN_S` (120 s et 15 s par défaut).

Chaque moteur est comparé aux sorties attendues de [la fixture commune](../tests/fixtures/risky-merchant-parity.json). Le test contrôle les clés Kafka, le score, les métadonnées, les alertes manquantes ou inattendues, les doublons et la concordance entre moteurs. Les trois cas `compatibility` sont à rejouer séparément, un par un avec un nouvel identifiant de campagne. Le test Spark local établit l'attente à vérifier en mode ANSI. Pour Flink, contrôler l'absence d'alerte et vérifier que le job traite toujours une transaction valide après chaque cas.

Pour valider la reprise réelle prévue en L07, conserver la base SQLite et le groupe Kafka, simuler une coupure entre écriture et acquittement, puis vérifier les offsets, les positions expirées et l'identité des exports répétés. Vérifier aussi que Prometheus indique `up = 1` et que `paytanja_benchmark_collector_up` suit la santé de SQLite. Comparer `+Inf`, `_count` et les dépassements stricts de 5 s avec des horodatages contrôlés.
