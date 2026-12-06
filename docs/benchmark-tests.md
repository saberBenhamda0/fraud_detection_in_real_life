# PayTanja · Démarrage et validation du benchmark

Procédure Bash pour Saber, depuis la racine du dépôt. L08 a préparé la configuration. La construction, le démarrage, les tests et les mesures sont à exécuter sur ta machine. La section L09 prépare le rejeu reproductible et les rapports expérimentaux.

## Campagnes reproductibles L09

Exécuter ces commandes sur la machine de Saber, depuis la racine du dépôt, avec le même interpréteur Python 3.12 pour préparer les répétitions. La commande de préparation crée le dataset, calcule sa vérité terrain, fige la watchlist et écrit leurs empreintes. Les valeurs nominales proposées sont **20 transactions/s, 60 s de warm-up, 300 s de mesure, 30 s de drainage et trois répétitions**. Les durées de publication sont mesurées. Le nombre à publier est calculé au départ en multipliant le débit demandé par la durée nominale de chaque phase.

### Préparer les campagnes et vérifier les empreintes

```bash
campaign_root="$HOME/paytanja-campaigns"
revision="$(git rev-parse HEAD)"
run_id=nominal-01
python -m benchmark.campaign prepare --root "$campaign_root" --run-id "$run_id" \
  --mode simultaneous --repetition 1 --revision "$revision" \
  --seed 42 --rate 20 --warmup-seconds 60 --measure-seconds 300 \
  --risky-fraction 0.10 --drain-seconds 30 --readiness-seconds 90 \
  --watchlist schemas/risky_merchants.json --observability
campaign="$campaign_root/$run_id"
python -m benchmark.campaign verify --campaign "$campaign/run"
dc() { docker compose --env-file "$campaign/compose.env" -f infra/docker-compose.benchmark.yaml "$@"; }
all_profiles() { dc --profile spark --profile flink --profile observability "$@"; }
dc --profile spark --profile flink --profile observability --profile replay config --quiet
```

`run/transactions.jsonl` contient les transactions, leurs identifiants stables, des dates métier fixes et la phase. Les labels d'évaluation n'interviennent pas dans `run/ground-truth.jsonl`. `run/manifest.json` conserve les trois SHA-256, le protocole, la charge, la répétition, les versions, la révision Git, les paramètres Kafka/Spark/Flink, les plafonds alloués et l'état. Les observations sont nulles au départ. `compose.env` reste hors du dépôt et peut contenir le mot de passe Grafana. Pour ajuster les moteurs et les ressources, passer `--compose-overrides fichier.json` à la préparation avec les clés numériques ou de durée du modèle `.env.example`. Les champs d'identité, de dataset et de disponibilité sont générés par la campagne. Garder le même mode d'observabilité sur des répétitions comparables. Un dataset est limité à 50 000 transactions pour borner la mémoire utilisée par la validation et l'analyse.

Pour un **smoke test** sur une nouvelle campagne, préparer une charge courte et conserver son rapport indépendamment du nominal.

```bash
python -m benchmark.campaign prepare --root "$campaign_root" --run-id smoke-01 \
  --mode simultaneous --repetition 1 --revision "$revision" \
  --seed 42 --rate 2 --warmup-seconds 5 --measure-seconds 15 \
  --risky-fraction 0.25 --drain-seconds 10
```

Pour utiliser ce smoke test, définir `run_id=smoke-01` et `campaign="$campaign_root/$run_id"`, puis suivre le même démarrage. Les charges de 50 ou 100 transactions/s sont des configurations facultatives à préparer séparément, si la machine dispose des ressources nécessaires. Pour les fichiers locaux et permissions, préparer la campagne en Bash sous Linux ou WSL, avec l'UID/GID hôte qui possède le répertoire.

### Démarrer et rejouer explicitement

Construire et démarrer selon le mode retenu. En simultané, les deux moteurs consomment le même flux publié une seule fois.

```bash
all_profiles build latency-monitor spark-benchmark flink-jobmanager
dc up -d --wait kafka
dc up -d kafka-init
dc wait kafka-init
dc up -d --wait latency-monitor
dc --profile flink up -d --no-build flink-taskmanager
dc --profile flink run --rm flink-sql-submit
dc --profile spark up -d --no-build spark-benchmark
# Si la campagne a été préparée avec --observability
dc --profile observability up -d prometheus grafana

all_profiles ps -a
dc logs --tail 80 latency-monitor
dc --profile flink exec -T flink-jobmanager curl -fsS http://127.0.0.1:8081/jobs/overview
dc --profile spark logs --tail 80 spark-benchmark
```

Appliquer les contrôles de disponibilité L08. Observer l'affectation du moniteur, l'activité de la requête Spark et le job Flink `RUNNING` si ces moteurs sont sélectionnés. La tâche ponctuelle ci-dessous exige une confirmation de cette étape. Elle vérifie l'identifiant du cluster et les leaders Kafka et les affectations inscrites dans SQLite, puis publie six sondes Risky Merchant avec partition explicite. Elle attend les alertes de sonde valides et persistées par chaque moteur sélectionné. Le warm-up puis la mesure commencent après cette vérification. Les transactions ordinaires utilisent la clé `card_id`, la phase et un `sent_at` UTC capturé avant la première soumission. Les sondes ont leurs propres identifiants. Le débit réel tient compte des attentes Kafka et la cadence ne rattrape pas un retard par une rafale.

```bash
dc --profile replay run --rm --no-deps -T replay \
  --campaign /campaign --database /var/lib/paytanja/latency.sqlite --confirm-ready
```

Le rejeu attend les confirmations, effectue le drainage borné et conserve la position d'arrêt de chaque partition d'alerte. Le manifeste distingue `complete`, `missing_alerts`, `interrupted` et `invalid`. Les codes de sortie correspondants sont 0, 2, 130 et 1. Conserver les fichiers et générer le rapport même après un échec. Dès qu'un essai a commencé, `run/replay.started` interdit de relancer la publication dans ce run. En cas d'arrêt brutal, des soumissions peuvent avoir atteint Kafka sans confirmation enregistrée. Rétablir les services selon L08 pour drainer les messages connus, garder le journal original et utiliser un nouvel identifiant pour un nouveau rejeu.

### Exporter et générer le rapport individuel

Attendre la fin du rejeu et effectuer l'export L08. Le rapport lit SQLite en lecture seule et contrôle la correspondance du run et des topics. Garder le moniteur actif pendant le rejeu et le rapport afin que le WAL et le fichier de mémoire partagée soient accessibles. Les exports L08 servent aussi à l'inspection manuelle.

```bash
export_dir="$campaign/exports"
mkdir -p -- "$export_dir"
dc run --rm --no-deps latency-monitor export --database /var/lib/paytanja/latency.sqlite \
  --csv /exports/measurements.csv --anomalies-csv /exports/anomalies.csv --counts-csv /exports/counts.csv
dc cp latency-monitor:/exports/. "$export_dir/"
dc --profile replay run --rm --no-deps -T --entrypoint python replay \
  -m benchmark.report run --campaign /campaign --database /var/lib/paytanja/latency.sqlite --output /campaign/report
```

Pour un journal interrompu et non scellé, vérifier que le rejeu est arrêté puis ajouter `--allow-interrupted-journal` à la commande du rapport. Pour renseigner les observations réelles, déposer `observations.json` dans `$campaign/run` et ajouter `--observations /campaign/observations.json`. Les clés acceptées sont `hardware`, `observed_resources`, `clock_sync`, `monitor` et `kafka_lag`. Laisser les valeurs indisponibles à `null`. Utiliser un autre chemin `--output` pour un nouveau rapport, car un répertoire de résultats existant est conservé.

Le rapport produit `report.json`, `summary.csv`, `latencies.csv`, `report.md` et `paired.csv` en simultané. Une alerte identifiée peut être reçue même si sa latence est inexploitable. Une alerte dont l'identité est rejetée par le moniteur reste une anomalie. Les transactions planifiées sans confirmation et les alertes inattendues sont distinguées. La couverture de détection est reçues attendues / attendues confirmées. Le rappel utilise ce même dénominateur. La précision est reçues attendues / (reçues attendues + inattendues). La couverture de latence exige aussi une mesure valide et la correspondance de `sent_at` avec le journal. Les latences des sondes, du warm-up et des alertes non confirmées ne participent pas aux statistiques.

Les percentiles trient les latences brutes en microsecondes entières et sélectionnent le rang `ceil(p × n)` en numérotation à partir de 1. La méthode n'interpole pas. La moyenne divise la somme entière par le nombre de mesures, et le maximum est observé directement. Le taux de dépassement utilise le test strict `latence_us > 5_000_000` sur chaque mesure valide. Une latence manquante reste indisponible. Une couverture incomplète, des alertes inattendues ou une campagne invalide limitent la conclusion sur le seuil, même si les latences observées sont basses. En mode simultané, l'appariement donne l'écart Spark moins Flink pour les transactions attendues qui ont une mesure valide des deux côtés. Les statistiques individuelles restent disponibles.

### Répéter, comparer et arrêter

Préparer les répétitions suivantes à partir des octets de la campagne nominale. Pour chaque run, choisir successivement son `run_id`, recalculer `campaign="$campaign_root/$run_id"` dans le terminal et répéter le démarrage, le rejeu, le rapport et l'arrêt. À ports identiques, arrêter une campagne avant de démarrer la suivante.

```bash
for repetition in 2 3; do
  python -m benchmark.campaign prepare --root "$campaign_root" --run-id "nominal-0$repetition" \
    --mode simultaneous --repetition "$repetition" --revision "$revision" \
    --reuse-from "$campaign_root/nominal-01/run" --drain-seconds 30 --observability
done

python -m benchmark.report compare --output "$campaign_root/comparison-nominal" \
  "$campaign_root/nominal-01/run/report/report.json" "$campaign_root/nominal-02/run/report/report.json" \
  "$campaign_root/nominal-03/run/report/report.json"
```

Pour les **modes séquentiels**, préparer trois campagnes Spark et trois campagnes Flink avec les mêmes octets d'entrée. Dans chaque campagne, démarrer le socle puis uniquement le moteur du mode correspondant. Pour arrêter, utiliser la procédure L08 avec un savepoint si une reprise Flink est prévue, puis `all_profiles stop`. En cas de reprise technique, réutiliser le même fichier Compose et les mêmes volumes, et terminer l'analyse sans republier le dataset. L'acquisition d'un nouveau résultat expérimental exige une nouvelle campagne.

```bash
for mode in spark flink; do
  for repetition in 1 2 3; do
    python -m benchmark.campaign prepare --root "$campaign_root" --run-id "$mode-0$repetition" \
      --mode "$mode" --repetition "$repetition" --revision "$revision" \
      --reuse-from "$campaign_root/nominal-01/run" --drain-seconds 30 --observability
  done
done
python -m benchmark.report compare --output "$campaign_root/comparison-sequential" \
  "$campaign_root"/spark-0[123]/run/report/report.json "$campaign_root"/flink-0[123]/run/report/report.json
```

La comparaison sépare les empreintes, charges, protocoles, versions, réglages, matériel déclaré et ressources incompatibles. Les répétitions incomplètes ou invalides restent visibles avec leur état et leur raison. Les agrégats utilisent les campagnes complètes et affichent séparément la moyenne des P95 de ces campagnes et le P95 des latences brutes regroupées. Les tests simultanés partagent le broker et les ressources de la machine. Pour interpréter les essais séquentiels, relever les quotas CPU et mémoire ainsi que le trigger Spark et la fréquence de checkpoint Flink.

### Relevés complémentaires et tests préparés

- **Lag Kafka**. Relever les offsets début/fin et le lag des groupes visibles au warm-up, en mesure et au drainage. Pour Spark, utiliser la progression de la requête si le groupe n'est pas visible.
- **Moniteur**. Relever le débit des messages persistés depuis les variations de `paytanja_benchmark_messages_received_total`. Les durées unitaires SQLite et du commit Kafka ne sont pas instrumentées par L05. Consigner `null` si une mesure externe contrôlée n'est pas disponible.
- **Scrapes et ressources**. Noter `scrape_duration_seconds{job="paytanja-latency-monitor"}`, le mode d'observabilité, les quotas ainsi que les CPU et mémoires constatés via `docker stats` pendant chaque phase. Consigner le modèle CPU, la RAM, le stockage, l'OS et l'environnement Docker.
- **Horloges**. Vérifier l'heure UTC de l'hôte et des conteneurs avant et après l'expérience, puis consigner l'état NTP et l'écart mesurable. Le calcul utilise l'heure d'envoi du processus de rejeu et l'heure de réception du moniteur.

```bash
dc exec -T latency-monitor python -c 'from datetime import datetime, UTC; print(datetime.now(UTC).isoformat())'
date -u '+%Y-%m-%dT%H:%M:%S.%NZ'
docker stats --no-stream $(all_profiles ps -q)
python -m pytest tests/test_benchmark_replay.py tests/test_benchmark_report.py --junitxml=l09-junit.xml
all_profiles stop
```

Les commandes de benchmark et les tests ci-dessus sont destinés à Saber. Les valeurs proposées décrivent le protocole et aucune expérience locale n'a été exécutée.

## Préparer manuellement une campagne L08 ou L07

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
