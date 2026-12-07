# PayTanja · Guide de validation pour Saber

Procédure Bash depuis la racine du clone, sous Linux ou WSL. Les étapes ci-dessous sont à exécuter sur la machine de Saber. Le [document de référence](latency-benchmark.md) décrit l'architecture, le protocole, les statistiques et les limites.

## 1. Récupérer la branche

```bash
git clone --branch inass/latency-flink-benchmark --single-branch \
  https://github.com/saberBenhamda0/fraud_detection_in_real_life.git paytanja-benchmark-review
cd paytanja-benchmark-review
git status --short --branch
git log -1 --oneline
```

Comparer le SHA au commit de livraison et garder ce clone indépendant du clone métier.

## 2. Vérifier les prérequis

```bash
git --version
python3 --version
java -version
docker compose version
docker info --format 'CPU={{.NCPU}} RAM_octets={{.MemTotal}}'
df -h "$HOME"
```

Utiliser Python 3.12, Java 17 ou 21 pour Spark local et Docker Compose avec `up --wait` et `wait`. Comparer les ressources annoncées par Docker aux [plafonds configurés](latency-benchmark.md#infrastructure) et conserver une marge pour l'hôte et le build. [Configuration Spark locale sous Windows](local-spark-tests.md)

## 3. Installer les dépendances de test

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-test.txt
python -m pip check
campaign_root="$HOME/paytanja-campaigns"
validation_dir="$campaign_root/validation"
mkdir -p -- "$validation_dir"
revision="$(git rev-parse HEAD)"
```

Poursuivre après un `pip check` réussi. Si une roue binaire est indisponible, vérifier l'architecture et les versions épinglées.

## 4. Exécuter les tests légers

```bash
python -m pytest tests/test_generator.py tests/test_kafka_producer.py tests/test_benchmark_watchlist.py
python -m pytest tests/test_benchmark_spark.py -k 'not local_spark'
python -m pytest tests/test_benchmark_flink_sql.py -m 'not integration'
python -m pytest tests/test_latency_monitor.py tests/test_benchmark_metrics.py tests/test_benchmark_grafana.py
python -m pytest tests/test_benchmark_replay.py tests/test_benchmark_report.py
```

Diagnostiquer les erreurs avant de lancer les services. Les tests concernés s'appuient sur des mocks Kafka, des fichiers temporaires et SQLite.

## 5. Exécuter Spark local

```bash
export PYSPARK_PYTHON="$(command -v python)"
python -m pytest tests/test_benchmark_spark.py -k local_spark
python -m pytest tests/test_rules.py tests/test_alerts.py tests/test_silver.py
```

La fixture démarre Spark en `local[2]`. Vérifier `JAVA_HOME`, `java -version` et `PYSPARK_PYTHON` si la passerelle Java ou le processus Python échoue.

## 6. Vérifier la non-régression et les xfail

```bash
python -m pytest -rxX -m 'not integration' --junitxml="$validation_dir/non-regression.xml"
```

Le bilan historique de 95 tests collectés, 92 réussis et trois `xfail` stricts concerne une version antérieure. Examiner le JUnit actuel et les motifs des trois `xfail`. Diagnostiquer tout échec inattendu ou `XPASS(strict)` avant les expériences.

## 7. Préparer le smoke test

```bash
python -m benchmark.campaign prepare --root "$campaign_root" --run-id smoke-01 \
  --mode simultaneous --repetition 1 --revision "$revision" \
  --seed 42 --rate 2 --warmup-seconds 5 --measure-seconds 15 \
  --risky-fraction 0.25 --drain-seconds 10 --observability

select_campaign() {
  run_id="$1"
  campaign="$campaign_root/$run_id"
}
dc() {
  docker compose --env-file "$campaign/compose.env" -f infra/docker-compose.benchmark.yaml "$@"
}
all_profiles() {
  dc --profile spark --profile flink --profile observability "$@"
}
kafka_cli() {
  dc exec -T -e 'KAFKA_HEAP_OPTS=-Xms64m -Xmx192m' kafka \
    "/opt/kafka/bin/$1.sh" --bootstrap-server kafka:9092 "${@:2}"
}
select_campaign smoke-01
python -m benchmark.campaign verify --campaign "$campaign/run"
dc --profile spark --profile flink --profile observability --profile replay config --quiet
```

Vérifier les trois empreintes et le rendu Compose. `compose.env` reste privé et contient le mot de passe Grafana. La préparation refuse d'écraser une campagne. Passer `--compose-overrides fichier.json` à la préparation pour ajuster les ressources. Choisir des ports distincts si plusieurs projets tournent ensemble.

## 8. Construire les images

```bash
all_profiles build latency-monitor spark-benchmark flink-jobmanager
```

Spark résout son connecteur pendant le build et les composants Flink partagent une image. Si la construction échoue, vérifier le tag, le digest, l'espace disque et l'accès Maven Central.

## 9. Démarrer Kafka et les topics

```bash
start_kafka() {
  dc up -d --wait kafka &&
    dc up -d kafka-init &&
    dc wait kafka-init &&
    dc ps -a kafka-init &&
    kafka_cli kafka-topics --describe
}
start_kafka
```

Attendre un broker joignable et la sortie 0 de `kafka-init`. Vérifier trois topics, chacun à six partitions, une réplique et ISR minimal de un. En cas d'échec, lire `dc logs --tail 100 kafka kafka-init`.

## 10. Démarrer le moniteur

```bash
start_monitor() {
  dc up -d --wait latency-monitor && dc logs --tail 80 latency-monitor
}
start_monitor
dc exec -T latency-monitor id
```

Vérifier l'UID 10001, l'écriture dans le volume local et l'affectation des 12 partitions d'alertes. La sonde HTTP indique la disponibilité du collecteur. Consulter les logs pour diagnostiquer les permissions et les écarts de run, topics ou groupe Kafka.

## 11. Démarrer les moteurs sélectionnés

```bash
start_mode() {
  case "$1" in
    spark)
      dc --profile spark up -d --no-build spark-benchmark
      ;;
    flink)
      dc --profile flink up -d --no-build flink-taskmanager &&
        dc --profile flink run --rm -T flink-sql-submit
      ;;
    simultaneous)
      start_mode flink && start_mode spark
      ;;
    *)
      return 2
      ;;
  esac
}
start_mode simultaneous
```

Pour une soumission échouée, consulter l'API Flink et les logs avant toute relance. Le lanceur refuse un autre job actif du même run. En mode séquentiel, démarrer uniquement `spark` ou `flink`.

## 12. Vérifier la readiness des six partitions

```bash
all_profiles ps -a
dc --profile flink exec -T flink-jobmanager curl -fsS http://127.0.0.1:8081/overview
dc --profile flink exec -T flink-jobmanager curl -fsS http://127.0.0.1:8081/jobs/overview
kafka_cli kafka-consumer-groups --list
kafka_cli kafka-consumer-groups --describe --group "paytanja-latency-monitor-$run_id" --members --verbose
kafka_cli kafka-consumer-groups --describe --group "paytanja-flink-benchmark-$run_id" --members --verbose
dc --profile spark logs --tail 80 spark-benchmark
```

Attendre le job Flink `RUNNING` et une requête Spark active selon le mode. Le groupe Spark peut ne pas apparaître côté broker. Pour une première vérification de bout en bout, publier ces sondes manuelles en warm-up et vérifier six mesures par moteur actif. Les sondes ciblent explicitement les six partitions. L09 utilise une autre série de sondes avant la mesure.

```bash
probe="manual-readiness-$(date +%s)-$$"
python - "$(dc port kafka 29092)" "$run_id" "$probe" "$campaign/run/risky_merchants.json" <<'PY'
from datetime import UTC, datetime
import json
from pathlib import Path
import sys

from confluent_kafka import Producer

broker, run_id, probe, watchlist = sys.argv[1:]
merchant = json.loads(Path(watchlist).read_text(encoding="utf-8"))[0]["merchant_id"]
producer = Producer({"bootstrap.servers": broker, "acks": "all", "enable.idempotence": True})
errors = []

def delivery(error, _message):
    if error is not None:
        errors.append(str(error))

for partition in range(6):
    stamp = datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    card = f"readiness-card-{partition}"
    row = {"transaction_id": f"{probe}-{partition}", "card_id": card, "merchant_id": merchant,
           "amount": 1, "currency": "EUR", "city": "Paris", "latitude": 48.8566, "longitude": 2.3522,
           "event_timestamp": stamp, "sent_at": stamp, "fraude_injectee": False,
           "run_id": run_id, "phase": "warmup"}
    producer.produce("transactions", key=card, value=json.dumps(row), partition=partition, on_delivery=delivery)
if producer.flush(20) or errors:
    raise SystemExit(f"Readiness probes not confirmed: {errors}")
PY

export_measurements() {
  export_dir="$campaign/exports"
  mkdir -p -- "$export_dir"
  dc run --rm --no-deps -T latency-monitor export --database /var/lib/paytanja/latency.sqlite \
    --csv /exports/measurements.csv --anomalies-csv /exports/anomalies.csv --counts-csv /exports/counts.csv &&
    dc cp latency-monitor:/exports/. "$export_dir/"
}
export_measurements
grep -F "$probe" "$export_dir/measurements.csv"
```

Si une sonde manque, réexporter après la progression des moteurs et examiner les anomalies. Avec `latest`, émettre une nouvelle série aux identifiants distincts après confirmation des affectations.

## 13. Exécuter la parité sur un run distinct

```bash
all_profiles stop
python -m benchmark.campaign prepare --root "$campaign_root" --run-id parity-l07 \
  --mode simultaneous --repetition 1 --revision "$revision" \
  --rate 1 --warmup-seconds 0 --measure-seconds 1 --risky-fraction 1
(
  set -e
  export BENCHMARK_STARTING_OFFSETS=earliest
  select_campaign parity-l07
  start_kafka
  start_monitor
  start_mode simultaneous
  RUN_INTEGRATION=1 PAYTANJA_PARITY_BOOTSTRAP="$(dc port kafka 29092)" \
    PAYTANJA_PARITY_RUN_ID="$run_id" \
    python -m pytest tests/test_benchmark_flink_sql.py -m integration --junitxml="$validation_dir/parity.xml"
)
parity_status=$?
select_campaign parity-l07
all_profiles stop
select_campaign smoke-01
test "$parity_status" -eq 0
```

Le test vérifie les alertes des deux moteurs contre la vérité terrain. Les `sent_at` synthétiques du jeu servent à la parité. Vérifier séparément chaque cas de compatibilité avec un nouveau run, puis confirmer que Flink traite toujours un cas valide. Si le test échoue, conserver les logs et le JUnit et diagnostiquer les différences de parsing avant de lancer le nominal.

## 14. Vérifier l'observabilité

```bash
select_campaign smoke-01
start_kafka && start_monitor && start_mode simultaneous
dc --profile observability up -d prometheus grafana
curl -fsS "http://$(dc --profile observability port prometheus 9090)/-/ready"
curl -fsS "http://$(dc --profile observability port grafana 3000)/api/health"
dc --profile observability run --rm --no-deps -T --entrypoint /bin/promtool prometheus \
  check config /etc/prometheus/prometheus.yml
dc exec -T latency-monitor python -c \
  'from urllib.request import urlopen; import sys; sys.stdout.buffer.write(urlopen("http://127.0.0.1:8000/metrics").read())' \
  | dc --profile observability run --rm --no-deps -T --entrypoint /bin/promtool prometheus check metrics
```

Ce smoke test a seulement publié des sondes manuelles avant sa pause. Confirmer `up`, `paytanja_benchmark_collector_up` et le provisionnement Grafana. Contrôler les requêtes cumulées et glissantes dans Query Inspector avant et après le smoke. En cas d'échec du collecteur, contrôler le WAL et le run du moniteur.

## 15. Lancer le smoke test

```bash
run_replay() {
  dc --profile replay run --rm --no-deps -T replay \
    --campaign /campaign --database /var/lib/paytanja/latency.sqlite --confirm-ready
}
run_replay
```

Confirmer les moteurs avant cette commande. Le rejeu vérifie le cluster, l'affectation et les sondes persistées avant de publier. Les codes de sortie sont **0** pour `complete`, **2** pour `missing_alerts`, **130** pour `interrupted` et **1** pour `invalid` ou erreur technique. Conserver les journaux même en cas d'échec. Une nouvelle publication nécessite un autre run.

## 16. Générer et analyser le rapport

```bash
generate_report() {
  dc --profile replay run --rm --no-deps -T --entrypoint python replay \
    -m benchmark.report run --campaign /campaign --database /var/lib/paytanja/latency.sqlite \
    --output /campaign/report "$@"
}
export_measurements
generate_report
cat "$campaign/run/report/report.md"
```

Garder le moniteur actif pendant la lecture en mode WAL. Examiner le débit confirmé, le statut technique, les couvertures de détection et de latence, puis les deux décisions d'éligibilité et le statut du seuil. Les causes d'un résultat partiel figurent dans `anomalies.csv` et `report.json`. Pour analyser un journal non scellé, vérifier que le rejeu est arrêté puis utiliser `--allow-interrupted-journal`. Les observations peuvent être ajoutées via `--observations /campaign/observations.json`, avec les clés `hardware`, `observed_resources`, `clock_sync`, `monitor` et `kafka_lag`. Choisir un autre `--output` pour régénérer un rapport existant.

## 17. Lancer le nominal

```bash
all_profiles stop
python -m benchmark.campaign prepare --root "$campaign_root" --run-id nominal-01 \
  --mode simultaneous --repetition 1 --revision "$revision" \
  --seed 42 --rate 20 --warmup-seconds 60 --measure-seconds 300 \
  --risky-fraction 0.10 --drain-seconds 30 --observability
select_campaign nominal-01
python -m benchmark.campaign verify --campaign "$campaign/run"
start_kafka && start_monitor && start_mode simultaneous
dc --profile observability up -d prometheus grafana
```

Comparer le nom de projet et les quotas résolus ci-dessous aux paramètres du manifeste. Utiliser le profil d'observabilité déclaré lors de la préparation et écarter les surcharges du terminal qui modifieraient le protocole.

```bash
all_profiles config --format json | python -c \
  'import json, sys; m = json.load(sys.stdin); print(m["name"]); print({n: (s.get("cpus"), s.get("mem_limit")) for n, s in m["services"].items()})'
```

Après les contrôles de l'étape 12, exécuter `run_replay`, `export_measurements` et `generate_report`. Si le drainage est insuffisant, documenter la limite et préparer une configuration à délai uniforme pour les répétitions comparables. Dans un deuxième terminal configuré sur le même projet, relever le lag, les ressources et l'heure.

```bash
kafka_cli kafka-consumer-groups --describe --group "paytanja-latency-monitor-$run_id"
kafka_cli kafka-consumer-groups --describe --group "paytanja-flink-benchmark-$run_id"
docker stats --no-stream $(all_profiles ps -q)
date -u '+%Y-%m-%dT%H:%M:%S.%NZ'
dc exec -T latency-monitor python -c 'from datetime import UTC, datetime; print(datetime.now(UTC).isoformat())'
```

Consigner la progression Spark, le débit persisté, `scrape_duration_seconds{job="paytanja-latency-monitor"}`, l'état NTP, l'écart d'horloge observé et le matériel. Laisser les durées SQLite et commit Kafka à `null` si elles n'ont pas été mesurées séparément.

## 18. Réaliser trois répétitions

```bash
all_profiles stop
for repetition in 2 3; do
  python -m benchmark.campaign prepare --root "$campaign_root" --run-id "nominal-0$repetition" \
    --mode simultaneous --repetition "$repetition" --revision "$revision" \
    --reuse-from "$campaign_root/nominal-01/run" --drain-seconds 30 --observability
done
select_campaign nominal-02
python -m benchmark.campaign verify --campaign "$campaign/run"
start_kafka && start_monitor && start_mode simultaneous
dc --profile observability up -d prometheus grafana
```

Vérifier la readiness, puis appliquer `run_replay`, `export_measurements`, `generate_report` et `all_profiles stop`. Répéter avec `select_campaign nominal-03`. Pour le séquentiel, préparer les campagnes suivantes, puis démarrer uniquement le moteur choisi dans chaque run.

```bash
for mode in spark flink; do
  for repetition in 1 2 3; do
    python -m benchmark.campaign prepare --root "$campaign_root" --run-id "$mode-0$repetition" \
      --mode "$mode" --repetition "$repetition" --revision "$revision" \
      --reuse-from "$campaign_root/nominal-01/run" --drain-seconds 30 --observability
  done
done
```

## 19. Générer les rapports comparatifs

```bash
python -m benchmark.report compare --output "$campaign_root/comparison-nominal" \
  "$campaign_root/nominal-01/run/report/report.json" "$campaign_root/nominal-02/run/report/report.json" \
  "$campaign_root/nominal-03/run/report/report.json"
# Après les six campagnes séquentielles
python -m benchmark.report compare --output "$campaign_root/comparison-sequential" \
  "$campaign_root"/spark-0[123]/run/report/report.json "$campaign_root"/flink-0[123]/run/report/report.json
```

Examiner `comparison.md`, `repetitions.csv`, `aggregates.csv` et `comparison.json`. Vérifier les couvertures de détection et de latence, l'éligibilité par moteur et les motifs d'exclusion. Un run `complete` avec couverture de latence partielle conserve ses résultats descriptifs sans compter dans les agrégats principaux. En simultané, comparer les identifiants inclus de chaque moteur. Ils doivent être identiques. Vérifier le nombre et la proportion d'alertes appariées. En séquentiel, relever le nombre de répétitions éligibles de chaque moteur. Avec moins de trois, les agrégats sont provisoires.

Pour le seuil, vérifier ensemble `threshold_conclusive`, `threshold_status` et `over_5s`. Une mesure égale à cinq secondes reste dans le seuil. Un dépassement valide est conservé dans les agrégats. Sur une couverture partielle, afficher les dépassements observés en gardant le bilan global non concluant.

## 20. Arrêter en conservant les volumes

```bash
all_profiles stop
all_profiles ps -a
```

Arrêter la publication et exporter avant de couper les services. Si une reprise Flink est prévue, conserver d'abord un savepoint du job actif.

```bash
dc --profile flink exec -T flink-jobmanager curl -fsS http://127.0.0.1:8081/jobs/overview
read -r -p 'ID du job Flink actif : ' flink_job_id
dc --profile flink run --rm --no-deps -T flink-sql-submit \
  /opt/flink/bin/flink stop -m flink-jobmanager:8081 \
  --savepointPath "file:///opt/flink/checkpoints/flink-benchmark/run-$run_id/savepoints" "$flink_job_id"
all_profiles stop
```

Pour une reprise technique, sélectionner le même run et relancer le socle. Spark relit son checkpoint. Si Flink est arrêté, indiquer l'URI du savepoint ou du checkpoint. Reprendre l'export et l'analyse en conservant le journal de la publication précédente.

```bash
start_kafka && start_monitor
# Pour Spark
start_mode spark
# Pour Flink arrêté
dc --profile flink up -d --no-build flink-taskmanager
read -r -p 'URI file: du savepoint ou checkpoint : ' restore_uri
dc --profile flink run --rm -T -e "BENCHMARK_FLINK_RESTORE_FROM=$restore_uri" flink-sql-submit
```

## Checklist d'exécution pour Saber

- [ ] Installer les dépendances.
- [ ] Valider les tests Producer.
- [ ] Valider les tests Watchlist.
- [ ] Valider les tests Spark et les cas ANSI.
- [ ] Valider les tests Flink SQL.
- [ ] Valider les tests du Latency Monitor.
- [ ] Valider SQLite, le WAL et les exports.
- [ ] Valider Kafka simulé et l'ordre persistance/commit.
- [ ] Valider Prometheus.
- [ ] Valider Grafana.
- [ ] Valider Replay.
- [ ] Valider Report.
- [ ] Vérifier la non-régression et les trois `xfail`.
- [ ] Construire les images et vérifier les permissions.
- [ ] Vérifier la readiness des six partitions.
- [ ] Valider la parité réelle et les cas de compatibilité.
- [ ] Valider la reprise après interruption.
- [ ] Exécuter le smoke test.
- [ ] Relever le débit réel et le lag Kafka.
- [ ] Vérifier la synchronisation des horloges.
- [ ] Relever les CPU et mémoires observés.
- [ ] Vérifier les motifs d'exclusion et la conservation des dépassements valides.
- [ ] Vérifier l'identité des répétitions retenues pour Spark et Flink en simultané.
- [ ] Réaliser trois répétitions éligibles par moteur et par configuration.
- [ ] Générer les rapports individuels et comparatifs.
- [ ] Vérifier le seuil strict de cinq secondes avec la couverture de latence.
