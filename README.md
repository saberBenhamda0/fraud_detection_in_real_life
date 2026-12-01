# PayTanja

## Configuration locale sous Windows

Depuis la racine du dépôt, dans PowerShell, générez la configuration locale et validez le modèle Compose.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\infra\init-env.ps1
docker compose --env-file infra/.env -f infra/docker-compose.yaml config --quiet
docker compose --env-file infra/.env -f infra/docker-compose.yaml --profile "*" config --quiet
```

Le script remplit les valeurs locales dans `infra/.env` à partir de `infra/.env.example` et préserve tout fichier existant. La politique d'exécution indiquée s'applique uniquement au processus PowerShell lancé par cette commande. Gardez `infra/.env` en local. Utilisez `config --quiet` pour éviter d'afficher les valeurs interpolées.

Le nom de projet est `paytanja` par défaut. Pour une autre instance locale, choisissez un `COMPOSE_PROJECT_NAME` distinct et des ports hôte libres dans `infra/.env`. Conservez le nom et l'identifiant de cluster Kafka pour réutiliser les données d'une instance. Les adresses entre services restent basées sur les noms de service Compose.

| Profil | Services activés en plus des services sans profil |
| --- | --- |
| `kafka` | Trois brokers Kafka et initialisation des topics |
| `airflow` | PostgreSQL et Airflow |
| `kafka-ui` | Kafka, initialisation des topics et interface Kafka |
| `pipeline` | Kafka, initialisation des topics, contrôle Gold, producteur et détection Spark |

Cassandra, son initialisation, l'API d'historique, le master et worker Spark et l'initialisation Iceberg sont sans profil. Pour un démarrage ciblé, indiquez les services à Compose par leur nom. Les scripts Bash `infra/airflow/scripts/airflow-start.sh` et `infra/airflow/scripts/airflow-stop.sh` ciblent Airflow et son PostgreSQL dans le projet configuré.

## Persistance et reprise d'une installation existante

Les services Spark partagent `warehouse` sous `/opt/warehouse`, `checkpoints` sous `/opt/checkpoints` et `ivy-cache` sous `/root/.ivy2`. Le catalogue Iceberg cible `file:///opt/warehouse/iceberg`. Chaque requête streaming dispose d'un sous-répertoire de checkpoint. Spark charge les mêmes chemins du warehouse et du cache Ivy quand Airflow soumet le batch dans `spark-master`.

Chaque broker Kafka utilise son propre volume `kafka-N-data` sous `/var/lib/kafka/data` pour les données et les métadonnées KRaft. Cassandra monte `cassandra-data` sous `/var/lib/cassandra`. PostgreSQL conserve les métadonnées Airflow dans `airflow-pg-data` sous `/var/lib/postgresql/data`, et Airflow conserve ses logs séparément dans `airflow-logs`.

Avant toute recréation d'une installation existante, inventoriez les conteneurs, les montages et les chemins effectivement utilisés par les applications.

- Conservez le nom du projet pour retrouver les mêmes volumes. Un autre nom sélectionne d'autres volumes. Pour réutiliser les métadonnées Airflow, conservez la clé Fernet et les identifiants PostgreSQL existants.
- Si Kafka écrivait hors de `/var/lib/kafka/data`, le nouveau réglage peut pointer vers un volume vide. Localisez et sauvegardez chaque stockage existant avant de recréer les brokers. Comparez le `cluster.id` et le `node.id` de chaque `meta.properties` à la configuration. Préservez l'association entre broker et volume, sans reformater le stockage.
- Si Spark écrivait dans `/warehouse/iceberg` ou `/checkpoints`, sauvegardez les données de chaque conteneur concerné avant de le recréer. Un catalogue Iceberg peut référencer les anciens chemins absolus. Vérifiez la lisibilité de ses snapshots et la compatibilité des checkpoints avant une reprise. Un déplacement de fichiers seul peut laisser des références Iceberg invalides ou faire redémarrer Spark sans ses offsets.

Après cet inventaire, vérifiez en environnement de test les droits d'écriture et la reprise avec les mêmes volumes. Contrôlez les offsets et le quorum Kafka, les snapshots Iceberg, les checkpoints Spark, la réutilisation des JAR Ivy et la conservation des données Cassandra et PostgreSQL.

## Démarrage progressif prévu en 02.7

Les valeurs par défaut ciblent les ressources limitées. Consulter le [budget mémoire, les réglages et le protocole de mesure](docs/resources.md) avant de lancer un palier. Sur une installation antérieure à 02.6, reprendre les valeurs de référence documentées pour le worker Spark, le déclenchement du streaming et le débit du producteur.

Pour une installation existante, terminer l'inventaire et le [diagnostic Cassandra](docs/cassandra.md) avant de recréer des conteneurs. Exécuter les paliers un à un. Les commandes `up --wait` doivent réussir avant de continuer. Pour chaque tâche d'initialisation, vérifier `Exited (0)` avec `ps -a`. Attendre la fin de la tâche si elle est encore en cours, puis consulter ses logs en cas d'échec ou d'attente prolongée.

```powershell
$dc = @('compose', '--env-file', 'infra/.env', '-f', 'infra/docker-compose.yaml', '--profile', 'kafka', '--profile', 'airflow')

docker @dc up -d --wait --wait-timeout 420 kafka-1 kafka-2 kafka-3
docker @dc up -d kafka-init
docker @dc ps -a kafka-init
```

Une fois les topics vérifiés, démarrer Cassandra et initialiser son schéma.

```powershell
docker @dc up -d --wait --wait-timeout 420 cassandra
docker @dc up -d cassandra-init
docker @dc ps -a cassandra-init
```

Une fois le schéma vérifié, démarrer Spark et initialiser le catalogue Iceberg.

```powershell
docker @dc up -d --wait --wait-timeout 420 spark-master
docker @dc up -d --wait --wait-timeout 420 spark-worker
docker @dc up -d iceberg-init
docker @dc ps -a iceberg-init
```

Une fois le catalogue vérifié, démarrer PostgreSQL, puis Airflow. L'API peut être validée dès la réussite de `cassandra-init`.

```powershell
docker @dc up -d --wait --wait-timeout 420 airflow-postgres
docker @dc up -d --wait --wait-timeout 420 airflow
docker @dc up -d --wait --wait-timeout 420 api
```

L'API expose `/health` pour la disponibilité du processus HTTP et `/ready` pour vérifier la connexion à Cassandra et la présence de la table. Pour diagnostiquer une tâche, utiliser par exemple `docker @dc logs --tail 40 cassandra-init`.

Dans un environnement d'essai dont le catalogue est vide, cibler `gold-check` pour vérifier le refus avant la démonstration.

```powershell
docker @dc --profile pipeline up -d gold-check
docker @dc --profile pipeline ps -a gold-check
docker @dc --profile pipeline logs --tail 40 gold-check
```

Sur ce catalogue, la tâche doit se terminer avec un code non nul et signaler que la référence Gold est vide. Pour la démonstration complète, amorcer la référence avec le traitement prévu aux étapes 04 et 06, puis vérifier que `gold-check` sort avec le code 0. Démarrer ensuite `streaming` et `producer` en les ciblant selon le scénario. Le streaming revérifie la référence à chaque lancement.

## Soumission Spark

Le service `streaming` appelle `infra/spark/submit-streaming.sh`. Le batch manuel se lance dans `spark-master` avec la commande suivante, une fois l'infrastructure prête.

```powershell
docker compose --env-file infra/.env -f infra/docker-compose.yaml exec spark-master /bin/bash /opt/app/infra/spark/submit-batch.sh
```

Airflow appelle ce même script de batch dans `spark-master` avec le traitement et la date logique demandés. Les trois modes partagent `infra/spark/submit.sh` et `infra/spark/spark-defaults.conf`. Modifiez les coordonnées Maven dans `spark-defaults.conf`. La variable `SPARK_PACKAGES` des anciennes configurations locales est devenue sans effet.

### Vérifications expérimentales prévues en 02.7

Construisez les images une à une lors de la validation 02.7. Effectuez ensuite les sondes une fois les services d'infrastructure démarrés dans l'ordre prévu, avec un worker Spark enregistré et le topic de test ou de démonstration disponible.

```powershell
$dc = @('compose', '--env-file', 'infra/.env', '-f', 'infra/docker-compose.yaml', '--profile', 'pipeline', '--profile', 'airflow')
foreach ($service in @('spark-master', 'spark-worker', 'iceberg-init', 'gold-check', 'streaming', 'producer', 'api', 'airflow')) {
    docker @dc build $service
    if ($LASTEXITCODE -ne 0) { throw "Build failed for $service" }
}
docker @dc exec -T spark-master java -version
docker @dc exec -T spark-master python3 --version
docker @dc exec -T spark-master /opt/spark/bin/spark-submit --version
docker @dc exec -T spark-worker python3 --version
foreach ($service in @('spark-master', 'spark-worker')) {
    docker @dc exec -T $service id
    foreach ($path in @('/opt/warehouse', '/opt/checkpoints', '/root/.ivy2')) {
        docker @dc exec -T $service test -w $path
        if ($LASTEXITCODE -ne 0) { throw "$service cannot write to $path" }
    }
}
docker @dc exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic transactions
docker @dc exec -T cassandra cqlsh -e 'SELECT release_version, data_center FROM system.local;'
docker @dc exec -T spark-master python3 -c "from config.settings import Settings; from storage.cassandra_client import connect, shutdown; print(connect(Settings.from_env()).execute('SELECT release_version FROM system.local').one()); shutdown()"
docker @dc exec -T airflow-postgres psql -U airflow -d airflow -c 'SHOW server_version;'
docker @dc exec -T airflow docker version
docker @dc exec -T airflow airflow db check
docker @dc exec -T airflow airflow dags list-import-errors
docker @dc exec -T airflow airflow tasks render paytanja_daily bronze_to_silver 2026-12-01
```

La sonde suivante vérifie la résolution des JAR, lit au plus une ligne du topic configuré et crée une table Iceberg dans un espace de noms dédié à l'essai. Le batch manuel écrit dans la table. Le script streaming et une commande lancée depuis Airflow relisent ensuite la même ligne. Le script streaming utilise ici le master comme hôte du driver pour pouvoir être testé sans lancer le traitement de fraude.

```powershell
$namespace = 'compat_' + [guid]::NewGuid().ToString('N')
$probePath = "/tmp/$namespace.py"
@'
import sys
from config.settings import Settings
from streaming.session import build_session

mode, namespace = sys.argv[1:]
settings = Settings.from_env()
spark = build_session(settings, "paytanja-compat")
try:
    catalog = spark.catalog.currentCatalog()
    assert catalog == settings.iceberg_catalog
    assert spark.conf.get(f"spark.sql.catalog.{catalog}.warehouse") == settings.iceberg_warehouse
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    print(spark.version, spark.sparkContext.master, catalog, spark.conf.get("spark.jars.ivy"))
    loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    for name in ("org.apache.spark.sql.kafka010.KafkaSourceProvider",
                 "org.apache.kafka.clients.consumer.KafkaConsumer",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"):
        print(name, loader.loadClass(name).getProtectionDomain().getCodeSource().getLocation())
    table = f"{catalog}.{namespace}.probe"
    if mode == "write":
        events = (spark.read.format("kafka")
                  .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
                  .option("subscribe", settings.kafka_transactions_topic)
                  .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
        print("Kafka rows sampled", events.select("partition").limit(1).count())
        spark.sql(f"CREATE NAMESPACE {catalog}.{namespace}")
        spark.sql(f"CREATE TABLE {table} (id INT, status STRING) USING iceberg")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'before')")
        spark.sql(f"MERGE INTO {table} t USING (SELECT 1 AS id, 'after' AS status) s "
                  "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.status = s.status")
    assert [(row.id, row.status) for row in spark.table(table).collect()] == [(1, "after")]
finally:
    spark.stop()
'@ | docker @dc exec -T spark-master python3 -c 'import pathlib, sys; pathlib.Path(sys.argv[1]).write_text(sys.stdin.read())' $probePath
docker @dc exec -T spark-master /bin/bash /opt/app/infra/spark/submit-batch.sh $probePath write $namespace
docker @dc exec -T -e "SPARK_APP=$probePath" -e SPARK_DRIVER_HOST=spark-master spark-master /bin/bash /opt/app/infra/spark/submit-streaming.sh read $namespace
$masterId = docker @dc ps -q spark-master
docker @dc exec -T airflow docker exec $masterId /bin/bash /opt/app/infra/spark/submit-batch.sh $probePath read $namespace
```
