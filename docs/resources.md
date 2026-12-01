# Ressources de PayTanja

## Base de dimensionnement

Le diagnostic 02.1 a relevé Windows 11, un Intel Core i5-1135G7 (4 cœurs physiques, 8 processeurs logiques), 12 Gio de RAM physique, 11,65 Gio visibles par Windows, 2,20 Gio disponibles au moment du relevé et 112 Gio de disque libre. Docker Desktop est resté arrêté pendant 02.6. La mémoire et les processeurs réellement accessibles au moteur restent à relever.

La RAM physique sert à Windows et à WSL2. Le noyau Linux, le moteur Docker, BuildKit, les autres distributions et les autres projets se partagent la mémoire de la VM. Les limites des conteneurs sont des plafonds individuels. Le heap JVM en est une partie. Garder de la place pour le métaspace, les compilations JIT, les piles, les tampons natifs, les caches et les processus Python. Les estimations ci-dessous concernent le projet seul, avec des données pédagogiques et un cache Ivy déjà disponible sauf mention contraire. Elles ne proviennent d'aucune mesure de conteneur. [Configuration WSL2](https://learn.microsoft.com/en-us/windows/wsl/wsl-config)

## Configuration avant 02.6

| Service | Mémoire avant 02.6 | CPU et concurrence avant 02.6 |
| --- | --- | --- |
| Kafka 1, 2 et 3 | Heap implicite 1 Gio initial/maximal par broker, sans plafond de conteneur. La sonde lance une JVM séparée. | Trois brokers permanents, sans quota CPU. |
| Cassandra | Heap 512 Mio, `HEAP_NEWSIZE=128M` ignoré avec G1, mémoire directe calculée par Cassandra, sans plafond de conteneur. | Un nœud permanent, sans quota. |
| Spark master | Heap daemon par défaut de 1 Gio, plus un driver batch de 1 Gio dans le même conteneur, sans plafond. | Master et batch partagent les CPU disponibles. |
| Spark worker | Heap propre de 1 Gio, séparé des 2 Gio annoncés pour les executors. Deux executors de 1 Gio peuvent cohabiter, plus la mémoire native et Python. Conteneur sans plafond. | Deux cœurs annoncés à Spark, sans quota du conteneur. |
| Streaming | Driver de 1 Gio, pile de thread configurée à 16 Mio, pas de plafond Compose. Les quatre règles ouvrent quatre requêtes distinctes. | Une application Spark d'un cœur, sans quota pour son driver. |
| Producteur et API | Un processus applicatif chacun par défaut, sans plafond de conteneur. | Des threads internes et aucun quota. |
| PostgreSQL | 256 Mio au niveau conteneur. Buffers et mémoire de travail laissés aux valeurs PostgreSQL. | Aucun quota CPU. |
| Airflow | 1536 Mio, `LocalExecutor`, parallélisme global implicite (32), deux processus de parsing possibles et quatre workers web par défaut. | Un conteneur pour le scheduler et le webserver. Un seul run du DAG, tâches Bronze et Gold séquentielles. |
| Kafka UI | Heap implicite et absence de plafond. | Facultatif avec le profil `kafka-ui`, sans quota. |
| Initialisation | JVM CLI Kafka jusqu'à 256 Mio de heap, initialisation Cassandra en Python et drivers Iceberg et Gold de 1 Gio. Aucun plafond. | Tâches ponctuelles. Les branches indépendantes peuvent se chevaucher lors d'un lancement groupé. |

Sources de vérification des valeurs implicites et du comportement du GC. [Kafka 3.9.0](https://github.com/apache/kafka/blob/3.9.0/bin/kafka-server-start.sh) · [Outils Kafka 3.9.0](https://github.com/apache/kafka/blob/3.9.0/bin/kafka-run-class.sh) · [Cassandra 5.0.9](https://github.com/apache/cassandra/blob/cassandra-5.0.9/conf/cassandra-env.sh) · [Spark 4.1.2 Standalone](https://spark.apache.org/docs/4.1.2/spark-standalone.html) · [Airflow 2.10.4](https://airflow.apache.org/docs/apache-airflow/2.10.4/configurations-ref.html)

## Budget léger par service

Les mémoires sont en Mio. « Repos » et « Charge » couvrent le total du processus ou du conteneur indiqué. La colonne hors heap donne l'ordre de grandeur en charge, y compris les caches ou processus associés. Pour les services sans JVM, toute la consommation relève de cette colonne. Pour les JVM Spark, la valeur initiale reste déterminée par la JVM. Le risque indiqué porte sur l'épuisement du heap ou du plafond du conteneur.

| Service ou processus | Heap initial / max | Hors heap en charge | Repos estimé | Charge estimée | Plafond du conteneur | CPU | Risque et rôle |
| --- | --- | ---: | ---: | ---: | --- | ---: | --- |
| Kafka 1, 2, 3 (chacun) | 192 / 320 | 110–250 | 260–400 | 380–570 | 640 chacun | 0,75 chacun | Moyen, élevé lors de rattrapages de réplication. Tous requis. |
| `kafka-init` | 32 / 192 | 50–100 | 60–130 pendant la tâche | 100–230 | 320 | 0,5 | Faible, ponctuel requis. |
| Cassandra | 512 / 512 | 180–440 | 580–750 | 700–950 | 1024 | 1 | Moyen à élevé en compaction ou sous pression native. Requis. |
| `cassandra-init` | — | 60–120 | 35–75 pendant la tâche | 60–120 | 192 | 0,5 | Faible, ponctuel requis. |
| Daemon `spark-master` | Auto / 256 | 60–140 | 180–310 | 220–360 | 1536 avec le driver batch | 1 partagé | Faible seul, requis. |
| Driver batch dans `spark-master` | Auto / 640 | 220–360 | 420–620 si lancé | 600–1000 | Inclus dans 1536 | Partagé avec le master | Élevé sur un batch volumineux. Requis au lancement du batch. |
| Daemon `spark-worker` | Auto / 256 | 70–150 | 170–300 | 220–340 | 2432 avec les executors | 2 partagés | Moyen avec les deux executors. Requis. |
| Executor Spark dans `spark-worker` (chacun) | Auto / 640 | 200–345 | 420–620 si lancé | 720–985 | Inclus dans 2432 | 1 cœur Spark | Élevé si backlog, état ou shuffle volumineux. Un par application. |
| Driver `streaming` | Auto / 640 | 240–380 | 500–730 | 680–1020 | 1152 | 1 | Élevé si plusieurs requêtes accumulent du retard. Requis. |
| `iceberg-init` ou `gold-check` (chacun) | Auto / 640 | 180–330 | 120–300 en montée | 520–970 | 1152 chacun | 0,75 chacun | Moyen au premier lancement d'Ivy. Ponctuels requis sur leur parcours. |
| Producteur | — | 55–120 | 35–70 | 55–120 | 160 | 0,5 | Moyen si Kafka ralentit et les tampons se remplissent. Requis. |
| API | — | 90–170 | 60–110 | 90–170 | 224 | 0,5 | Moyen sous accès concurrents. Nécessaire à la démo de l'historique. |
| PostgreSQL Airflow | — | 70–160 | 40–85 | 70–160 | 256 | 0,5 | Faible pour un DAG local. Requis pour Airflow. |
| Airflow | — | 700–1050 | 470–700 | 700–1050 | 1280 | 1 | Moyen à élevé pendant les migrations, le parsing ou le lancement d'une tâche. Requis. |
| Kafka UI | 64 / 256 | 110–194 | 170–320 | 300–450 | 512 | 0,5 | Moyen sur de gros résultats. Facultatif. |

Les sondes Kafka gardent la requête de disponibilité existante et limitent le heap de la JVM CLI à 128 Mio. Ce pic et le cache de fichiers restent dans le plafond du broker. Cassandra conserve 512 Mio de heap et fixe le plafond des buffers directs à 192 Mio. Ce plafond ne couvre pas toute sa mémoire native. PostgreSQL utilise 32 Mio de buffers partagés et 2 Mio par opération de travail. Airflow garde `LocalExecutor` et borne à un le parallélisme global, les tâches actives par DAG, le parsing et les workers web. Le DAG et ses contrôles restent en place.

Chaque lancement Spark utilise le même script. Spark 4.1.2 exige au minimum 450 Mio dans sa vérification de mémoire unifiée standard (300 Mio réservés × 1,5). Les drivers et executors sont réglés à 640 Mio chacun. Le worker annonce 1280 Mio de heap executor et deux cœurs. Chaque application peut utiliser un seul cœur et un seul executor dans la topologie locale. Le streaming peut ainsi rester actif pendant qu'un batch utilise le deuxième emplacement. Les heaps Spark ne bornent pas les processus Python. Le plafond de `spark-master` inclut le daemon et le driver batch lancé par `docker exec`. Les executors restent dans le plafond du worker. Les plafonds CPU Compose sont des quotas et leur somme peut dépasser les CPU visibles. [Calcul mémoire de Spark 4.1.2](https://github.com/apache/spark/blob/v4.1.2/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala) · [Spark Standalone](https://spark.apache.org/docs/4.1.2/spark-standalone.html)

## Totaux estimés par scénario

Les plages additionnent les estimations par processus actif. La borne haute est un cumul prudent, sensible aux I/O, à l'état Spark, à la taille des batchs et à la pression mémoire. Les plafonds sont dédupliqués par conteneur. Les tâches terminées (`restart: "no"`) retombent à zéro. Les builds et la première résolution Ivy peuvent créer des pics en dehors des hypothèses de régime établi.

| Scénario | Conteneurs ou processus ajoutés | Estimation Gio | Somme des plafonds Gio |
| --- | --- | ---: | ---: |
| Initialisation, palier Kafka | Trois brokers et vérification des topics | 1,21–1,89 | 2,19 |
| Initialisation, palier Cassandra | Brokers, Cassandra et son initialiseur | 1,86–2,71 | 3,06 |
| Initialisation, palier Spark et Iceberg | Kafka, Cassandra, master, worker, un executor et un driver ponctuel | 3,44–5,19 | 7,88 |
| Initialisation, palier Airflow | Kafka, Cassandra, daemons Spark, PostgreSQL et montée d'Airflow | 2,93–4,56 | 8,25 |
| Streaming normal | Kafka, Cassandra, Spark avec un executor, producteur, API, PostgreSQL et Airflow au repos | 4,26–6,36 | 9,75 |
| Streaming en même temps que le batch Airflow | Streaming, driver batch dans le master, deuxième executor et Airflow actif | 5,78–8,64 | 9,75 |
| Démonstration complète, batch et streaming à des moments distincts | Une application Spark à la fois. Estimation du palier streaming avec API et Airflow actifs | 4,49–6,70 | 9,75 |
| Bonus, pic avec batch concurrent | Démonstration avec les deux requêtes bonus, Kafka UI et batch concurrent. Surcoût Spark estimé à 200–480 Mio dans les mêmes conteneurs | 6,26–9,55 | 10,25 |

En démonstration, amorcer Gold puis terminer le batch et son contrôle avant de lancer le streaming. En exploitation quotidienne, les deux emplacements Spark autorisent la coexistence du batch et du streaming. La somme des quotas du socle simultané est de 9,75 CPU logiques. Sur l'i5, si les services sollicitent leurs quotas en même temps, ils se partagent les CPU réellement accessibles au moteur. Mesurer la mémoire et les temps de traitement dans ce cas. Le premier chargement des JAR, les builds d'images, les shuffles, un rattrapage Kafka et la compaction Cassandra doivent être testés séparément.

## Choisir les réglages

- **8 Go physiques.** Utiliser les valeurs légères de `infra/.env.example`, le socle métier et les paliers ciblés. Avec Windows et le plafond usuel de WSL2 à 50 % de la RAM, Docker peut n'avoir qu'environ 4 Gio. Le budget indique que **le socle simultané n'est pas réaliste dans ce cas**, a fortiori avec batch concurrent. Le démarrage par paliers permet de tester les composants. La compatibilité 8 Go de la démonstration complète reste à établir sur une machine représentative qui laisse davantage de mémoire au moteur. [Limite WSL2 par défaut](https://learn.microsoft.com/en-us/windows/wsl/wsl-config)
- **12 Gio physiques.** Partir des mêmes limites légères et conserver l'ordre de démarrage du README. Démarrer avec Kafka UI et les règles bonus désactivées. Après la mesure de Docker et Windows, exécuter la première démonstration avec le batch séparé. Les 2,20 Gio disponibles au diagnostic sont sous le seuil de départ proposé ci-dessous. Refaire le relevé avant d'engager le premier palier.
- **Machine plus puissante.** Après mesure du profil léger, augmenter en même temps les budgets Spark et les plafonds de leurs conteneurs. Un exemple reproductible pour tester de plus gros batchs figure ci-dessous. Appliquer le même jeu de réglages à tous les appels Compose de la session. Conserver le nom du projet et les variables utilisées par les données existantes.

```powershell
# Valeurs de référence pour un .env antérieur à 02.6.
$env:SPARK_WORKER_MEMORY = '1280m'
$env:STREAM_TRIGGER = '2 seconds'
$env:PRODUCER_RATE = '25'
$env:STREAM_ENABLE_BONUS_RULES = 'false'
```

Les variables de la session surchargent `infra/.env` pour ces réglages. Une installation existante peut aussi éditer ces lignes dans son `.env` local, en préservant ses identifiants. Pour un essai plus puissant, ajouter les valeurs suivantes dans la même session.

```powershell
$env:SPARK_DAEMON_MEMORY = '320m'
$env:SPARK_DRIVER_MEMORY = '896m'
$env:SPARK_EXECUTOR_MEMORY = '896m'
$env:SPARK_WORKER_MEMORY = '1792m'
$env:SPARK_MASTER_MEMORY_LIMIT = '2048m'
$env:SPARK_WORKER_MEMORY_LIMIT = '3328m'
$env:SPARK_STREAMING_MEMORY_LIMIT = '1536m'
$env:SPARK_INIT_MEMORY_LIMIT = '1536m'
$env:AIRFLOW_MEMORY_LIMIT = '1536m'
```

Garder au moins deux emplacements dans `SPARK_WORKER_CORES` et au moins deux fois le heap executor dans `SPARK_WORKER_MEMORY` pour la coexistence. Augmenter le plafond du worker en tenant compte du daemon, des deux executors et de leur mémoire native et Python. Après un changement de valeurs, valider le modèle Compose avec `config --quiet` avant toute recréation. La valeur historique `SPARK_WORKER_MEMORY=2g` annonce plus de heap que les lanceurs PayTanja n'utilisent avec deux executors de 640 Mio. Le réglage léger explicite est `1280m`.

## Débit, latence et options

Le socle lance les règles montant anormal et rafale. `STREAM_ENABLE_BONUS_RULES=true` ajoute voyage impossible et commerçant à risque, avec leurs groupes Kafka et checkpoints existants. Après une pause, ces deux requêtes reprennent depuis leurs checkpoints si les offsets sont encore disponibles. Avant de les réactiver après une longue pause, vérifier la rétention Kafka et le retard à rattraper. Kafka UI se lance explicitement avec son profil `kafka-ui` et le service `kafka-ui`. Les autres bonus pourront être isolés lors de leur implémentation.

Les valeurs cibles de test sont 25 transactions produites par seconde et un déclenchement toutes les 2 secondes. Le débit utile doit être mesuré à au moins 20 transactions effectivement consommées par seconde, avec les offsets et les métriques Spark. Mesurer la latence entre la transaction et l'alerte Kafka, séparément pour les deux règles. Le temps de microbatch, les accès Iceberg et Cassandra, le retard Kafka et le watermark peuvent dominer la latence. En particulier, la règle de rafale actuelle en mode append attend la clôture de la fenêtre par le watermark. Le réglage de 2 secondes ne suffit donc pas pour prouver une latence inférieure à 5 secondes. La correction métier de la rafale est prévue à l'étape 04.

## Mesures à exécuter en 02.7

Prendre un relevé Windows avant le lancement du moteur, puis au repos du moteur et après chaque palier du README. Les commandes Docker ci-dessous sont destinées à 02.7, une fois le moteur disponible. Lancer les builds un à la fois et garder un relevé actif pendant les builds, l'initialisation des topics, la première résolution Ivy et la montée d'Airflow.

```powershell
$dc = @('compose', '--env-file', 'infra/.env', '-f', 'infra/docker-compose.yaml',
        '--profile', 'kafka', '--profile', 'airflow', '--profile', 'pipeline', '--profile', 'kafka-ui')

function Get-PaytanjaHostMemory {
    $win = Get-CimInstance Win32_OperatingSystem
    [pscustomobject]@{
        Heure = Get-Date -Format o
        WindowsVisibleGiB = [math]::Round($win.TotalVisibleMemorySize / 1MB, 2)
        WindowsDisponibleGiB = [math]::Round($win.FreePhysicalMemory / 1MB, 2)
    }
    Get-Process -Name vmmemWSL, vmmem -ErrorAction SilentlyContinue |
        Select-Object Name, Id, @{n='WorkingSetGiB'; e={[math]::Round($_.WorkingSet64 / 1GB, 2)}}
}

Get-PaytanjaHostMemory
docker info --format 'RAM moteur (octets)={{.MemTotal}} CPU logiques={{.NCPU}} cgroup={{.CgroupVersion}}'
docker @dc ps -a
$all = @(docker @dc ps -a -q)
if ($all.Count -gt 0) {
    $fmt = '{{.Name}} RAM={{.HostConfig.Memory}} NanoCPUs={{.HostConfig.NanoCpus}} Etat={{.State.Status}} OOM={{.State.OOMKilled}} Exit={{.State.ExitCode}} Restarts={{.RestartCount}}'
    docker inspect --format $fmt @all
}
```

Dans un second terminal PowerShell, définir le même `$dc` et la même fonction. Échantillonner chaque palier pendant 10 minutes ou jusqu'à la fin de la tâche. Arrêter la boucle avec Ctrl+C au besoin. Pour les tâches trop brèves pour l'échantillonnage, relever, si disponible, le maximum du cgroup avant sa disparition (`memory.peak` pour cgroup v2). Observer aussi la VM pendant les builds, car leurs pointes peuvent échapper à `docker stats`.

```powershell
$fin = (Get-Date).AddMinutes(10)
while ((Get-Date) -lt $fin) {
    Get-PaytanjaHostMemory
    $running = @(docker @dc ps --status running -q)
    if ($running.Count -gt 0) {
        docker stats --no-stream --format '{{.Name}} CPU={{.CPUPerc}} RAM={{.MemUsage}} pct={{.MemPerc}} PIDs={{.PIDs}}' @running
    }
    Start-Sleep -Seconds 5
}

# Pendant un essai Spark, relever les ressources totales et utilisées du worker.
$masterJson = Invoke-RestMethod 'http://localhost:8080/json/' -TimeoutSec 5
$masterJson | Select-Object status, aliveworkers, cores, coresused, memory, memoryused
$masterJson.workers | Select-Object id, state, cores, coresused, memory, memoryused
docker @dc exec -T spark-master cat /proc/meminfo |
    Select-String '^(MemTotal|MemAvailable|SwapTotal|SwapFree):'

# cgroup v2, pendant la tâche et aussi près que possible de sa fin.
$service = 'iceberg-init'
docker @dc exec -T $service cat /sys/fs/cgroup/memory.peak
```

Adapter 8080 si le port hôte du master est personnalisé. Les compteurs Spark concernent les ressources annoncées et attribuées. `docker stats` retranche une partie du cache sous Linux, tandis que le working set de `vmmemWSL` couvre aussi les autres distributions WSL2. Comparer les séries séparément. Pour les pics courts, `docker events --filter event=oom` permet de relever les événements pendant l'essai. Consigner pour chaque palier l'heure, les services actifs, le maximum par service, la mémoire Windows disponible, les OOM, les redémarrages et le résultat de la tâche. [Mesure Docker](https://docs.docker.com/reference/cli/docker/container/stats/)

### Critères d'arrêt et arrêt propre

- Démarrer le premier palier avec au moins **2,5 Gio disponibles sous Windows**. Pour ajouter un service ou un batch, tenir compte de sa charge attendue et conserver **0,75 Gio de marge dans la VM** et **1,5 Gio sous Windows**. Mesurer avant de lancer le suivant.
- Interrompre la montée en charge si Windows reste sous **1,5 Gio disponibles** ou si `MemAvailable` de la VM reste sous **0,75 Gio** pendant trois relevés consécutifs. Arrêter le producteur dès que Windows passe sous **1 Gio**, qu'un conteneur est `OOMKilled`, qu'un redémarrage inattendu apparaît ou qu'un service dépasse **90 % de son plafond** sur trois relevés. Examiner aussi le swap, les retards Spark et les healthchecks avant de reprendre.
- Pour un arrêt normal, arrêter le producteur, laisser le streaming traiter le retard et attendre la fin des tâches Airflow et Spark en cours. En cas de saturation, arrêter le streaming après le producteur sans attendre le drainage complet. Vérifier les états avant de conclure.

```powershell
docker @dc stop -t 60 producer
docker @dc stop -t 90 streaming
docker @dc stop -t 60 airflow
docker @dc stop -t 60 kafka-ui api airflow-postgres
docker @dc stop -t 60 spark-worker spark-master cassandra kafka-1 kafka-2 kafka-3
docker @dc ps -a
```

`stop` garde les conteneurs, les volumes et les checkpoints. Cibler les services réellement démarrés. Après un arrêt sous pression, vérifier l'état du dernier batch, des checkpoints, des offsets et des snapshots avant de reprendre.
