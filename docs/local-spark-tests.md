# Tests Spark locaux

## Versions et périmètre

Le projet utilise Python **3.12.10**, PySpark **4.1.2** et Eclipse Temurin JDK **21.0.13.1+2** (Windows x64). Apache Spark 4.1.2 prend en charge Java 17 et 21. Les tests utilisent le mode local et des DataFrames construits en mémoire, sans démarrer Docker, Kafka, Cassandra, Iceberg ni Airflow. [Documentation Apache Spark 4.1.2](https://spark.apache.org/docs/4.1.2/)

La fixture partagée dans `tests/conftest.py` démarre Spark à la demande avec `local[2]`, le nom `PayTanja-UnitTests`, le fuseau `UTC`, deux partitions de shuffle et l'interface Web désactivée. Elle arrête la session après le dernier test. Les tests du Producer s'exécutent indépendamment de cette fixture.

## Préparer le JDK sous Windows

Pour reproduire l'installation, prendre le ZIP Windows x64 `OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip` dans la publication officielle. Vérifier son empreinte avant de l'extraire. Le dossier choisi doit contenir `binjava.exe` à sa racine. [Publication Eclipse Temurin](https://github.com/adoptium/temurin21-binaries/releases/tag/jdk-21.0.13.1%2B2)

```powershell
Get-FileHash -Algorithm SHA256 -LiteralPath .\OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip
```

Empreinte attendue `bbebea1469996b276683c9299c227b294f85c847039c82633218186a4ad4fbf2`.

Depuis la racine du clone, sélectionner le JDK pour le terminal courant. Ajuster le chemin si le ZIP a été extrait ailleurs.

```powershell
$env:JAVA_HOME = 'C:\Projets\tools\jdk-21'
$env:Path = "$(Join-Path $env:JAVA_HOME 'bin');$env:Path"
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
Get-Command java
java -version
```

## Installer et exécuter les tests

Réutiliser le `.venv` du projet. Pour l'activer dans PowerShell, exécuter `.\.venv\Scripts\Activate.ps1`. Les commandes ci-dessous ciblent directement son interpréteur et fonctionnent aussi sans activation.

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-test.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -c "import pyspark; print(pyspark.__version__)"

.\.venv\Scripts\python.exe -m pytest tests/test_spark_environment.py -v
.\.venv\Scripts\python.exe -m pytest tests/test_generator.py tests/test_kafka_producer.py -v
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

Les smoke tests évaluent des résultats avec `collect()` et vérifient les imports des quatre fonctions de détection. Leurs décisions métier seront testées séparément.

## Dépannage Windows

Au premier diagnostic, `java` sur le `PATH` était en version 26 et `JAVA_HOME` pointait vers un JDK 17 absent. La sélection temporaire de Temurin 21 dans le terminal permet d'utiliser une version prise en charge et conserve la configuration Windows globale. `Get-Command java -All` et `Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe')` permettent de vérifier le chemin réellement utilisé.

L'API de téléchargement Adoptium a renvoyé HTTP 403. Le ZIP de la publication officielle sur GitHub a été récupéré par plages HTTP et son empreinte SHA-256 complète a été vérifiée avant extraction. Le JDK est installé hors du dépôt, dans `C:\Projets\tools\jdk-21`, avec le compte Windows courant.

L'archive officielle de PySpark 4.1.2 a été récupérée de la même manière après le blocage du téléchargement direct. Son empreinte SHA-256 `fa5d6159f700d0990a07f4f62df1b7449401dccee9cd7d5d6df8957530841602` a été vérifiée avant de la fournir à pip avec `-r requirements-test.txt`. Py4J 0.10.9.9 a été installé en tant que dépendance de PySpark. [Fichiers de publication PySpark 4.1.2](https://pypi.org/project/pyspark/4.1.2/#files)

Les cinq smoke tests ont réussi dans une session où `HADOOP_HOME` avait été retiré de l'environnement du processus pour vérifier le fonctionnement sans installation Hadoop externe. Spark a signalé l'absence de `winutils.exe` et de la bibliothèque Hadoop native, puis a exécuté les actions `collect()` sur les DataFrames en mémoire. Ces messages étaient des avertissements pendant cette validation.

Si un worker Python ne démarre pas, vérifier que `PYSPARK_PYTHON` pointe vers l'interpréteur du `.venv`, puis contrôler le message Spark et la résolution de `localhost`. Sur Windows, la JVM peut rester visible brièvement après la fin de pytest pendant le nettoyage des processus enfants.
