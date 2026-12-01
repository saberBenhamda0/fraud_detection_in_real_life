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
| `pipeline` | Kafka, initialisation des topics, producteur et détection Spark |

Cassandra, son initialisation, l'API d'historique et le master et worker Spark sont sans profil. Pour un démarrage ciblé, indiquez les services à Compose par leur nom. Les scripts Bash `infra/airflow/scripts/airflow-start.sh` et `infra/airflow/scripts/airflow-stop.sh` ciblent Airflow et son PostgreSQL dans le projet configuré.

## Persistance et reprise d'une installation existante

Les services Spark partagent `warehouse` sous `/opt/warehouse`, `checkpoints` sous `/opt/checkpoints` et `ivy-cache` sous `/root/.ivy2`. Le catalogue Iceberg cible `file:///opt/warehouse/iceberg`. Chaque requête streaming dispose d'un sous-répertoire de checkpoint. Spark charge les mêmes chemins du warehouse et du cache Ivy quand Airflow soumet le batch dans `spark-master`.

Chaque broker Kafka utilise son propre volume `kafka-N-data` sous `/var/lib/kafka/data` pour les données et les métadonnées KRaft. Cassandra monte `cassandra-data` sous `/var/lib/cassandra`. PostgreSQL conserve les métadonnées Airflow dans `airflow-pg-data` sous `/var/lib/postgresql/data`, et Airflow conserve ses logs séparément dans `airflow-logs`.

Avant toute recréation d'une installation existante, inventoriez les conteneurs, les montages et les chemins effectivement utilisés par les applications.

- Conservez le nom du projet pour retrouver les mêmes volumes. Un autre nom sélectionne d'autres volumes. Pour réutiliser les métadonnées Airflow, conservez la clé Fernet et les identifiants PostgreSQL existants.
- Si Kafka écrivait hors de `/var/lib/kafka/data`, le nouveau réglage peut pointer vers un volume vide. Localisez et sauvegardez chaque stockage existant avant de recréer les brokers. Comparez le `cluster.id` et le `node.id` de chaque `meta.properties` à la configuration. Préservez l'association entre broker et volume, sans reformater le stockage.
- Si Spark écrivait dans `/warehouse/iceberg` ou `/checkpoints`, sauvegardez les données de chaque conteneur concerné avant de le recréer. Un catalogue Iceberg peut référencer les anciens chemins absolus. Vérifiez la lisibilité de ses snapshots et la compatibilité des checkpoints avant une reprise. Un déplacement de fichiers seul peut laisser des références Iceberg invalides ou faire redémarrer Spark sans ses offsets.

Après cet inventaire, vérifiez en environnement de test les droits d'écriture et la reprise avec les mêmes volumes. Contrôlez les offsets et le quorum Kafka, les snapshots Iceberg, les checkpoints Spark, la réutilisation des JAR Ivy et la conservation des données Cassandra et PostgreSQL.
