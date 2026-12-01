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
