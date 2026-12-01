# Cassandra dans PayTanja

## Configuration locale implémentée

Compose utilise un nœud Cassandra 5.0.9 dans `dc_tanger`. La tâche `cassandra-init` vérifie le datacenter réellement annoncé, applique [le schéma CQL](../storage/cassandra/schema.cql) et vise le keyspace configuré par `CASSANDRA_KEYSPACE`, avec `paytanja` par défaut. Elle crée les objets absents. Pour un keyspace existant, elle vérifie la stratégie, le facteur de réplication et le réglage `durable_writes` avant de créer une éventuelle table manquante. Une configuration incompatible fait échouer l'initialisation avec les métadonnées observées.

`NetworkTopologyStrategy` place les réplicas par datacenter et tient compte des racks. En local, le facteur de réplication `dc_tanger: 1` stocke une seule copie. Les lectures et écritures de transactions utilisent `LOCAL_ONE`, qui requiert une réponse d'un réplica local. Une panne du nœud rend donc ce stockage indisponible. [Architecture et réplication Cassandra](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)

`transactions_by_card` partitionne sur `card_id`. Dans une partition, `event_timestamp DESC` place les transactions les plus récentes en premier, et `transaction_id ASC` départage les timestamps égaux. La requête préparée sélectionne une carte avec `WHERE card_id = ? LIMIT 20`. L'API utilise la même clé et la même limite par défaut. Le volume `cassandra-data` est monté sous `/var/lib/cassandra`. [Requête CQL](../storage/cassandra/queries.cql) · [Modèle de la table](../storage/cassandra/schema.cql)

## Recommandations pour la production

Prévoir trois réplicas par datacenter, distribués sur des racks ou zones de panne distincts. Avec `LOCAL_QUORUM` en lecture et en écriture, deux réplicas locaux sur trois doivent répondre. Les quorums se recoupent dans le même datacenter et l'application tolère la perte d'un réplica local. Cette configuration augmente le coût des écritures et le temps de réponse par rapport à `LOCAL_ONE`. La réplication entre datacenters et le basculement doivent faire l'objet de tests dédiés. [Niveaux de cohérence Cassandra](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)

`LIMIT 20` borne les lignes renvoyées. L'historique peut continuer à grossir sur disque pour une carte très active. Suivre la taille maximale des partitions et définir une rétention fondée sur les besoins métier. Un TTL doit être évalué avec la stratégie de compaction et les tombstones. Si une partition par carte devient trop grande, tester un partitionnement temporel par carte et adapter la lecture des vingt dernières transactions aux périodes couvertes. [Modélisation Cassandra](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/data-modeling_rdbms.html)

## Inventaire et validation prévus en 02.7

Faire l'inventaire avant de recréer le conteneur. Utiliser le même nom de projet pour retrouver le volume d'origine. Si un ancien conteneur est arrêté, examiner ses montages et sa configuration avant de décider d'une remise en route. Le datacenter configuré dans Compose et celui inscrit dans les métadonnées peuvent différer sur un volume existant.

```powershell
$dc = @('compose', '--env-file', 'infra/.env', '-f', 'infra/docker-compose.yaml')
docker volume ls --filter 'label=com.docker.compose.volume=cassandra-data'
docker @dc ps -a cassandra
$cassandraId = docker @dc ps -a -q cassandra
if ($cassandraId) {
    docker inspect --format '{{range .Mounts}}{{println .Name .Destination}}{{end}}' $cassandraId
}
```

Sur le nœud déjà accessible, lancer les lectures suivantes avec le keyspace de l'installation. Vérifier un nœud `UN` dans `dc_tanger`, `release_version` à `5.0.9`, la réplication `NetworkTopologyStrategy` avec `dc_tanger: 1`, et l'existence et la taille de la table.

```powershell
$keyspace = 'paytanja' # Adapter si CASSANDRA_KEYSPACE est personnalisé.
docker @dc exec -T cassandra nodetool status
docker @dc exec -T cassandra cqlsh -e 'SELECT data_center, rack, release_version FROM system.local;'
docker @dc exec -T cassandra cqlsh -e "SELECT keyspace_name, replication, durable_writes FROM system_schema.keyspaces WHERE keyspace_name = '$keyspace';"
docker @dc exec -T cassandra cqlsh -e "SELECT table_name FROM system_schema.tables WHERE keyspace_name = '$keyspace';"
docker @dc exec -T cassandra nodetool tablestats "$keyspace.transactions_by_card"
```

Si l'inventaire révèle `dc1`, `datacenter1`, `SimpleStrategy` ou un autre écart, préserver le conteneur et les volumes. Sauvegarder les données et vérifier la restauration avant de choisir une procédure de migration compatible avec la topologie observée. Prévoir un essai isolé et comparer le schéma et les données avant toute reprise. L'initialisation PayTanja refuse ces configurations incompatibles. Une migration reste une opération à préparer séparément.

En 02.7, vérifier sur un environnement de test qu'une première initialisation et un rejeu se terminent avec succès, puis qu'une réplication incompatible fait échouer la tâche tout en laissant les objets existants intacts. Les essais de tri, de limite et de rejeu des écritures sont prévus à l'étape 05.
