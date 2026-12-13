    docker compose --env-file infra/.env -f infra/docker-compose.yaml up -d

## Benchmark de latence Spark et Flink SQL

Le benchmark compare la règle Risky Merchant sur des campagnes isolées. La configuration, les tests et le rejeu sont préparés. Les validations à l’exécution et les résultats expérimentaux restent à réaliser.

- [Architecture et protocole](docs/latency-benchmark.md)
- [Guide d’exécution pour Saber](docs/benchmark-tests.md)
