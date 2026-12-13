FROM apache/flink:2.3.1-scala_2.12-java17@sha256:77d5d88902b5a8e48442b5ceb9ce6d4118c0f041cfb1cdeac6f447dabb649623

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl python3 \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o flink -g flink /opt/flink/checkpoints

# The Flink distribution already provides flink-json and the raw format.
RUN set -eu; \
    test -s /opt/flink/lib/flink-json-2.3.1.jar; \
    jar=flink-sql-connector-kafka-5.1.0-2.3.jar; \
    curl --fail --silent --show-error --location --retry 3 \
      "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/$jar" \
      --output "/opt/flink/lib/$jar"; \
    printf '%s  %s\n' '233845d42da533e613f4cb15f759858481cf3bfe' "/opt/flink/lib/$jar" | sha1sum -c -

COPY benchmark/__init__.py benchmark/watchlist.py benchmark/flink_sql.py /opt/paytanja/benchmark/
COPY streaming/__init__.py streaming/parsing.py /opt/paytanja/streaming/
COPY streaming/rules/__init__.py streaming/rules/predicates.py /opt/paytanja/streaming/rules/
COPY infra/flink/risky-merchant.sql /opt/paytanja/infra/flink/risky-merchant.sql

ENV PYTHONPATH=/opt/paytanja \
    PYTHONDONTWRITEBYTECODE=1
USER flink
