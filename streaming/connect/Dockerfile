# Kafka Connect with the Confluent Avro converter (bundled in cp-kafka-connect) plus the
# Debezium PostgreSQL connector plugin fetched from Maven Central at build time.
ARG DEBEZIUM_VERSION=3.2.0.Final

FROM alpine:3.20 AS fetch
ARG DEBEZIUM_VERSION
RUN apk add --no-cache curl tar \
 && mkdir -p /plugins \
 && curl -fsSL "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
    | tar -xz -C /plugins

FROM confluentinc/cp-kafka-connect:8.0.0
COPY --from=fetch /plugins/ /usr/share/confluent-hub-components/
