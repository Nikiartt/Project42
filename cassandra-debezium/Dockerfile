# ---- stage 1: download the Debezium Cassandra connector (fat jar) ----
FROM alpine:3.20 AS download
ARG DEBEZIUM_VERSION=3.7.1.Final
RUN apk add --no-cache curl \
 && curl -fSL -o /debezium-connector-cassandra.jar \
    "https://repo1.maven.org/maven2/io/debezium/debezium-connector-cassandra-5/${DEBEZIUM_VERSION}/debezium-connector-cassandra-5-${DEBEZIUM_VERSION}-jar-with-dependencies.jar"

# ---- stage 2: Cassandra + connector ----
FROM cassandra:5.0
COPY --from=download /debezium-connector-cassandra.jar /debezium/debezium-connector-cassandra.jar
COPY config.properties application.conf logback.xml start.sh configure-cassandra.sh /debezium/

# strip Windows CRLF line endings, make scripts executable, enable CDC in cassandra.yaml
RUN sed -i 's/\r$//' /debezium/config.properties /debezium/application.conf /debezium/logback.xml /debezium/start.sh /debezium/configure-cassandra.sh \
 && chmod +x /debezium/start.sh /debezium/configure-cassandra.sh \
 && /debezium/configure-cassandra.sh

ENTRYPOINT ["/debezium/start.sh"]