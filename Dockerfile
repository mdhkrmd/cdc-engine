# ARG DEBEZIUM_VERSION=3.2.1

# FROM quay.io/debezium/connect:${DEBEZIUM_VERSION}

# # Install PostgreSQL JDBC Driver
# USER root
# RUN cd /kafka/connect && \
#     mkdir -p jdbc-sink && \
#     cd jdbc-sink && \
#     curl -o postgresql.jar https://jdbc.postgresql.org/download/postgresql-42.7.4.jar

# # Install Debezium JDBC Sink Connector (compatible version)
# RUN cd /kafka/libs && \
#     curl -L -o debezium-connector-jdbc-3.2.1.Final.jar \
#     https://repo1.maven.org/maven2/io/debezium/debezium-connector-jdbc/3.2.1.Final/debezium-connector-jdbc-3.2.1.Final.jar

# # Install SQL Server JDBC Driver dan Connector
# RUN cd /kafka/libs && \
#     curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

# # Install SQL Server JDBC Driver dan Connector
# RUN cd /kafka/connect/debezium-connector-sqlserver && \
#     curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

# USER kafka

# ===========

ARG DEBEZIUM_VERSION=3.4.1
ARG CONFLUENT_VERSION=8.0.0
ARG CLICKHOUSE_KAFKA_CONNECT_VERSION=1.3.1
ARG JDBC_SINK_VERSION=3.4.1.Final
ARG OPENLINEAGE_VERSION=3.4.1.Final
FROM confluentinc/cp-kafka-connect:${CONFLUENT_VERSION} AS cp
ARG CONFLUENT_VERSION
ARG CLICKHOUSE_KAFKA_CONNECT_VERSION
RUN confluent-hub install --no-prompt clickhouse/clickhouse-kafka-connect:v${CLICKHOUSE_KAFKA_CONNECT_VERSION}
FROM quay.io/debezium/connect:${DEBEZIUM_VERSION}
ARG JDBC_SINK_VERSION
ARG OPENLINEAGE_VERSION
# Install PostgreSQL JDBC Driver
USER root
RUN cd /kafka/connect && \
    mkdir -p jdbc-sink && \
    cd jdbc-sink && \
    curl -o postgresql.jar https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
# Install Debezium JDBC Sink Connector (compatible version)
RUN cd /kafka/libs && \
    curl -L -o debezium-connector-jdbc-${JDBC_SINK_VERSION}.jar \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-jdbc/${JDBC_SINK_VERSION}/debezium-connector-jdbc-${JDBC_SINK_VERSION}.jar
# Install Debezium OpenLineage integration libraries
RUN cd /tmp && \
    curl -L -o debezium-openlineage-core-libs.tar.gz \
    https://repo1.maven.org/maven2/io/debezium/debezium-openlineage-core/${OPENLINEAGE_VERSION}/debezium-openlineage-core-${OPENLINEAGE_VERSION}-libs.tar.gz && \
    mkdir -p /tmp/debezium-openlineage && \
    tar -xzf debezium-openlineage-core-libs.tar.gz -C /tmp/debezium-openlineage && \
    copied=0; \
    plugin_copied=0; \
    for jar in /tmp/debezium-openlineage/*.jar /tmp/debezium-openlineage/*/*.jar /tmp/debezium-openlineage/*/*/*.jar /tmp/debezium-openlineage/*/*/*/*.jar; do \
      if [ -f "$jar" ]; then \
        cp "$jar" /kafka/libs/; \
        for plugin_dir in /kafka/connect/debezium-connector-* /kafka/connect/jdbc-sink; do \
          if [ -d "$plugin_dir" ]; then \
            cp "$jar" "$plugin_dir/"; \
            plugin_copied=$((plugin_copied + 1)); \
          fi; \
        done; \
        copied=$((copied + 1)); \
      fi; \
    done; \
    test "$copied" -gt 0 && \
    test "$plugin_copied" -gt 0 && \
    rm -rf /tmp/debezium-openlineage /tmp/debezium-openlineage-core-libs.tar.gz
# Install SQL Server JDBC Driver dan Connector
RUN cd /kafka/libs && \
    curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar
# Install SQL Server JDBC Driver dan Connector
RUN cd /kafka/connect/debezium-connector-sqlserver && \
    curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar
# Tambahan ClickHouse connector dari stage Confluent Hub
COPY --from=cp --chown=kafka:kafka /usr/share/confluent-hub-components/clickhouse-clickhouse-kafka-connect /kafka/connect/clickhouse
USER kafka
