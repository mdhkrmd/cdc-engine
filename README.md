# CDC Engine (`cdc-engine`)

Stack runtime CDC berbasis **Podman Compose** (kompatibel SELinux) yang menjalankan:
- **Kafka 3.9.0 (KRaft)** — default `PLAINTEXT` (`kafka:9093` internal, `<host>:19092` external)
- **Kafka Connect (Debezium 3.4.1)** — port `8083`, dilengkapi JDBC Sink, SQL Server JDBC, PostgreSQL JDBC, ClickHouse Sink/JDBC, `FileConfigProvider`, dan custom SMT `JsonDebeziumFlatten`
- **Schema Registry 8.0.0** — port `8084` (container `8081`, bisa diubah via `SCHEMA_REGISTRY_PORT`)
- **Kafka UI** — port `8082` (container `8080`, bisa diubah via `KAFKA_UI_PORT`)

## Prasyarat

- Linux dengan Podman & `podman compose` (SELinux aktif tetap didukung via flag `:z` dan `userns_mode: keep-id`).
- Port `8082`, `8083`, `8084`, dan `19092` tersedia.
- Koneksi internet saat build image `kconnect` (mengunduh plugin Confluent Hub, JDBC driver, dan Gradle build SMT).

## Persiapan & Menjalankan (Mode PLAINTEXT)

```bash
cd /path/to/CDC/cdc-engine

# 1. Buat network bersama (cukup sekali)
podman network exists cdc_kafka_net || podman network create cdc_kafka_net

# 2. Pastikan folder upload bersama dari dashboard sudah ada
mkdir -p ../unem-cdc-dashboard/uploads/connect-secrets

# 3. Salin dan sesuaikan .env (isi KAFKA_ADVERTISED_HOST dengan IP/hostname server)
cp .env.example .env

# 4. Build dan jalankan semua service
podman compose up --build -d
```

## Verifikasi Service

```bash
podman compose ps
podman compose logs -f kconnect
curl -s http://localhost:8083/connectors
curl -s "http://localhost:8083/connector-plugins?connectorsOnly=false" | grep JsonDebeziumFlatten
```

Endpoint:
- Kafka UI: `http://<SERVER_IP>:8082`
- Schema Registry: `http://<SERVER_IP>:8084`
- Kafka Connect REST API: `http://<SERVER_IP>:8083`
- Kafka internal listener: `kafka:9093`
- Kafka external listener: `<KAFKA_ADVERTISED_HOST>:19092`

## Mengaktifkan SSL / SASL (Opsional, Tahap Berikutnya)

Jika nanti ingin mengaktifkan listener `SASL_PLAINTEXT (9094)`, `SSL (9095)`, dan `SASL_SSL (9096)`:

1. Generate sertifikat dev ke `./secrets`:
   ```bash
   cd ../unem-cdc-dashboard
   ./scripts/generate-dev-kafka-certs.sh
   ```
2. Isi `KAFKA_SASL_JAAS_CONFIG` di `cdc-engine/.env`.
3. Jalankan dengan file override:
   ```bash
   cd ../cdc-engine
   podman compose -f docker-compose.yml -f docker-compose.ssl.yml up -d
   ```

`FileConfigProvider` sudah aktif secara default di `kconnect`, sehingga config connector bisa memakai referensi seperti:
```text
${file:/kafka/secrets/source.properties:sasl.jaas.config}
${file:/kafka/secrets/source.properties:truststore.password}
```

## Menghentikan Service

```bash
podman compose down
```
