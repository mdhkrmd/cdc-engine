# CDC Engine Lineage

## Panduan `docker compose up`

Dokumen ini menjelaskan cara menjalankan stack Kafka, Kafka Connect, Schema Registry, dan Kafka UI menggunakan Docker Compose.

### Prasyarat

- Docker Engine sudah terpasang.
- Docker Compose plugin sudah tersedia dan bisa dijalankan dengan `docker compose version`.
- Port `19092`, `8080`, `8081`, dan `8083` tidak sedang dipakai service lain.
- Koneksi internet tersedia saat build image `kconnect`, karena `Dockerfile` mengunduh dependency tambahan.

### Persiapan sebelum menjalankan

1. Masuk ke root project ini.

   ```bash
   cd /home/andhika/Python/Data\ Engineering/cdc-engine-lineage
   ```


2. Periksa nilai `KAFKA_ADVERTISED_LISTENERS` di [docker-compose.yml](/home/andhika/Python/Data%20Engineering/cdc-engine-lineage/docker-compose.yml).

   Default dev memakai `EXTERNAL://localhost:19092`. Jika diakses dari server lain, gunakan IP publik atau DNS yang memang mengarah ke host Docker.

3. Untuk simulasi SSL/SASL_SSL, generate secret dev dari repo dashboard:

   ```bash
   cd /home/andhika/Python/Data\ Engineering/unem-cdc-dashboard
   ./scripts/generate-dev-kafka-certs.sh
   ```

   Script ini membuat JKS dan file ConfigProvider `source.properties`/`target.properties` di folder `secrets`. Container Connect me-mount folder ini ke `/kafka/secrets`, jadi path UI harus memakai path container seperti `/kafka/secrets/source.truststore.jks`.

### Menjalankan container

Untuk build image `kconnect` lalu menjalankan semua service di background:

```bash
docker compose up --build -d
```

Jika ingin melihat log langsung di terminal tanpa mode background:

```bash
docker compose up --build
```

### Verifikasi service

Periksa status container:

```bash
docker compose ps
```

Lihat log seluruh service:

```bash
docker compose logs -f
```

Endpoint yang tersedia setelah container aktif:

- Kafka UI: `http://localhost:8080`
- Schema Registry: `http://localhost:8081`
- Kafka Connect REST API: `http://localhost:8083`
- Kafka external listener: `localhost:19092`
- Kafka internal listener: `kafka:9093`
- Kafka SASL_PLAINTEXT listener: `kafka:9094`
- Kafka SSL listener: `kafka:9095`
- Kafka SASL_SSL listener: `kafka:9096`

Kafka Connect dev stack sudah mengaktifkan FileConfigProvider. Reference yang bisa dipakai di connector config:

```text
${file:/kafka/secrets/source.properties:sasl.jaas.config}
${file:/kafka/secrets/source.properties:truststore.password}
${file:/kafka/secrets/target.properties:sasl.jaas.config}
${file:/kafka/secrets/target.properties:truststore.password}
```

Untuk fitur upload JKS dari UI, Kafka Connect juga me-mount `../unem-cdc-dashboard/uploads/connect-secrets` sebagai `/kafka/secrets/uploads:ro`. Buat directory ini di repo dashboard sebelum recreate stack jika belum ada.

### Menghentikan service

Hentikan dan hapus container:

```bash
docker compose down
```

Jika ingin sekalian menghapus volume yang dibuat Docker:

```bash
docker compose down -v
```

### Troubleshooting singkat

- Jika build `kconnect` gagal, cek koneksi internet karena image ini mengunduh plugin dan JDBC driver saat build.
- Jika ada error port conflict, ubah mapping port di [docker-compose.yml](/home/andhika/Python/Data%20Engineering/cdc-engine-lineage/docker-compose.yml).
