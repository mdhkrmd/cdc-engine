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

2. Pastikan file `openlineage.yml` ada di root project.

   Service `kconnect` melakukan bind mount file berikut:

   ```text
   ./openlineage.yml:/kafka/openlineage.yml:ro
   ```

   Jika file ini belum ada, `docker compose up` berpotensi gagal atau container `kconnect` tidak berjalan sesuai harapan.

3. Periksa nilai `KAFKA_ADVERTISED_LISTENERS` di [docker-compose.yml](/home/andhika/Python/Data%20Engineering/cdc-engine-lineage/docker-compose.yml).

   Saat ini nilainya masih hardcoded ke:

   ```text
   EXTERNAL://76.13.192.106:19092
   ```

   Ganti ke IP atau hostname host Docker yang benar.

   - Jika akses hanya dari mesin lokal, biasanya cukup gunakan `localhost:19092`.
   - Jika diakses dari server lain, gunakan IP publik atau DNS yang memang mengarah ke host tersebut.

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
- Jika `kconnect` gagal start, cek keberadaan dan isi `openlineage.yml`.
