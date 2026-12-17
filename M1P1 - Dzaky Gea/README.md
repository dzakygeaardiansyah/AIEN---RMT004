# Milestone P1M1 — Pipeline Data Omnichannel Retail (Bronze → Silver → Gold)

Pipeline data lokal untuk perusahaan retail omnichannel. Pipeline membaca data mentah dari data lake
(Google Drive), memuatnya ke PostgreSQL lewat tiga layer (Bronze, Silver, Gold), membuktikan hasilnya
dengan quality gate dan reconciliation, lalu menyediakan tabel `gold.*` untuk NL-to-SQL engine dan UI.
Seluruh pipeline diorkestrasi oleh Airflow (`dags/dag.py`).

```text
Google Drive data lake -> data/raw/ -> Bronze -> Silver -> quality gate -> Gold -> NL-to-SQL engine + UI
```

## Isi repository

Repository ini hanya berisi artefak implementasi. Komponen lain (Gold contract `gold.sql`, `shared/db.py`,
engine, UI, `docker-compose.yml`) berasal dari proyek starter yang disediakan.

```text
dags/dag.py                        DAG Airflow (entrypoint pipeline)
database/schemas/bronze.sql        Bronze: source evidence immutable
database/schemas/silver.sql        Silver: silver.records + 19 tabel typed
database/schemas/ops.sql           Metadata run, task, dan quality check
pipelines/common.py                Validasi raw, kontrak sumber, pencatatan run
pipelines/bronze/build_bronze.py   Load Bronze
pipelines/silver/build_silver.py   Normalisasi, dedup, validasi, rejection
pipelines/quality_gate.py          Quality gate di antara Silver dan Gold
pipelines/gold/build_gold.py       Lima tabel Gold + reconciliation
evidence/                          Screenshot Airflow dan contoh query engine
```

## Cara menjalankan

Prasyarat: Docker dan Docker Compose, serta folder proyek lengkap (starter + file repository ini).

1. **Siapkan data.** Unduh seluruh isi folder Google Drive ke `data/raw/` dengan struktur
   `operational/`, `events/`, `inventory/`, dan `reference/` (19 file). `manifest.json` tidak diperlukan.
2. **Jalankan layanan.**
   ```bash
   docker compose up -d --build
   ```
   Layanan yang menyala: PostgreSQL (`5432`), Airflow (`8080`), NL-to-SQL API (`8000`), UI (`8501`).
3. **Buka Airflow** di `http://localhost:8080`, user `admin`. Ambil password dengan:
   ```bash
   docker compose exec airflow cat /opt/airflow-home/standalone_admin_password.txt
   ```
4. **Jalankan DAG** `omnichannel_retail_p1m1`: aktifkan (unpause), lalu Trigger. DAG tidak berjadwal, jadi
   harus dipicu manual. Pipeline selesai dalam sekitar 2 menit; ketujuh task harus hijau.
5. **Cek hasil** di PostgreSQL:
   ```bash
   docker compose exec postgres psql -U retail -d retail_analytics -c "SELECT COUNT(*) FROM gold.order_360"
   ```
6. **Coba analisis** di UI `http://localhost:8501`. Contoh pertanyaan ada di `evidence/sample_engine_queries.md`.

Menjalankan ulang DAG aman: Bronze, Silver, dan Gold menghasilkan data yang sama tanpa penggandaan.
Untuk mulai dari database kosong gunakan `docker compose down -v` (menghapus data database).

> Jangan meng-upload `.env`, API key, atau password database ke GitHub.

## Tahapan DAG

```text
validate_raw -> initialize_schemas -> load_bronze -> build_silver -> quality_gate -> build_gold -> validate_gold_and_record
```

Satu `pipeline_run_id` dibagikan ke semua tahap. Status, jumlah record, dan error setiap task dicatat di
schema `ops`. Jika quality gate gagal, Gold tidak dibangun.

## Desain per layer

**Bronze** menyimpan payload asli (JSONB) apa adanya, lengkap dengan nama file, nomor baris, source record id,
checksum, dan run. Tidak ada join, dedup, atau metrik di layer ini. Record invalid dan duplikat tetap tersimpan.

**Silver** terdiri dari:
- `silver.records`: semua record yang diterima, dengan lineage ke Bronze.
- 19 tabel typed, satu per sumber data (mis. `silver.orders`, `silver.order_items`, `silver.payment_events`),
  dengan tipe `timestamptz`, `numeric`, `integer`, `date`, serta primary key, foreign key, dan check
  `quantity >= 0` yang ditegakkan PostgreSQL.
- `silver.rejected_records`: record yang ditolak beserta kode alasan (`DUPLICATE`, `MISSING_ORDER`,
  `MISSING_PRODUCT`, `NEGATIVE_QUANTITY`, `REFUND_WITHOUT_CAPTURED_PAYMENT`, dan lainnya).

Aturan utama: timestamp dinormalisasi ke UTC; duplikat dipilih deterministik (versi terbaru menang, hash
konten sebagai pemutus); status di-uppercase; referensi ke customer, product, order, dan promotion
divalidasi. Refund untuk order tanpa payment captured ditolak, sehingga order batal tidak menghasilkan
revenue negatif.

**Gold** (kontrak di `gold.sql`, tidak diubah) dibangun hanya dari Silver, dengan grain tetap:

| Tabel | Grain |
|---|---|
| `gold.order_360` | satu baris per order |
| `gold.customer_daily` | satu customer per tanggal |
| `gold.product_daily` | satu product per tanggal |
| `gold.channel_campaign_daily` | satu tanggal, channel, dan campaign |
| `gold.executive_kpis_daily` | satu tanggal bisnis |

Nilai level order (promo, ongkir, refund) dialokasikan ke baris item secara proporsional dengan
pembulatan yang menjaga jumlah, sehingga tidak terjadi fact multiplication.

## Quality gate dan reconciliation

Quality gate (17 check) berjalan antara Silver dan Gold dan memblokir Gold jika gagal. Isinya antara lain:
business key unik, referensi order/product/customer valid, kuantitas tidak negatif, payment captured sama
dengan nilai order, refund tidak melebihi payment captured, kelengkapan Bronze vs Silver, dan kesesuaian
tabel typed dengan `silver.records` (jumlah baris dan total nilai). Satu check berstatus warning (order
CANCELLED yang masih punya payment captured) dan tidak memblokir.

Setelah Gold dibangun, lebih dari 20 reconciliation membandingkan setiap tabel Gold dengan nilai yang
dihitung independen dari Silver (jumlah order, unit, diskon, payment, refund, net revenue, spend,
inventory, support contact, dan unit refund). Semua hasil tercatat di `ops.quality_checks`.

## Definisi metrik (asumsi kerja)

README tugas tidak mendefinisikan beberapa metrik, sehingga definisi berikut ditulis eksplisit di docstring
`pipelines/gold/build_gold.py`:

- **resolved order**: order dengan status selain `PLACED` dan `PENDING`; penyebut `return_rate`.
- **refund_rate**: order dengan refund selesai / order dengan payment captured.
- **support_contact_rate**: tiket support yang dibuat pada hari itu / order pada hari itu (bisa lebih dari 1).
- **active_customers**: customer unik dengan minimal satu order pada hari itu.
- **data_freshness_utc**: timestamp event bisnis terbaru di Silver.
- **refunded_units**: data refund hanya berisi nominal, sehingga unit diturunkan dari nominal secara
  proporsional dan dibagi ke baris order dengan metode largest-remainder.

## Hasil pada dataset yang disediakan

| Layer | Hasil |
|---|---|
| Bronze | 158.770 record dimuat |
| Silver | 156.251 diterima, 2.519 ditolak (termasuk 1.988 duplikat) |
| Gold | 10.000 order, 11.334 customer-day, 7.200 product-day, 2.602 baris campaign, 90 hari KPI |

## Catatan

- Neon hanya berisi sample Gold untuk demo; Bronze dan Silver tidak pernah diunggah ke Neon.
- Di `docker-compose.yml` bawaan, engine memakai `NL2SQL_PROVIDER: mock`. Untuk LLM sungguhan, atur sesuai
  `engine/README.md`.
