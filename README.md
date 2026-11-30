# 🚌 TransJakarta Big Data Lab

<div align="center">

### Dari data GTFS mentah menjadi eksperimen penyimpanan Big Data yang terukur

**Bersihkan · Perbesar · Validasi · Bandingkan**

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Elasticsearch](https://img.shields.io/badge/Elasticsearch-eksperimen-005571?logo=elasticsearch&logoColor=white)
![Hadoop](https://img.shields.io/badge/HDFS%20%2B%20Spark-CSV%20%2F%20Parquet-E25A1C?logo=apachespark&logoColor=white)

</div>

> 📍 **Mulai di sini:** lihat [peta proyek](#-peta-proyek), ikuti [alur data](#-alur-data), atau lompat ke [cara menjalankan](#-mulai-menjalankan).

<details>
<summary><strong>🧭 Navigasi README</strong> — klik untuk membuka daftar bagian</summary>

- [Tentang proyek](#-tentang-proyek)
- [Peta proyek](#-peta-proyek)
- [Alur data](#-alur-data)
- [Grafik hasil](#-cuplikan-hasil)
- [Mulai menjalankan](#-mulai-menjalankan)
- [Direktori dan berkas](#-direktori-dan-berkas)
- [Metodologi dan batasan](#-metodologi-dan-batasan)
- [Pemecahan masalah](#-pemecahan-masalah)

</details>

## 🔎 Tentang proyek

Proyek ini mengevaluasi cara menyimpan dan membaca data **TransJakarta GTFS** pada beberapa skala. Dataset dibersihkan dan diperiksa, disimulasikan menjadi sekitar **10×** dan **100×**, lalu digunakan untuk membandingkan PostgreSQL, Elasticsearch, serta HDFS dengan Spark untuk membaca CSV dan Parquet.

Operasi yang diukur mencakup **COUNT**, **FILTER**, dan **agregasi/GROUP BY**. Hasil pengujian, validasi, analisis ukuran penyimpanan, serta grafik disimpan di repositori agar proses dan temuannya dapat ditelusuri.

### 🧰 Teknologi di dalamnya

| Teknologi | Perannya di proyek |
|---|---|
| Python, pandas, PyArrow | Persiapan/simulasi data dan skrip analisis |
| Jupyter Notebook | Profiling dan simulasi dataset 10×/100× |
| PostgreSQL | Penyimpanan relasional, query, validasi, dan benchmark |
| Elasticsearch | Ingest dokumen CSV, validasi, benchmark, dan pengukuran ukuran |
| Hadoop HDFS, Apache Spark | Penyimpanan berkas terdistribusi dan perbandingan CSV dengan Parquet |
| PowerShell, WSL Ubuntu | Menjalankan tugas PostgreSQL di Windows dan alur HDFS/Spark di Linux |

## 🗺️ Peta proyek

```mermaid
flowchart LR
    A["📦 Data mentah<br/>GTFS ZIP"] --> B["🔍 Profiling<br/>dan kualitas"]
    B --> C["🧹 Dataset bersih<br/>13 tabel CSV"]
    C --> D["🧪 Simulasi<br/>10× dan 100×"]
    C --> E["🐘 PostgreSQL"]
    C --> F["🔎 Elasticsearch"]
    C --> G["🗄️ HDFS<br/>CSV → Parquet"]
    D --> E
    D --> F
    D --> G
    E --> H["⏱️ Benchmark<br/>validasi & ukuran"]
    F --> H
    G --> H
    H --> I["📊 Perbandingan<br/>grafik & laporan"]
```

> 💡 Diagram Mermaid dapat diperbesar/dipindai pada GitHub. Bagian bertanda **▼** di README ini juga bisa dibuka dan ditutup.

## 🔄 Alur data

1. **Sumber** — arsip GTFS asli berada di `Data/1_Raw/`.
2. **Pemahaman data** — notebook profiling dan dokumen kualitas membantu mengidentifikasi struktur serta isu data.
3. **Pembersihan** — `Data/4_Clean/` memuat 13 tabel GTFS dalam bentuk CSV, salinan mentah yang dipertahankan, dan `shapes_master.csv` turunan.
4. **Ekspansi** — notebook simulasi menghasilkan skenario `10x` dan `100x`, serta laporan jumlah baris, ukuran, primary key, dan foreign key.
5. **Pemuatan dan eksperimen** — data diuji melalui PostgreSQL dan Elasticsearch; alur HDFS/Spark membandingkan CSV dengan Parquet.
6. **Ringkasan** — hasil benchmark digabungkan ke `Benchmark/Comparison/final_comparison.csv` dan grafik di `Benchmark/Comparison/graphs/`.

## 📊 Cuplikan hasil

Grafik di bawah berasal dari hasil yang tersimpan di repositori. Angka benchmark merupakan hasil eksperimen pada lingkungan lokal proyek ini—bukan jaminan kinerja di mesin atau konfigurasi lain.

<details open>
<summary><strong>📈 Lihat grafik benchmark</strong></summary>

**Perbandingan waktu operasi pada skala 100×**

![Waktu benchmark skala 100x](Benchmark/Comparison/graphs/runtime_100x.png)

**Waktu operasi pada dataset bersih**

![Waktu benchmark dataset bersih](Benchmark/Comparison/graphs/runtime_clean.png)

**Perbandingan ukuran penyimpanan**

![Perbandingan ukuran penyimpanan](Benchmark/Comparison/graphs/storage_comparison.png)

**Percepatan Parquet terhadap CSV**

![Percepatan Parquet](Benchmark/Comparison/graphs/parquet_speedup.png)

</details>

Pada hasil perbandingan yang tercatat, benchmark Spark skala **100×** menunjukkan Parquet sekitar **5,09×** lebih cepat untuk COUNT, **8,11×** untuk FILTER, dan **4,04×** untuk agregasi dibanding CSV. Hasil lengkap beserta waktu tiap pengulangan tersedia di [CSV perbandingan](Benchmark/Comparison/final_comparison.csv) dan laporan mentah per sistem di `Benchmark/`.

## 🚀 Mulai menjalankan

### 1. Persiapan

Lingkungan pada proyek mencakup Python 3.12, PostgreSQL 17, dan WSL Ubuntu untuk Hadoop/Spark. Perintah pada skrip HDFS mengasumsikan Hadoop, Spark, serta HDFS sudah dikonfigurasi. **Tidak ada satu berkas dependensi Python terpusat** seperti `requirements.txt`; kebutuhan pustaka mengikuti eksperimen yang dipilih.

Di PowerShell, buka direktori proyek:

```powershell
Set-Location "C:\Users\N7N0L\Documents\BIG DATA"
```

Siapkan pustaka untuk jalur PostgreSQL/Elasticsearch jika belum ada:

```powershell
python -m pip install pandas numpy psycopg2-binary elasticsearch python-dotenv
```

Untuk notebook dan visualisasi, gunakan Jupyter serta paket yang diperlukan notebook. Untuk HDFS, jalankan skrip Spark melalui `spark-submit` dari lingkungan WSL yang telah dikonfigurasi.

### 2. PostgreSQL

1. Pastikan server PostgreSQL berjalan dan database `transjakarta` tersedia.
2. Atur koneksi sesuai konfigurasi lokal; skrip Python meminta kredensial atau membacanya sesuai implementasinya.
3. Jalankan DDL, pemuatan, validasi, lalu benchmark sesuai kebutuhan. Detail skrip ada di [skrip PostgreSQL](Database/PostgreSQL/).

Contoh menjalankan rangkaian benchmark SQL dari PowerShell:

```powershell
& .\Scripts\run_postgresql_benchmark.ps1
```

Skrip ini mengasumsikan `psql.exe` tersedia di lokasi yang ditetapkan di dalam skrip. Sesuaikan `$PsqlPath` bila instalasi PostgreSQL Anda berada di lokasi lain. Hasil mentah ditulis ke `Benchmark/PostgreSQL/postgresql_benchmark_raw.txt`.

### 3. Elasticsearch

Konfigurasikan endpoint dan kredensial lokal untuk skrip di `Database/Elasticsearch/`. Jalankan pengujian koneksi, ingest, validasi, lalu benchmark. **Jangan menaruh password, API key, atau secret ke README/commit.** Berkas `.env` pada folder Elasticsearch bersifat konfigurasi lokal.

### 4. HDFS dan Parquet

Alur ini dijalankan dari WSL Ubuntu dan memakai Hadoop/Spark serta path HDFS yang dikonfigurasi di skrip. Panduan prasyarat dan langkah operasional yang lebih rinci ada di [README HDFS/Parquet](Database/HDFS_Parquet/README.md). Skrip skala khusus berada di direktori `scripts/10x/` dan `scripts/100x/`.

### 5. Membuat ulang grafik

```powershell
python .\Benchmark\Comparison\build_comparison.py
python .\Benchmark\Comparison\generate_graphs.py
```

Perintah ini membaca hasil benchmark yang tersedia dan membangun ulang CSV komparasi serta grafik. Sesuaikan hanya setelah memeriksa input dan lokasi output pada skrip.

## 🗂️ Direktori dan berkas

<details open>
<summary><strong>▼ Lihat peta direktori utama</strong></summary>

```text
.
├── Archive/                         Arsip dokumen dan artefak versi lama
├── Benchmark/                       Hasil mentah, ringkasan, dan grafik
│   ├── Comparison/                   Penggabungan hasil dan grafik akhir
│   ├── Elasticsearch/                Hasil benchmark/ukuran Elasticsearch
│   ├── HDFS/                         Hasil benchmark/ukuran HDFS
│   └── PostgreSQL/                   Hasil benchmark/ukuran PostgreSQL
├── Data/                             Dataset dan tahapan pengolahannya
│   ├── 1_Raw/                        Arsip GTFS sumber
│   ├── 2_Preparation/                Notebook profiling
│   ├── 3_Quality/                    Laporan pembersihan dan kualitas
│   ├── 4_Clean/                      Dataset GTFS hasil pembersihan
│   └── 5_Expansion/                  Dataset simulasi 10×/100× dan hasil validasi
├── Database/                         Skrip untuk tiga platform penyimpanan
│   ├── Elasticsearch/                Ingest, benchmark, koneksi, dan validasi
│   ├── HDFS_Parquet/                  Konversi, validasi, benchmark Spark/HDFS
│   └── PostgreSQL/                    DDL, load, query, benchmark, validasi
├── Report/                           Catatan teknis dan panduan eksekusi
└── Scripts/                          Skrip utilitas tingkat proyek
```

</details>

### `Data/` — perjalanan dataset

<details>
<summary><strong>▼ Rincian direktori data</strong></summary>

| Lokasi | Isi dan fungsi |
|---|---|
| `Data/1_Raw/` | `gtfs_raw.zip`, arsip sumber sebelum pengolahan. |
| `Data/2_Preparation/` | `profiling.ipynb`, notebook untuk mengeksplorasi/profiling dataset. |
| `Data/3_Quality/` | `laporan_cleaning.docx` dan `quality_report.xlsx`, dokumentasi pemeriksaan dan pembersihan. |
| `Data/4_Clean/gtfs_clean/csv/` | 13 tabel GTFS bersih: `agency`, `calendar`, `fare_attributes`, `fare_rules`, `frequencies`, `routes`, `shapes`, `stop_times`, `stops`, `ticketing_deep_links`, `ticketing_identifiers`, `transfers`, dan `trips`. |
| `Data/4_Clean/gtfs_clean/raw_original/` | Salinan berkas teks asli dari tabel GTFS untuk menjaga jejak sumber. |
| `Data/4_Clean/gtfs_clean/derived/` | `shapes_master.csv`, tabel turunan untuk data bentuk/rute. |
| `Data/4_Clean/` | `gtfs_clean.zip` dan README sumber dataset bersih. |
| `Data/5_Expansion/notebooks/` | `01_Simulation_10x.ipynb` dan `02_Simulation_100x.ipynb`, notebook simulasi skala data. |
| `Data/5_Expansion/10x/csv/`, `100x/csv/` | Tabel CSV hasil ekspansi untuk setiap skenario. |
| `Data/5_Expansion/results/10x/`, `100x/` | Ringkasan simulasi/ukuran dan hasil validasi jumlah baris, primary key, serta foreign key. |
| `Data/5_Expansion/results/postgresql_row_validation.csv` | Keluaran validasi baris PostgreSQL. |

</details>

### `Database/` — skrip per platform

<details>
<summary><strong>▼ PostgreSQL</strong></summary>

`Database/PostgreSQL/` berisi:

- `ddl_postgresql.sql` — membuat skema dan tabel untuk dataset bersih, 10×, dan 100×.
- `load_csv.py` — memuat CSV ke skema PostgreSQL.
- `benchmark_queries.sql`, `benchmark_postgre.py` — query dan pengukuran benchmark.
- `postgresql_storage_analysis.py`, `database_size.sql` — analisis ukuran basis data.
- `test_postgres.py` — pemeriksaan koneksi.
- `validate_all_tables.py` dan `validate_*.sql` — pemeriksaan tabel, ETL, constraint, indeks, serta orphan record.
- `analyze_all.sql`, `analyze_stats.sql` — statistik dan analisis tabel.
- `explain_analysis.sql`, `inspect_foreign_keys.sql` — rencana eksekusi dan relasi foreign key.
- `reset_data.sql` — mengosongkan data tabel dalam skema; **periksa isi skrip sebelum digunakan karena tindakan ini menghapus data**.

</details>

<details>
<summary><strong>▼ Elasticsearch</strong></summary>

`Database/Elasticsearch/` berisi skrip koneksi (`test_elasticsearch.py`), ingest CSV (`ingest_elasticsearch.py`), benchmark query (`benchmark_elasticsearch.py`), analisis ukuran penyimpanan, serta validasi indeks dan agregasi. Laporan JSON/CSV yang sudah dihasilkan turut disimpan di folder tersebut. Konfigurasi koneksi lokal berada di `.env`; jangan salin nilainya ke dokumentasi atau repositori publik.

</details>

<details>
<summary><strong>▼ HDFS dan Parquet</strong></summary>

`Database/HDFS_Parquet/` berisi `README.md` khusus alur HDFS, skrip konversi CSV→Parquet, validasi skema/jumlah baris, analisis storage, benchmark Spark terpadu, dan `scripts/common/upload_to_hdfs.sh`. Folder `scripts/10x/` serta `scripts/100x/` menyediakan skrip konversi, validasi, dan benchmark COUNT/FILTER/agregasi per skala. Keluaran CSV benchmark disimpan pada `results/10x/` dan `results/100x/`.

</details>

### `Benchmark/`, `Report/`, `Archive/`, dan `Scripts/`

<details>
<summary><strong>▼ Rincian artefak pendukung</strong></summary>

| Lokasi | Fungsi |
|---|---|
| `Benchmark/Comparison/build_comparison.py` | Menggabungkan ringkasan benchmark lintas sistem menjadi `final_comparison.csv`. |
| `Benchmark/Comparison/generate_graphs.py` | Membuat grafik perbandingan waktu, speedup, dan storage. |
| `Benchmark/Comparison/graphs/` | PNG grafik yang dipakai pada README dan laporan. |
| `Benchmark/{PostgreSQL,Elasticsearch,HDFS}/` | Data mentah CSV, ringkasan CSV, laporan JSON, dan artefak pengukuran storage tiap platform. Nama berkas bertanggal mencatat waktu pembuatan hasil. |
| `Report/Execution/` | Catatan perintah, output, dan troubleshooting proses eksperimen per platform. |
| `Report/Technical/` | Catatan teknis, setup lingkungan, dan informasi konfigurasi platform. |
| `Scripts/run_postgresql_benchmark.ps1` | Menjalankan benchmark SQL PostgreSQL dari PowerShell. |
| `Scripts/maintenance/` | Tempat skrip pemeliharaan proyek; saat ini tidak memiliki berkas. |
| `Archive/Legacy/Database/` | DDL PostgreSQL versi lama. |
| `Archive/Legacy/Diagrams/` | Diagram ERD lama dalam format PDF/PNG. |
| `Archive/Legacy/Documents/` | Dokumen desain, cakupan, dan checklist lama. |
| `Archive/Legacy/Validation/` | Dokumen dan lembar kerja validasi terdahulu. |
| `Archive/Duplicates_Review/` | Artefak laporan kualitas yang disimpan untuk peninjauan duplikasi. |

</details>

## 🧪 Metodologi dan batasan

- Hasil yang saat ini ada menunjukkan PostgreSQL dan HDFS membandingkan dataset **clean, 10×, dan 100×**; eksperimen HDFS memakai tabel `shapes` untuk COUNT, FILTER, dan GROUP BY.
- Benchmark PostgreSQL yang tercatat memiliki satu warm-up dan enam pengulangan per kombinasi; laporan mencatat 54 pengukuran dan validasi berstatus **ALL PASSED**.
- Benchmark HDFS juga mencatat satu warm-up dan enam pengulangan, serta membandingkan kesetaraan hasil CSV/Parquet.
- Waktu lokal dapat dipengaruhi cache OS, Spark, HDFS, beban mesin, lokasi berkas, dan konfigurasi layanan. Bandingkan angka hanya bersama konteks lingkungannya.
- Simulasi 10×/100× adalah dataset eksperimen buatan dari data sumber, bukan data historis operasional TransJakarta yang bertambah secara alami.
- Berkas `final_comparison.csv` saat ini membandingkan PostgreSQL dan HDFS CSV/Parquet. Jangan menganggap Elasticsearch sudah tercakup dalam tabel perbandingan itu hanya karena hasil Elasticsearch tersimpan di folder benchmark tersendiri.
- Dataset 100× besar. Pastikan ruang disk dan memori cukup sebelum menjalankan ulang simulasi, pemuatan, atau konversi.

## 🧯 Pemecahan masalah

<details>
<summary><strong>▼ PostgreSQL: koneksi atau kredensial gagal</strong></summary>

Pastikan service PostgreSQL aktif, database `transjakarta` tersedia, dan konfigurasi host/port/user cocok. `test_postgres.py` dapat membantu memeriksa koneksi. Jangan menaruh password secara literal ke skrip yang akan dibagikan.

</details>

<details>
<summary><strong>▼ PowerShell: psql tidak ditemukan</strong></summary>

`Scripts/run_postgresql_benchmark.ps1` memakai lokasi `psql.exe` yang spesifik pada mesin. Perbarui variabel `$PsqlPath` di skrip ke instalasi PostgreSQL lokal Anda.

</details>

<details>
<summary><strong>▼ WSL: Spark/HDFS tidak menemukan berkas</strong></summary>

Periksa service HDFS dan konektivitas NameNode terlebih dahulu. Samakan path sumber HDFS dan skala dataset dengan konfigurasi skrip. Ikuti petunjuk khusus serta peringatan tentang upload/overwrite pada [panduan HDFS/Parquet](Database/HDFS_Parquet/README.md). Hindari menjalankan format ulang NameNode pada cluster yang sudah berisi data.

</details>

<details>
<summary><strong>▼ Elasticsearch: koneksi TLS atau autentikasi gagal</strong></summary>

Periksa endpoint, kredensial, dan sertifikat CA lokal yang dipakai konfigurasi. Pastikan berkas `.env` tidak dibagikan. Jalankan skrip uji koneksi sebelum ingest.

</details>

## 📚 Dokumentasi lanjutan

- [Panduan HDFS dan Parquet](Database/HDFS_Parquet/README.md)
- [Grafik benchmark](Benchmark/Comparison/graphs/)
- [Ringkasan komparasi CSV](Benchmark/Comparison/final_comparison.csv)
- [Catatan eksekusi](Report/Execution/)
- [Catatan teknis](Report/Technical/)

---

<div align="center">

**Satu dataset, tiga pendekatan penyimpanan, dan banyak hal yang bisa dipelajari.**

🚌 *Selamat menjelajahi data TransJakarta!*

</div>

