# Design Data Pipeline (ETL) Using GCP

## Deskripsi Singkat

Proyek ini mencoba mengatasi masalah ketika dataset-dataset diletakkan pada suatu database berjalan (terdapat inputan-inputan terupdate), akan rumit jika harus kembali mendownload datanya kemudian proses pada setiap notebook Python kembali dijalankan secara manual (tidak efisien) pada project analisis sebelumnya.

## Struktur Folder/Files

- `01_ingest_home_credit.py` : Script awal pengecekan dataset pada Bucket dan pembuatan tabel baru pada BigQuery.
- `02_data_transform.py` : Script utama untuk menjalankan proses ETL dari tabel-tabel pada dataset di BigQuery.
- `03_looker_dashboard_mart` : Script untuk querying data tertentu untuk kebutuhan visualisasi pada BI tools

## Alur Proses

Menggunakan beberapa tools utama yaitu:

- Google Cloud Platform
  - Cloud Composer (Apache Airflow)
  - Cloud Bucket
  - Google BigQuery (SQL)
  - Python

![Proses](img_docs/alur_proses.png)
