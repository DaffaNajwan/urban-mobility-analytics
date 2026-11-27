# Runbook

## Jika DAG gagal
1. Buka Airflow UI -> DAG -> tab Graph/Log task yang merah.
2. Cek audit.ingestion_metadata untuk status dan error_message run terakhir.
3. Cek prefix quarantine/ di MinIO untuk payload bermasalah.
4. Bedakan transient failure (retry membantu) dan data quality failure (perbaiki source/schema).
5. Trigger ulang setelah root cause dipahami.

## Jika schema source berubah
1. Ambil evidence dari quarantine.
2. Update validator dan model dbt jika perubahan diterima.
3. Jalankan dbt run --full-refresh jika logic historis berubah.

## Jika pipeline downtime
1. Catat interval yang hilang.
2. Snapshot yang terlewat TIDAK dapat dipulihkan dari GBFS (source current-state).
3. Lanjutkan pipeline; completeness tercatat dari audit table.

## Migrasi: perbaikan effective-dating SCD2
`dim_station` kini memakai `source_last_updated` (waktu sumber) sebagai `valid_from`
/ `valid_to`, bukan waktu eksekusi dbt. Pada deploy yang sudah berisi snapshot
lama, kolom `source_last_updated` di `core_snapshot.dim_station_snapshot` akan
NULL untuk versi lama. Lakukan sekali:

```
dbt snapshot --full-refresh   # snapshot dibangun ulang dari src_station_information
dbt run --full-refresh        # fact & marts dibangun ulang dari awal
dbt test
```

Setelah itu jalankan normal (`dbt snapshot && dbt run && dbt test`).

## Seed vs data landing (penting)
`dbt seed` menulis ke schema **`seed`** (bukan `staging`), sehingga aman dijalankan
dan **tidak menimpa data hasil ingest**. Model staging & snapshot memilih sumber
lewat var `landing_source`:

- `warehouse` (default) -> landing produksi `staging.src_station_*`
- `warehouse_seed` -> data contoh `seed.src_station_*` (CI/lokal)

Override, mis. untuk menjalankan model terhadap data contoh:
`DBT_LANDING_SOURCE=warehouse_seed dbt run --profiles-dir .`
GitHub Actions memakai `warehouse_seed`; Airflow/produksi memakai default `warehouse`.