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