# Project Rules: Self-Auditing B2B IT Data Pipeline

## Tech Stack & Environment
- Gunakan Python 3.10+ dan DuckDB (`warehouse/b2b_it.duckdb`) sebagai satu-satunya database lokal.
- Wajib membuat dan menggunakan virtual environment `.venv` untuk menginstal dependensi dan menjalankan semua skrip.
- Jangan menginstal pustaka orkestrasi berat (seperti Airflow atau PySpark).

## Data Engineering & Audit Standards
- Pertahankan arsitektur Medallion secara ketat: `bronze_` (raw), `silver_` (cleaned & quarantine), dan `gold_` (aggregated).
- Jangan pernah menghapus data yang rusak atau duplikat; pindahkan ke tabel `silver_quarantine` lengkap dengan kolom `quarantine_reason`.
- Semua perhitungan metrik bisnis wajib mengacu pada `semantic_layer/metrics.yaml`.
- Setiap laporan audit yang dihasilkan di `reports/daily_audit_report.md` harus melewati pengecekan silang angka terhadap database dan diakhiri status `VERIFICATION_STATUS: PASSED` atau `FAILED`.
