# TowerSense

A batch data pipeline that links customer complaints to faulty mobile towers for Duma Mobile, a South African telecom. **All data is synthetic**, and this is a learning project.

## The problem
Network engineers see tower alarms, customer care sees complaints, and analysts see neither in one place. TowerSense brings them together and answers: *which faulty towers are linked to the most complaints?*

## Architecture

```mermaid
flowchart LR
    A[Generate] --> B[Clean with Spark]
    B --> C[Tag complaints]
    C --> D[Detect anomalies]
    D --> E[Quality check]
    E --> F[Upload to S3]
    F --> G[Load PostgreSQL]
```

Airflow runs these steps in order. Processing runs locally in Docker; Amazon S3 stores the bronze, silver, quarantine and gold layers.

**Tools:** Python, PySpark and Spark MLlib, Hugging Face Transformers, Airflow, Docker Compose, Amazon S3, PostgreSQL.

## Results (one batch)

| Measure | Result |
|---|---|
| Raw session rows | 1,005,000 |
| Duplicates removed | 5,000 |
| Rows quarantined | 10,000 |
| Clean rows | 990,000 |
| Anomalous towers flagged | ADD YOUR RESULT |
| Complaint category accuracy (10 hand-labelled examples) | ADD YOUR RESULT |

## Design decisions
- **Quarantine, not delete:** rejected sessions are kept with a reason.
- **Safe reruns:** each step replaces only its own batch.
- **Quality gate:** a failed check stops the upload and database load.
- **Zero-shot classification:** complaints are tagged without training a model.
- **Least privilege:** the AWS user can only access this project's bucket.

## Run it
Requires Docker Desktop, Git Bash on Windows, AWS CLI 2.32+ and your own S3 bucket.

1. Change the bucket name in `scripts/upload_batch.sh`.
2. Create `.env` containing `WAREHOUSE_PASSWORD=your_password` (letters and numbers).
3. Run `aws login --profile towersense`.
4. Run `docker compose up -d --build`.
5. Open `http://localhost:8080` and switch on `towersense_daily`.

## Limitations
- The faults in the synthetic data are deliberately obvious, so detection results will not carry over to real networks.
- Ten labelled complaints are only a smoke test. Sentiment and urgency are not evaluated.
- A complaint linked to a tower shows association, not cause.
- Spark runs on one machine and reads local files before they are uploaded to S3.
- The setup is not unattended: the laptop must be on and the AWS sign-in valid.

## Next improvements
Read bronze data directly from S3, evaluate with more labelled complaints, and add automated tests.