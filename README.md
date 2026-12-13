# stedi-human-balance-analytics
# STEDI Human Balance Analytics

AWS Glue, S3, and Athena lakehouse project building Landing, Trusted, and Curated zones for STEDI sensor and customer data.

## SQL Scripts (Landing Zone)
* `customer_landing.sql`
* `accelerometer_landing.sql`
* `step_trainer_landing.sql`

## AWS Glue PySpark Jobs
* `customer_landing_to_trusted.py`
* `accelerometer_landing_to_trusted.py`
* `customer_trusted_to_curated.py`
* `step_trainer_trusted.py`
* `machine_learning_curated.py`

## Athena Verification Screenshots

### Landing Zone
* `956.JPG` — `customer_landing` row count (956)
* `limit 10.JPG` — `customer_landing` sample rows showing blank `sharewithresearchasofdate` values
* `81273.JPG` — `accelerometer_landing` row count (81,273)
* `28680.JPG` — `step_trainer_landing` row count (28,680)

### Trusted Zone
* `482.JPG` — `customer_trusted` row count (482)
* `costumer trusted.JPG` — `customer_trusted` sample rows confirming no blank `sharewithresearchasofdate` values
* `40981.JPG` — `accelerometer_trusted` row count (40,981)
* `14460.JPG` — `step_trainer_trusted` row count (14,460)

### Curated Zone
* `customer curated.JPG` — `customer_curated` row count (482)
* `43681.JPG` — `machine_learning_curated` row count (43,681)
