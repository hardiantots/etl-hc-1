from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.utils.dates import days_ago

PROJECT_ID = "elt-project1-483705"
BUCKET_NAME = "home-credit-bucket-123"
BQ_DATASET = "home_credit_raw"

files_to_load = {
    "application_train.csv": "application_train",
    "bureau.csv": "bureau",
    "credit_card_balance.csv": "credit_card_balance",
    "bureau_balance.csv": "bureau_balance",
    "installments_payments.csv": "installments_payments",
    "POS_CASH_balance.csv": "pos_cash_balance",
    "previous_application.csv": "previous_application",
}

default_args = {
    "owner": "data-engineer",
    "start_date": days_ago(1),
    "retries": 1,
}

with DAG(
    "01_home_credit_ingestion",
    default_args=default_args,
    schedule_interval="@once",
    catchup=False,
    tags=["home_credit", "ingestion"],
) as dag:
    # Cek file utama sudah ada di GCS
    check_main_file = GCSObjectExistenceSensor(
        task_id="check_application_train_exists",
        bucket=BUCKET_NAME,
        object="raw_data/application_train.csv",
        mode="poke",
        timeout=600,
    )

    # Loop membuat task load setiap file
    for filename, tablename in files_to_load.items():
        load_csv = GCSToBigQueryOperator(
            task_id=f"load_{tablename}",
            bucket=BUCKET_NAME,
            source_objects=[f"raw_data/{filename}"],
            destination_project_dataset_table=f"{PROJECT_ID}.{BQ_DATASET}.{tablename}",
            schema_fields=None,
            autodetect=True,
            write_disposition="WRITE_TRUNCATE",
            source_format="CSV",
            skip_leading_rows=1,
            allow_quoted_newlines=True,
        )

        # Mengatur urutan
        check_main_file >> load_csv
