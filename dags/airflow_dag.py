import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException

import geopandas as gpd
from geopandas import io
from sqlalchemy import engine

from esg_etl.etl_pipeline import (
    LOGGER,
    get_s3_client,
    s3_object_exists,
    load_csv_from_s3,
    validate_records,
    transform_records,
    compose_email_alert,
    connect_to_postgis,
    load_to_postgis,
)

# global variables
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
AWS_S3_INCOMING_PREFIX = os.getenv("AWS_S3_INCOMING_PREFIX")
AWS_S3_PROCESSED_PREFIX = os.getenv("AWS_S3_PROCESSED_PREFIX")
AWS_S3_REJECTED_PREFIX = os.getenv("AWS_S3_REJECTED_PREFIX")
AWS_S3_SUMMARY_PREFIX = os.getenv("AWS_S3_SUMMARY_PREFIX")
AWS_S3_CLIMATE_PREFIX = os.getenv("AWS_S3_CLIMATE_PREFIX")
AWS_S3_STATUS_PREFIX = os.getenv("AWS_S3_STATUS_PREFIX")
EMAIL_ALERTS_TO = os.getenv("EMAIL_ALERTS_TO")

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email": [EMAIL_ALERTS_TO],
    "email_on_failure": True,
}

with DAG(
    dag_id="address_update_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 2 * * *",
    catchup=False,
    default_args=default_args,
) as dag:

    # TASK FUNCTIONS DEFINITION -------------------------

    def check_for_file(**context):

        # check data source "S3" for addresses_YYYYMMDD.csv
        run_date = context["logical_date"]
        today_file_name = f"addresses_{run_date:%Y%m%d}.csv"

        # generate expected file key
        today_file_key  = f"{AWS_S3_INCOMING_PREFIX}{today_file_name}"

        LOGGER.info("Checking for input file: %s", today_file_key)

        # starting s3 client
        s3 = get_s3_client()

        today_file_exists = s3_object_exists(
            s3,
            AWS_S3_BUCKET,
            today_file_key
        )

        if today_file_exists:

            LOGGER.info("Input file found: s3://%s/%s", AWS_S3_BUCKET, today_file_key)

            return {
                "file_name": today_file_name,
                "file_key": today_file_key,
            }

        LOGGER.warning("Input file not found: %s", today_file_key)

        previous_date = run_date - timedelta(days=1)

        previous_file_name = f"addresses_{previous_date:%Y%m%d}.csv"

        previous_file_key = f"{AWS_S3_INCOMING_PREFIX}{previous_file_name}"

        previous_file_exists = s3_object_exists(
            s3,
            AWS_S3_BUCKET,
            previous_file_key
        )

        if not previous_file_exists:

            message = ("Input file not found for 2 consecutive days or more.")

            LOGGER.error(message)

            send_email(
                to=["your_email@example.com"],
                subject="Address ETL - No new data for 2 consecutive days",
                html_content=compose_email_alert(
                    alert_type="two_days_missing",
                    today_file_name=today_file_name,
                    previous_file_name=previous_file_name,
                    run_date=run_date)
            )

            # stop this dag run
            raise FileNotFoundError(message)

        
        # only first missing day context
        LOGGER.warning("Input file is missing for today, but the previous day's file exists.")
        LOGGER.warning("No alert will be sent yet. A second consecutive missing day will trigger an alert.")

        # skip the remaining tasks rather than treating this as a pipeline failure.
        raise AirflowSkipException(f"Input file not found: {today_file_name}")

    def validate_and_transform(rejection_threshold=0.05, **context):
        # pulling metadata from previous task
        ti = context["ti"]
        file_info = ti.xcom_pull(task_ids="check_for_new_file")
        file_name = file_info["file_name"]

        LOGGER.info("Starting validation and transformation for %s", file_name)

        # Loading file
        LOGGER.info("Loading file: %s", file_name)
        df = load_csv_from_s3(file_name)

        LOGGER.info("Loaded %d records from %s", len(df), file_name)

        # Validating records
        valid_df, rejected_records = validate_records(df)

        LOGGER.info("Validation completed: %d valid, %d rejected", len(valid_df), len(rejected_records))

        # Transforming valid records
        gdf = transform_records(valid_df)

        LOGGER.info("Transformation completed: %d records", len(gdf))

        # Calculate rejection rate
        n_processed = len(gdf)
        n_rejected = len(rejected_records)

        rejection_rate = n_rejected / len(df) if len(df) > 0 else 0

        LOGGER.info("Rejection rate: %.2f%%", rejection_rate * 100)

        # High rejection-rate alert
        if rejection_rate > rejection_threshold:

            LOGGER.warning("High rejection rate detected: %.2f%%", rejection_rate * 100)

            send_email(
                to=[EMAIL_ALERTS_TO],
                subject="Address ETL - High rejection rate",
                html_content=compose_email_alert(
                    alert_type="high_rejection",
                    n_processed=n_processed,
                    n_rejected=n_rejected,
                    rejection_rate=rejection_rate,
                    rejection_threshold=rejection_threshold,
                    context=context
                )
            )

            LOGGER.info("High rejection-rate email alert sent")

        else:

            LOGGER.info("Rejection rate is within acceptable limits")

        # Store temporary files on S3
        processed_key = f"{AWS_S3_PROCESSED_PREFIX}{file_name.replace('.csv', '.parquet')}"

        rejected_key = f"{AWS_S3_REJECTED_PREFIX}{file_name}"

        s3 = get_s3_client()

        # Write processed GeoParquet
        buffer = io.BytesIO()

        gdf.to_parquet(buffer, index=False)

        buffer.seek(0)

        s3.put_object(
            Bucket=AWS_S3_BUCKET,
            Key=processed_key,
            Body=buffer.getvalue()
        )

        LOGGER.info("Processed data written to s3://%s/%s", AWS_S3_BUCKET, processed_key)

        # Write rejected records
        if not rejected_records.empty:

            rejected_csv = rejected_records.to_csv(index=False)

            s3.put_object(
                Bucket=AWS_S3_BUCKET,
                Key=rejected_key,
                Body=rejected_csv.encode("utf-8")
            )

            LOGGER.info("Rejected records written to s3://%s/%s", AWS_S3_BUCKET, rejected_key)

        # Return metadata through XCom
        return {
            "file_name": file_name,
            "processed_key": processed_key,
            "rejected_key": rejected_key,
            "processed": n_processed,
            "rejected": n_rejected,
            "total": len(df),
            "rejection_rate": rejection_rate,
        }

    def load_to_database(**context):
        # Load valid rows into current_addresses
        

        # pulling metadata from previous task -------------------------------------------------------
        LOGGER.info("Pulling metadata from previous task")
        
        ti = context["ti"]
        transform_result = ti.xcom_pull(task_ids="validate_and_transform")
        processed_key = transform_result["processed_key"]

        LOGGER.info("Loading processed data from s3://%s/%s", AWS_S3_BUCKET, processed_key)

        # reading processed parquet data from S3 into a GeoDataFrame --------------------------------
        s3 = get_s3_client()

        obj = s3.get_object(Bucket=AWS_S3_BUCKET, Key=processed_key)

        gdf = gpd.read_parquet(io.BytesIO(obj["Body"].read()))

        LOGGER.info( "Loaded %d records from processed Parquet", len(gdf))

        # connecting to PostGIS database ------------------------------------------------------------
        LOGGER.info("Connecting to PostgreSQL/PostGIS")

        engine = connect_to_postgis()

        inserted, updated = load_to_postgis(gdf, engine)

        LOGGER.info("PostGIS load completed: %d inserted, %d updated", inserted, updated)

        # returning metadata through XCom for downstream tasks
        return {
            "inserted": inserted,
            "updated": updated,
        }

    def log_summary(**context):

        ti = context["ti"]

        validation_result = ti.xcom_pull(
            task_ids="validate_and_transform"
        )

        load_result = ti.xcom_pull(
            task_ids="load_to_postgis"
        )

        file_name = validation_result["file_name"]
        total = validation_result["total"]
        processed = validation_result["processed"]
        rejected = validation_result["rejected"]
        rejection_rate = validation_result["rejection_rate"]

        inserted = load_result["inserted"]
        updated = load_result["updated"]

        LOGGER.info(
            """
            Address ETL run summary
            ------------------------
            File:             %s
            Total records:    %d
            Processed:        %d
            Rejected:         %d
            Rejection rate:   %.2f%%
            Inserted:         %d
            Updated:          %d
            """,
            file_name,
            total,
            processed,
            rejected,
            rejection_rate * 100,
            inserted,
            updated,
        )

    # DAG TASKS AND WORKFLOW DEFINITION ------------------------------

    check_task = PythonOperator(
        task_id="check_for_file",
        python_callable=check_for_file
    )

    transform_task = PythonOperator(
        task_id="validate_and_transform",
        python_callable=validate_and_transform
    )

    load_task = PythonOperator(
        task_id="load_to_database",
        python_callable=load_to_database
    )

    log_task = PythonOperator(
        task_id="log_summary",
        python_callable=log_summary
    )

    check_task >> transform_task >> load_task >> log_task
