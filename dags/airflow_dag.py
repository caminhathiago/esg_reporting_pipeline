import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from airflow.exceptions import AirflowSkipException

import geopandas as gpd
import io

from esg_etl.etl_pipeline import (
    LOGGER,
    check_for_file_etl,
    validate_and_transform_etl,
    compose_email_alert,
    load_to_database_etl,
    log_summary_etl,
    load_climate_risk_map_data,
    generate_climate_risk_map,
    generate_esg_report_etl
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
    "retries": 1,
    "retry_delay": timedelta(seconds=5),
    "email": [EMAIL_ALERTS_TO],
    "email_on_failure": True,
}

with DAG(
    dag_id="address_update_pipeline",
    start_date=None,#datetime(2026, 9, 13),
    schedule=None,#"0 2 * * *",
    catchup=False,
    default_args=default_args,
) as dag:

# TASK FUNCTIONS DEFINITION ======================================================

    def check_for_new_file(**context):

        run_date = context["logical_date"]

        # Execute check_for_file_etl function imported from etl_pipeline.py
        # This function checks if a file object with key s3://cityworks-data-thiago-caminha/incoming/addresses/addresses_YYYYmmdd.csv
        # exists for the date of the current run.
        
        result = check_for_file_etl(run_date)

        # --------------------------------------------------------------
        # File found
        # return xCOM like dict if today's file is available
        
        if result["status"] == "available":
            return result

        # --------------------------------------------------------------
        # One day missing
        # If no file is found for the current day, the whole DAG is skipped.
        
        if result["status"] == "missing_today":
            raise AirflowSkipException(result["message"])

        # --------------------------------------------------------------
        # Two consecutive days missing
        # If a new file is missing for two days straight, then the workflow sends
        # an alert email and the workflow fails.

        if result["status"] == "missing_consecutive_days":

            send_email(
                to=[EMAIL_ALERTS_TO],
                subject="Address ETL - No new data for 2 consecutive days",
                html_content=compose_email_alert(
                    alert_type="two_days_missing",
                    today_file_name=result["file_name"],
                    previous_file_name=result["previous_file_name"],
                    run_date=run_date,
                ),
            )

            raise FileNotFoundError(result["message"])

        raise RuntimeError(f"Unexpected file check status: {result['status']}")

    def validate_and_transform(**context):

        # --------------------------------------------------------------
        # Get file information from previous Airflow task
        # Load metadata from previous task using xCOM
        LOGGER.info("Pulling metadata from check_task")

        ti = context["ti"]
        file_info = ti.xcom_pull(task_ids="check_for_new_file")
        file_name = file_info["file_name"]

        # --------------------------------------------------------------
        # Run ETL validation/transformation
        # Execute validate_and_transform_etl function from the etl_pipeline.py

        result = validate_and_transform_etl(file_name=file_name, rejection_threshold=0.05)

        # --------------------------------------------------------------
        # Airflow-specific high rejection alert
        # If the validation excludes more than 5% of the records in the dataset,
        # an email alert is sent and the workflow continues, processing all records
        # that passed the validation.
        

        if result["high_rejection_rate"]:

            LOGGER.warning("High rejection rate detected: %.2f%%", result["rejection_rate"] * 100)

            try:

                send_email(
                    to=[EMAIL_ALERTS_TO],
                    subject="Address ETL - High rejection rate",
                    html_content=compose_email_alert(
                        alert_type="high_rejection",
                        n_processed=result["processed"],
                        n_rejected=result["rejected"],
                        rejection_rate=result["rejection_rate"],
                        rejection_threshold=result["rejection_threshold"],
                        context=context,
                    )
                )

                LOGGER.info("High rejection-rate email alert sent")

            except Exception as e:

                LOGGER.error("Failed to send high-rejection-rate email alert: %s", e)

        # return xCOM like dict with metadata including:
        # file_name, processed_key, rejected_key, processed (count), rejected (count),
        # total (count), rejection_rate, high_rejection_rate, rejection_threshold
        return result

    def load_to_database(**context):

        # --------------------------------------------------------------
        # Get metadata from previous Airflow task
        
        LOGGER.info("Pulling metadata from transform_task")

        ti = context["ti"]

        transform_result = ti.xcom_pull(task_ids="validate_and_transform")

        processed_key = transform_result["processed_key"]

        # --------------------------------------------------------------
        # Run database load
        # Runs load_to_database_etl function from etl_pipeline.py
        # Reads a temporary GeoParquet file stored on S3 and loads it into a PostgreSQL/PostGIS database

        result = load_to_database_etl(processed_key=processed_key)

        # Return result through XCom
        return result

    def generate_climate_summary(**context):
        # Generates an ESG report with statistics

        validation_result = context["ti"].xcom_pull(task_ids="validate_and_transform")

        total_addresses = validation_result["processed"]

        generate_esg_report_etl(
            total_addresses=total_addresses,
            run_date=context["logical_date"]
            )

        states_gdf, risk_zones_gdf, addresses_gdf = load_climate_risk_map_data()

        for risk_type in risk_zones_gdf["risk_type"].dropna().unique():
        
                print(f"Generating {risk_type} risk map...")
        
                risk_type_zones = risk_zones_gdf.loc[
                    risk_zones_gdf["risk_type"] == risk_type
                ].copy()
        
                climate_map = generate_climate_risk_map(
                    risk_type=risk_type,
                    states_gdf=states_gdf,
                    risk_zones_gdf=risk_type_zones,
                    addresses_gdf=addresses_gdf,
                    run_date=context['logical_date']
                )

            

    def log_summary(**context):

        ti = context["ti"]

        validation_result = ti.xcom_pull(
            task_ids="validate_and_transform"
        )

        load_result = ti.xcom_pull(
            task_ids="load_to_postgis"
        )

        file_name = validation_result["file_name"]

        output_path = (
            f"logs/{file_name}_log_summary.txt"
        )

        return log_summary_etl(
            validation_result=validation_result,
            load_result=load_result,
            output_path=output_path,
        )
    # DAG TASKS AND WORKFLOW DEFINITION ------------------------------

    check_task = PythonOperator(
        task_id="check_for_new_file",
        python_callable=check_for_new_file
    )

    transform_task = PythonOperator(
        task_id="validate_and_transform",
        python_callable=validate_and_transform
    )

    load_task = PythonOperator(
        task_id="load_to_postgis",
        python_callable=load_to_database
    )

    esg_report_task = PythonOperator(
        task_id="generate_climate_summary",
        python_callable=generate_climate_summary
    )

    log_task = PythonOperator(
        task_id="log_summary",
        python_callable=log_summary
    )

    check_task >> transform_task >> load_task >> esg_report_task >> log_task
