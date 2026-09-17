# ESG Reporting Pipeline Project

# 1. Project Overview

This project implements an automated data pipeline for generating ESG and climate-risk reporting for address records located within defined climate-risk zones.

The pipeline looks up for a daily address dataset from an AWS S3 bucket, validates and transforms the records, performs geospatial processing, stores the resulting data in a PostgreSQL/PostGIS database hosted on AWS RDS, and generates a climate and ESG summary report based on geospatial analysis. The entire workflow is orchestrated by Apache Airflow and is designed to run automatically on a daily schedule. The project also incorporates operational monitoring and alerting. The workflow detects missing input files, identifies unusually high data-rejection rates, and sends email notifications when predefined conditions occur.

The project was developed using Python and SQL, with AWS S3 for object storage, AWS RDS for database hosting, PostgreSQL/PostGIS for spatial data storage and analysis, pgAdmin for database administration and development, Apache Airflow for workflow orchestration, and Docker for containerisation.

# 2. Data and Tools

## Input data

The main input is a daily CSV file containing address and geographic information. Each record contains an `address_id`, address information, state, ZIP code, latitude, and longitude.

The source data follows the structure:

```
address_id,street_number,street_name,city,state,zip,latitude,longitude
1001,125,Oak St,Riverdale,California,90210,34.0712,-118.4021
1002,88,Maple Ave,Riverdale,CA,90211,34.0730,-118.3990
1003,14,Cedar Rd,Hillview,california,94016,37.7081,-122.4852
```

The dataset intentionally contains a range of data-quality issues to demonstrate the validation and transformation capabilities of the pipeline. These include inconsistent representations of state names and abbreviations, such as `California`, `CA`, and `california`, as well as duplicated `address_id` values, missing address identifiers and latitude or longitude coordinates, and coordinates outside the expected geographic boundaries. These issues are identified during the validation stage, with invalid records rejected and the corresponding rejection reason recorded for further investigation.

Climate-risk zone data is stored in the PostGIS database as geospatial polygons. The project uses these zones to determine whether addresses fall within defined flood and heat-risk categories.

## Technologies and tools

Technologies and tools used are listed below with a brief description of how and why they were implemented.

**AWS S3** 

Provides the main object storage layer for the pipeline. It stores the incoming CSV files, intermediate GeoParquet files, rejected records, processing summaries, and final climate/ESG reports.

The S3 structure separates different stages of the workflow:

```
incoming/  # prefix 'receiving' the input data
processed/ # intermediate GeoParquet files
rejected/  # csvs containing rejected records
summaries/ # summary logs of the executions
climate/   # contains final esg reporting, including txt file and interactive maps
```

**Python** 

The core programming language for the ETL pipeline, implementing data ingestion, validation, transformation, S3 interaction, database loading, and report generation.

**Pandas** 

Handles tabular data manipulation and data validation.

**GeoPandas** 

Provides the geospatial processing capabilities, including conversion of latitude and longitude fields into geographic point geometries and preparation of the data for spatial analysis. Address geometries follow the WGS 84 coordinate reference system (EPSG:4326).

**GeoParquet** 

Serves as the intermediate data format between the transformation and database-loading stages. It enforces geographical consistency across the pipeline by preserving geometry and coordinate reference system information while providing a compact and interoperable format for geospatial data.

**PostgreSQL/PostGIS (AWS RDS)**

The spatial database, which was hosted on AWS RDS. PostGIS provided the spatial data types, indexes, and functions required to perform the climate-risk analysis.

**SQL** 

Used to perform queries to the PostgreSQL/PostGIS database and calculate the number of addresses located within each climate-risk category.

**Apache Airflow**

Orchestrates the daily workflow, manages task dependencies, provides automatic retries, maintains task-level execution history, and supports operational monitoring and alerting. Apache Airflow was deployed locally for demonstration purposes, as its computational requirements were not considered compatible with the available free-tier resources at the time of the project's conceptualisation.

**Docker** 

Containerization for a reproducible development and execution environment for Apache Airflow and the Python ETL application.

**pgAdmin** 

Database administration and development interface for PostgreSQL/PostGIS, including inspecting tables, testing SQL queries, and verifying spatial data.

## Overall architecture

The resulting workflow can be summarised as:

![Overall Architecture](images/simplified_architecture.png)

# 3. Cloud Setup

AWS hosts the object storage and database, while Apache Airflow and the ETL application run locally in Docker for demonstration purposes. Configuration parameters and credentials are managed through environment variables defined in a local `.env` file. The file is excluded from version control, and a `template_env_file.env` is provided with the required variable names as a starting point for deployment.

## 3.1 AWS S3

AWS S3 is the object storage layer for the pipeline. The daily address CSV is placed in the `incoming/` prefix and retrieved by the Python ETL application through the AWS S3 API. Subsequent processing stages write GeoParquet files, rejected records, processing summaries, and climate/ESG reports to separate prefixes.

The bucket and S3 prefixes are configured through:

```
AWS_S3_BUCKET=
AWS_S3_INCOMING_PREFIX=incoming/addresses/
AWS_S3_PROCESSED_PREFIX=processed/
AWS_S3_REJECTED_PREFIX=rejected/
AWS_S3_SUMMARY_PREFIX=summaries
AWS_S3_CLIMATE_PREFIX=climate/
```

### IAM access

A dedicated AWS IAM user was configured for programmatic access to the S3 bucket. Its permissions cover the S3 operations required by the pipeline, including reading incoming files and writing processed data and generated reports.

The corresponding credentials are:

```
AWS_S3_ACCESS_KEY_ID=
AWS_S3_SECRET_ACCESS_KEY=
```

The Python application uses these credentials through `boto3` when communicating with S3.

## 3.2 AWS RDS and PostgreSQL/PostGIS

The persistent spatial database runs on AWS RDS using PostgreSQL with the PostGIS extension enabled. The database contains the processed address records in `current_addresses`, as well as the `us_states` and `climate_risk_zones` spatial datasets used for the climate analysis.The ETL application connects to RDS through SQLAlchemy and the PostgreSQL driver. 

The database connection parameters are:

```
DB_HOST=
DB_PORT=5432
DB_NAME=
DB_USER=
DB_PASSWORD=
```

### RDS inbound connectivity

Airflow and the ETL application run locally, while PostgreSQL is hosted on AWS. The RDS security group's inbound rules were configured to permit PostgreSQL traffic on port `5432` from the required client IP address. The security group controls which external sources can reach the database, while the PostgreSQL username and password provide database-level authentication after a network connection has been established.

## 3.3 Local Airflow and Cloud Integration

Apache Airflow is deployed locally using Docker Compose. The Airflow DAG invokes the Python ETL functions, which communicate directly with the AWS services during each processing run.

## 3.4 Airflow and Email Configuration

The local Docker environment also contains the configuration required for Airflow itself, including its metadata database, administrator account, authentication settings, and SMTP connection.

The relevant variables are:

```
# Airflow metadata database
AIRFLOW_DB_USER=
AIRFLOW_DB_PASSWORD=
AIRFLOW_DB_NAME=

# Airflow administrator
AIRFLOW_ADMIN_USERNAME=
AIRFLOW_ADMIN_PASSWORD=
AIRFLOW_ADMIN_FIRSTNAME=
AIRFLOW_ADMIN_LASTNAME=
AIRFLOW_ADMIN_EMAIL=

AIRFLOW__CORE__AUTH_MANAGER=
AIRFLOW__API_AUTH__JWT_SECRET=

# Airflow SMTP
AIRFLOW__EMAIL__EMAIL_BACKEND=
AIRFLOW__EMAIL__FROM_EMAIL=
AIRFLOW_CONN_SMTP_DEFAULT=
AIRFLOW__SMTP__SMTP_HOST=
AIRFLOW__SMTP__SMTP_PORT=
AIRFLOW__SMTP__SMTP_STARTTLS=
AIRFLOW__SMTP__SMTP_SSL=
AIRFLOW__SMTP__SMTP_USER=
AIRFLOW__SMTP__SMTP_PASSWORD=
AIRFLOW__SMTP__SMTP_MAIL_FROM=
EMAIL_ALERTS_TO=
```

## 3.5 pgAdmin Configuration

pgAdmin is included in the Docker environment as the database administration interface. Its administrator credentials are configured through:

```
PGADMIN_DEFAULT_EMAIL=
PGADMIN_DEFAULT_PASSWORD=
```

pgAdmin is used to connect to the PostgreSQL/PostGIS database, inspect tables and spatial data, and develop and test SQL queries.

## 3.6 Cloud Setup Summary

The final architecture separates the main infrastructure components by responsibility:

- **AWS S3** — input files, intermediate GeoParquet data, rejected records, summaries, and ESG reports.
- **AWS RDS/PostgreSQL/PostGIS** — persistent address and spatial datasets and geospatial analysis.
- **Apache Airflow** — local workflow orchestration, scheduling, retries, and monitoring.
- **Docker** — local execution environment for Airflow, the ETL application, and pgAdmin.
- **AWS IAM** — authentication and authorisation for programmatic S3 access.
- **RDS security groups** — network-level control over inbound database connections.
- **pgAdmin** — PostgreSQL/PostGIS administration and SQL development.

The resulting setup combines local workflow execution with managed AWS storage and database infrastructure without requiring the Airflow environment itself to be hosted in the cloud.

# 3. Method

The ETL process is executed daily by Apache Airflow. The DAG is scheduled to run at 2:00 AM and uses three retries with a five-minute delay between attempts. The workflow main processing steps are summarized in the diagram below and furthers described in the next subsections.

![Overall Architecture](images/pipeline_architecture.png)

## 3.1 Input file detection

The first step of the workflow checks AWS S3 for the expected daily address file named after the expected pattern: `addresses_YYYYMMDD.csv` . It checks whether the file corresponding to the current processing date exists in the S3 incoming location.

The workflow distinguishes between different operational conditions, preventing the pipeline from silently processing stale or missing input data:

- If the expected file is available, processing continues.
- If the file is missing for one day but the previous day's file exists, the DAG is skipped for that run.
- If files are missing for two consecutive days, an email alert is generated and the workflow fails.

## 3.2 Data validation

The second step of the workflow loads the CSV file from S3 and validates the records. The validation process checks for:

- Missing `address_id` values.
- Duplicate `address_id` values.
- Missing latitude or longitude.
- Latitude and longitude values outside the expected geographic boundaries.

Invalid records are not allowed to be ingested into the database. Instead, they are separated from the valid dataset and assigned a rejection reason. The pipeline therefore preserves rejected records rather than simply discarding them. These records are written back to S3 so that data-quality issues can be investigated later.

A rejection-rate metric is also calculated:

```
rejection rate = rejected records / total records
```

A threshold of **5%** was established for operational monitoring. If more than 5% of the records are rejected, an email alert is sent. Importantly, this condition does not stop the workflow; valid records continue through the remaining processing stages.

## 3.3 Data transformation

After validation, the valid records are transformed using Python, Pandas, and GeoPandas, and are written to AWS S3 in GeoParquet format to be pulled by downstream workflow steps.

The transformation steps include:

1. Removing unnecessary whitespace from text fields.
2. Standardising state names and abbreviations into a consistent two-letter state code pulled from a public GeoJSON dataset.
3. Converting latitude and longitude into geographic point geometries.
4. Assigning the WGS 84 coordinate reference system (EPSG:4326).
5. Preparing the resulting GeoDataFrame for downstream spatial processing.

## 3.4 Loading into PostGIS

The processed GeoParquet file is subsequently read from S3 and loaded into the PostgreSQL/PostGIS database hosted on AWS RDS. The database stores the address attributes together with their geographic point geometry in the table `current_addresses` . The loading process uses an upsert strategy based on `address_id`. This means that:

- New addresses are inserted.
- Existing addresses are updated.
- An `updated_at` field records when a record was loaded or updated.

Upon successful execution, the loading phase captures the number of inserted and updated records, allowing the final run summary to describe what happened during each processing cycle.

## 3.5 Climate and ESG spatial analysis

The PostGIS database was designed to support spatial analysis by combining the processed address data with additional geographic datasets. Two additional spatial tables were created as part of the project:

- **`us_states`** — a reference table containing the official US state boundaries and their respective geometries. The boundaries were derived from a public GeoJSON dataset and loaded into PostGIS as polygon geometries.
- **`climate_risk_zones`** — a table representing climate-risk areas, including their risk type, severity, and geographic geometry. In the project scenario, these zones are assumed to be produced and published by a separate upstream workflow, allowing the ESG pipeline to consume them as an external spatial dataset.

This structure separates the **address data**, **reference geographic data**, and **climate-risk data**, reflecting a more realistic data-platform architecture in which different datasets can be produced by independent workflows and subsequently combined for analysis.

The spatial queries include analysis such as identifying **which US states contain climate-risk zones** (using `ST_Contains` ) ****, determining the distribution of risk zones by type and severity, and calculating the number of addresses located within those zones. For the address-level analysis, PostGIS spatial functions such as `ST_Within` were used to determine whether an address point falls inside a climate-risk polygon. The analysis distinguishes between different combinations of risk type, such as `flood` and `heat` , and severity, including `high` , `moderate` and `low` .

Separate SQL files were created for these analyses, including queries for risk-category counts, overall climate exposure, and state/risk-zone relationships. They were embedded as a Python package-level data for easier reusability, maintenance, testing and further expansion.

The final ESG report uses these spatial analyses to calculate an operational climate-risk metric: the **number and percentage of valid addresses located within moderate or high climate-risk zones**. This provides a simple measure of climate exposure that can be used to support service prioritisation, operational planning, and resource allocation.

## 3.6 ESG report generation

The climate analysis is converted into a text-based ESG report.

The report contains:

- Processing date.
- Number of valid addresses processed.
- Number of states containing climate-risk zones
- Number of addresses in moderate/high climate-risk zones.
- Percentage of addresses exposed to moderate/high risk.
- Flood-risk counts by severity.
- Heat-risk counts by severity.
- A short operational interpretation and recommendation.

The report is stored in AWS S3, providing a persistent output from each daily pipeline run. The intention is not to produce a comprehensive climate-risk assessment, but rather a lightweight operational ESG indicator that demonstrates how spatial data can be incorporated into business and service-planning decisions.

## 3.7 Operational logging and monitoring

A final Airflow task creates a persistent run summary for easy audit trail for each processing run. They contain basic statistics such as:

```
Total records
Processed records
Rejected records
Rejection rate
Inserted records
Updated records
```

Airflow also provides automatic task retries and failure notifications. Combined with the custom alerts for missing files and high rejection rates, the pipeline can distinguish between normal data-quality variation and conditions requiring operational attention.

# 4. Results and Insights

The project demonstrates how a relatively simple address dataset can be transformed into an automated spatial ESG reporting workflow. The main outcome is an end-to-end pipeline that grabs raw data and runs it through, data-quality validation, geospatial transformation, intermediate storage as GeoParquet, ingestion to a PostGIS spatial database, execution of climate-risk spatial analysis and generation of ESG reports. Each step and their respective added operational value are described in the further sections.

### 4.1 Data quality

The validation stage provides visibility into the quality of the incoming address data. Missing identifiers, duplicate records, missing coordinates, and geographically invalid coordinates are explicitly identified rather than silently propagated through the system. Also, the rejection-rate metric provides a simple quality indicator that can be monitored over time. A rejection rate above 5% triggers an email notification while allowing valid records to continue through the workflow.

### 4.2 Climate exposure and operational planning

The spatial analysis identifies how many valid addresses fall within moderate or high climate-risk zones. It provides operational climate-risk metrics that can be used as an initial indicator of the potential exposure of the address portfolio to climate-related risks. The breakdown between flood and heat risk also provides more specific information about the type of exposure affecting the dataset. Such results can support prioritisation of service delivery and operational planning. Addresses located in high-risk zones may require closer monitoring, additional planning considerations, or prioritisation when resources are allocated. For example, a high concentration of addresses within flood-risk zones could indicate that service activities in those locations may be more vulnerable to disruption during severe weather events. Similarly, a concentration of addresses in high heat-risk zones may identify locations where environmental conditions should be considered in operational planning.

### 4.4 Automation and reliability

Using Airflow means that the workflow does not depend on manually executing individual Python scripts. The complete process is scheduled, monitored, and linked through explicit task dependencies.

The workflow also includes safeguards for common operational problems:

- Missing daily input data.
- High data-rejection rates.
- Task failures.
- Temporary processing failures through automatic retries.
- Persistent processing summaries.
- Email notifications for important exceptions.

This turns the project from a simple data-processing script into an operational data pipeline.

### 4.5 Technical outcome

The project demonstrates an end-to-end data engineering workflow combining:

- **Python** for ETL and application logic.
- **Pandas and GeoPandas** for data transformation.
- **AWS S3** for object storage and intermediate/final outputs.
- **AWS RDS PostgreSQL/PostGIS** for persistent spatial storage and analysis.
- **SQL/PostGIS** for geospatial queries.
- **Apache Airflow** for workflow orchestration and monitoring.
- **Docker** for containerization and reproducible deployment and development.
- **pgAdmin** for database administration and testing.
