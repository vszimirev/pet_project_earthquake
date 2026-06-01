import logging
from pathlib import Path

import duckdb
import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

# Конфигурация DAG
OWNER = "v.zimirev"
DAG_ID = "raw_from_s3_to_pg"

# Используемые таблицы в DAG
LAYER = "raw"
SOURCE = "earthquake"
SCHEMA = "ods"
TARGET_TABLE = "fct_earthquake"

# Пути к SQL-файлам
BASE_DIR = Path(__file__).resolve().parent
SQL_DIR = BASE_DIR / "SQL"
CREATE_SCHEMAS_SQL_PATH = SQL_DIR / "create_schemas.sql"
CREATE_TABLE_SQL_PATH = SQL_DIR / "create_table_ods.sql"

# S3
ACCESS_KEY = Variable.get("access_key")
SECRET_KEY = Variable.get("secret_key")

# Postgres
PASSWORD = Variable.get("pg_password")

# Airflow Variables
DOWNLOAD_START_DATE = Variable.get("download_start_date", default_var="2026-01-01")

LONG_DESCRIPTION = """
# LONG DESCRIPTION
"""

SHORT_DESCRIPTION = "SHORT DESCRIPTION"

args = {
    "owner": OWNER,
    "start_date": pendulum.parse(DOWNLOAD_START_DATE, tz="Europe/Moscow"),
    "catchup": True,
    "retries": 3,
    "retry_delay": pendulum.duration(hours=1),
}


def get_dates(**context) -> tuple[str, str]:
    start_date = context["data_interval_start"].format("YYYY-MM-DD")
    end_date = context["data_interval_end"].format("YYYY-MM-DD")
    return start_date, end_date


def read_sql_file(path: Path) -> str:
    with open(path, "r", encoding="utf-8") as file:
        return file.read()


def get_duckdb_connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()

    con.sql(
        f"""
        SET TIMEZONE='UTC';
        INSTALL httpfs;
        LOAD httpfs;

        SET s3_url_style = 'path';
        SET s3_endpoint = 'minio:9000';
        SET s3_access_key_id = '{ACCESS_KEY}';
        SET s3_secret_access_key = '{SECRET_KEY}';
        SET s3_use_ssl = FALSE;

        CREATE SECRET dwh_postgres (
            TYPE postgres,
            HOST 'postgres_dwh',
            PORT 5432,
            DATABASE postgres,
            USER 'postgres',
            PASSWORD '{PASSWORD}'
        );

        ATTACH '' AS dwh_postgres_db (TYPE postgres, SECRET dwh_postgres);
        """
    )

    return con


def create_schema_and_table_in_pg():
    logging.info("💻 Start creating schemas and table in Postgres")

    con = get_duckdb_connection()
    try:
        create_schemas_sql = read_sql_file(CREATE_SCHEMAS_SQL_PATH)
        create_table_sql = read_sql_file(CREATE_TABLE_SQL_PATH)

        con.sql(create_schemas_sql)
        con.sql(create_table_sql)

        logging.info("✅ Schemas and table created successfully")
    finally:
        con.close()


def load_raw_from_s3_to_ods_pg(**context):
    start_date, end_date = get_dates(**context)
    logging.info(f"💻 Start load for dates: {start_date}/{end_date}")

    con = get_duckdb_connection()
    try:
        con.sql(
            f"""
            INSERT INTO dwh_postgres_db.{SCHEMA}.{TARGET_TABLE}
            (
                time,
                latitude,
                longitude,
                depth,
                mag,
                mag_type,
                nst,
                gap,
                dmin,
                rms,
                net,
                id,
                updated,
                place,
                type,
                horizontal_error,
                depth_error,
                mag_error,
                mag_nst,
                status,
                location_source,
                mag_source
            )
            SELECT
                TRY_CAST(time AS TIMESTAMP) AS time,
                TRY_CAST(latitude AS DOUBLE) AS latitude,
                TRY_CAST(longitude AS DOUBLE) AS longitude,
                TRY_CAST(depth AS DOUBLE) AS depth,
                TRY_CAST(mag AS DOUBLE) AS mag,
                magType AS mag_type,
                TRY_CAST(nst AS INTEGER) AS nst,
                TRY_CAST(gap AS DOUBLE) AS gap,
                TRY_CAST(dmin AS DOUBLE) AS dmin,
                TRY_CAST(rms AS DOUBLE) AS rms,
                net,
                id,
                TRY_CAST(updated AS TIMESTAMP) AS updated,
                place,
                type,
                TRY_CAST(horizontalError AS DOUBLE) AS horizontal_error,
                TRY_CAST(depthError AS DOUBLE) AS depth_error,
                TRY_CAST(magError AS DOUBLE) AS mag_error,
                TRY_CAST(magNst AS INTEGER) AS mag_nst,
                status,
                locationSource AS location_source,
                magSource AS mag_source
            FROM 's3://prod/{LAYER}/{SOURCE}/{start_date}/{start_date}_00-00-00.gz.parquet';
            """
        )

        logging.info(f"✅ Download for date success: {start_date}")
    finally:
        con.close()


with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    tags=["s3", "ods", "pg"],
    description=SHORT_DESCRIPTION,
    concurrency=1,
    max_active_tasks=1,
    max_active_runs=1,
) as dag:
    dag.doc_md = LONG_DESCRIPTION

    start = EmptyOperator(task_id="start")

    sensor_on_raw_layer = ExternalTaskSensor(
        task_id="sensor_on_raw_layer",
        external_dag_id="raw_from_api_to_s3",
        allowed_states=["success"],
        mode="reschedule",
        timeout=360000,
        poke_interval=60,
    )

    create_schema_and_table = PythonOperator(
        task_id="create_schema_and_table_in_pg",
        python_callable=create_schema_and_table_in_pg,
    )

    load_raw_to_ods = PythonOperator(
        task_id="load_raw_from_s3_to_ods_pg",
        python_callable=load_raw_from_s3_to_ods_pg,
    )

    end = EmptyOperator(task_id="end")

    start >> sensor_on_raw_layer >> create_schema_and_table >> load_raw_to_ods >> end
