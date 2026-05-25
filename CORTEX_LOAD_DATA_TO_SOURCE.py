import sys
import logging
from snowflake.snowpark import Session

logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%I:%M:%S",
)

CONNECTION_PARAMS = {
    "ACCOUNT": "LREFNEH-BK41347",
    "USER": "snowpark_user",
    "PASSWORD": "Test@12$4",
    "ROLE": "SYSADMIN",
    "DATABASE": "CORTEX_SALES_DWH",
    "SCHEMA": "SOURCE",
    "WAREHOUSE": "CORTEX_ETL_WH",
}

STAGE = "@CORTEX_SALES_DWH.SOURCE.INTERNAL_STG"
DB = "CORTEX_SALES_DWH"
SCHEMA = "SOURCE"
COMMON = "CORTEX_SALES_DWH.COMMON"

FILE_CONFIGS = [
    {
        "name": "IN_CSV_SALES",
        "stage_path": f"{STAGE}/sales/source=IN/format=csv/",
        "file_format": f"{COMMON}.CSV_FORMAT",
        "load_format": f"{COMMON}.CSV_LOAD_FORMAT",
        "file_type": "csv",
    },
    {
        "name": "FR_JSON_SALES",
        "stage_path": f"{STAGE}/sales/source=FR/format=json/",
        "file_format": f"{COMMON}.JSON_FORMAT",
        "load_format": f"{COMMON}.JSON_FORMAT",
        "file_type": "json",
    },
    {
        "name": "US_PARQUET_SALES",
        "stage_path": f"{STAGE}/sales/source=US/format=parquet/",
        "file_format": f"{COMMON}.PARQUET_FORMAT",
        "load_format": f"{COMMON}.PARQUET_FORMAT",
        "file_type": "parquet",
    },
]


def get_session() -> Session:
    return Session.builder.configs(CONNECTION_PARAMS).create()


def create_table_from_schema(session: Session, table_fqn: str, stage_path: str, file_format: str):
    sql = f"""
        CREATE OR REPLACE TABLE {table_fqn}
        USING TEMPLATE (
            SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
            WITHIN GROUP (ORDER BY ORDER_ID)
            FROM TABLE(
                INFER_SCHEMA(
                    LOCATION => '{stage_path}',
                    FILE_FORMAT => '{file_format}'
                )
            )
        )
    """
    session.sql(sql).collect()
    logging.info(f"Created table {table_fqn}")


def add_metadata_columns(session: Session, table_fqn: str):
    session.sql(f"ALTER TABLE {table_fqn} ADD COLUMN _stg_file_name TEXT").collect()
    session.sql(f"ALTER TABLE {table_fqn} ADD COLUMN _stg_file_row_number NUMBER").collect()
    session.sql(f"ALTER TABLE {table_fqn} ADD COLUMN _stg_file_load_ts TIMESTAMP_LTZ").collect()
    logging.info(f"Added metadata columns to {table_fqn}")


def load_csv(session: Session, table_fqn: str, stage_path: str, load_format: str):
    col_list = [
        row[0]
        for row in session.sql(f"DESCRIBE TABLE {table_fqn}").collect()
        if not row[0].startswith("_STG_")
    ]
    select_cols = ", ".join([f'${i+1}' for i in range(len(col_list))])
    sql = f"""
        COPY INTO {table_fqn} ({', '.join([f'"{c}"' for c in col_list])}, _stg_file_name, _stg_file_row_number, _stg_file_load_ts)
        FROM (
            SELECT
                {select_cols},
                METADATA$FILENAME,
                METADATA$FILE_ROW_NUMBER,
                CURRENT_TIMESTAMP()
            FROM '{stage_path}'
            (FILE_FORMAT => '{load_format}')
        )
    """
    result = session.sql(sql).collect()
    logging.info(f"CSV COPY INTO {table_fqn}: {result}")


def load_json(session: Session, table_fqn: str, stage_path: str, load_format: str, file_format: str):
    inferred = session.sql(f"""
        SELECT COLUMN_NAME, TYPE, EXPRESSION
        FROM TABLE(INFER_SCHEMA(
            LOCATION => '{stage_path}',
            FILE_FORMAT => '{file_format}'
        ))
        ORDER BY ORDER_ID
    """).collect()

    select_parts = [
        f'CAST($1:"{row[0]}" AS {row[1]}) AS "{row[0]}"'
        for row in inferred
    ]

    select_expr = ", ".join(select_parts)
    target_cols = ", ".join([f'"{row[0]}"' for row in inferred])

    sql = f"""
        COPY INTO {table_fqn} ({target_cols}, _stg_file_name, _stg_file_row_number, _stg_file_load_ts)
        FROM (
            SELECT
                {select_expr},
                METADATA$FILENAME,
                METADATA$FILE_ROW_NUMBER,
                CURRENT_TIMESTAMP()
            FROM '{stage_path}'
            (FILE_FORMAT => '{load_format}')
        )
    """

    result = session.sql(sql).collect()
    logging.info(f"JSON COPY INTO {table_fqn}: {result}")

def load_parquet(session: Session, table_fqn: str, stage_path: str, load_format: str, file_format: str):
    inferred = session.sql(f"""
        SELECT COLUMN_NAME, TYPE, EXPRESSION
        FROM TABLE(INFER_SCHEMA(
            LOCATION => '{stage_path}',
            FILE_FORMAT => '{file_format}'
        ))
        ORDER BY ORDER_ID
    """).collect()

    # ✅ Use Snowflake-provided expressions (FIX)
    select_parts = [
        f'CAST($1:"{row[0]}" AS {row[1]}) AS "{row[0]}"'
        for row in inferred
    ]   

    select_expr = ", ".join(select_parts)
    target_cols = ", ".join([f'"{row[0]}"' for row in inferred])

    sql = f"""
        COPY INTO {table_fqn} ({target_cols}, _stg_file_name, _stg_file_row_number, _stg_file_load_ts)
        FROM (
            SELECT
                {select_expr},
                METADATA$FILENAME,
                METADATA$FILE_ROW_NUMBER,
                CURRENT_TIMESTAMP()
            FROM '{stage_path}'
            (FILE_FORMAT => '{load_format}')
        )
    """

    result = session.sql(sql).collect()
    logging.info(f"PARQUET COPY INTO {table_fqn}: {result}")

def main():
    session = get_session()
    logging.info("Connected to Snowflake")

    try:
        for cfg in FILE_CONFIGS:
            table_fqn = f"{DB}.{SCHEMA}.{cfg['name']}"
            logging.info(f"\n--- Processing {cfg['name']} ({cfg['file_type']}) ---")

            create_table_from_schema(session, table_fqn, cfg["stage_path"], cfg["file_format"])
            add_metadata_columns(session, table_fqn)

            if cfg["file_type"] == "csv":
                load_csv(session, table_fqn, cfg["stage_path"], cfg["load_format"])
            elif cfg["file_type"] == "json":
                load_json(session, table_fqn, cfg["stage_path"], cfg["load_format"], cfg["file_format"])
            elif cfg["file_type"] == "parquet":
                load_parquet(session, table_fqn, cfg["stage_path"], cfg["load_format"], cfg["file_format"])

            count = session.sql(f"SELECT COUNT(*) FROM {table_fqn}").collect()[0][0]
            logging.info(f"{table_fqn} loaded with {count} rows")

        logging.info("\n=== ALL LOADS COMPLETE ===")

    except Exception as e:
        logging.error(f"CRITICAL ERROR: {e}")
        raise
    finally:
        session.close()


if __name__ == "__main__":
    main()

    