import urllib
import pandas as pd
from sqlalchemy import create_engine, text
import json
from sqlalchemy.dialects import registry
import snowflake.connector
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend
from pandas.tseries.offsets import MonthEnd
from datetime import datetime, timedelta
import os
import tempfile
import logging
import traceback
import sys

# Configure logging
log_dir = r"//bird/pss_finance_etl_loader/PA_SBGF_Feeds/run_logs/job_catalog_feed_logs"
try:
    os.makedirs(log_dir, exist_ok=True)
    log_file_dir = log_dir
except Exception as e:
    # Fallback to local temp directory if network path isn't writable
    fallback_dir = os.path.join(tempfile.gettempdir(), "PA_SBGF_Feeds_Run_Logs")
    os.makedirs(fallback_dir, exist_ok=True)
    log_file_dir = fallback_dir
    print(f"Warning: unable to create log dir '{log_dir}', using fallback '{fallback_dir}': {e}")

log_file = os.path.join(log_file_dir, f"Job_Catalog_Feed_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file, mode='a'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Register Snowflake dialect
registry.register('snowflake', 'snowflake.sqlalchemy', 'dialect')

# Load configuration
with open(r'//bird/pss_finance_etl_loader/PA_SBGF_Feeds/config.json', 'r') as config_file:
    config = json.load(config_file)

# SQL Server connection
sql_server_params = config['sql_server']
params = urllib.parse.quote_plus(
    f"DRIVER={sql_server_params['driver']};"
    f"SERVER={sql_server_params['server']};"
    f"DATABASE={sql_server_params['database']};"
    f"UID={sql_server_params['username']};"
    f"PWD={sql_server_params['password']};"
    f"TrustServerCertificate=YES"  
)
source_engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}")

# Snowflake connection using RSA key
snowflake_conn_params = config['snowflake']

# Load secrets (user, account, private key passphrase) from external secrets.json
with open(snowflake_conn_params.get('credentials_path'), 'r') as secrets_file:
    secrets = json.load(secrets_file)

with open(snowflake_conn_params['private_key_path'], 'rb') as key_file:
    encrypted_key = key_file.read()

private_key = serialization.load_pem_private_key(
    encrypted_key,
    password=secrets['private_key_passphrase'].encode(),
    backend=default_backend()
)

der_private_key = private_key.private_bytes(
    encoding=serialization.Encoding.DER,
    format=serialization.PrivateFormat.PKCS8,
    encryption_algorithm=serialization.NoEncryption()
)

snowflake_conn = snowflake.connector.connect(
    user=secrets.get('user'),
    account=secrets.get('account'),
    private_key=der_private_key,
    warehouse=snowflake_conn_params['warehouse'],
    database=snowflake_conn_params['database'],
    schema=snowflake_conn_params['schema'],
    role=snowflake_conn_params['role']
)

connection_string = (
    f"snowflake://{secrets.get('user')}@{secrets.get('account')}/"
    f"{snowflake_conn_params['database']}/{snowflake_conn_params['schema']}?"
    f"warehouse={snowflake_conn_params['warehouse']}&role={snowflake_conn_params['role']}"
)
snowflake_engine = create_engine(connection_string, connect_args={"private_key": der_private_key})


# Read data from SQL Server
def read_entire_data():
    snapshot_dt = (datetime.today() + MonthEnd(0)).date()
    created_dt = datetime.today().date()

    query = f"""
    SELECT 
        *,
        '{snapshot_dt}' AS snapshot_dt,
        CASE
            WHEN country = 'UK London Zone 1' THEN 'UK Zone 1'
            WHEN country = 'UK National Zone 2' THEN 'UK Zone 2'
            ELSE country
        END AS pay_zone,
        '{created_dt}' AS created_dt
    FROM dbo.job_catalog_fin_view
    ORDER BY 1
    """

    df = pd.read_sql(query, source_engine)
    df.columns = [col.upper() for col in df.columns]
    logger.debug("Data read successfully from SQL Server.")
    return df


# Delete current month records except today
def delete_current_month_records(table_name, created_dt):
    snapshot_dt = (pd.to_datetime(created_dt) + MonthEnd(0)).date()

    if created_dt == snapshot_dt:
        logger.debug("Today is month-end date. Skipping deletion, keeping final snapshot.")
        return

    delete_query = text(f"""
        DELETE FROM {table_name}
        WHERE SNAPSHOT_DT = :snapshot_dt
    """)

    with snowflake_engine.begin() as conn:
        result = conn.execute(
            text(f"SELECT COUNT(*) FROM {table_name} WHERE SNAPSHOT_DT = :snapshot_dt"),
            {"snapshot_dt": snapshot_dt}
        ).fetchone()
        logger.info(f"Existing records for snapshot_dt={snapshot_dt}: {result[0]}")

        if result[0] > 0:
            conn.execute(delete_query, {"snapshot_dt": snapshot_dt})
            logger.info(f"Successfully deleted {result[0]} rows for snapshot_dt={snapshot_dt}")
        else:
            logger.info("No existing rows to delete for this month.")


# Write data to Snowflake
def write_to_snowflake(df, table_name, chunksize=100000):
    logger.info(f"Writing data to Snowflake table `{table_name}`...")
    try:
        for start in range(0, len(df), chunksize):
            end = start + chunksize
            chunk = df.iloc[start:end]
            chunk.to_sql(table_name, snowflake_engine, if_exists='append', index=False)
            logger.info(f"Data chunk {start} to {end} written successfully.")
        logger.info("All data written to Snowflake successfully.")
    except Exception as e:
        logger.error(f"Error writing data to Snowflake: {e}")
        print(f"Error writing data to Snowflake: {e}")
        raise


def main():
    table_name = "pa_job_catalog"
    created_dt = datetime.today().date()
    first_day_of_month = created_dt.replace(day=1)

    df = read_entire_data()

    if created_dt == first_day_of_month:
        logger.debug("First day of the month — appending data.")
        write_to_snowflake(df, table_name)
    else:
        logger.debug("Deleting month-to-date records before inserting today's data.")
        delete_current_month_records(table_name, created_dt)
        write_to_snowflake(df, table_name)

    source_engine.dispose()
    snowflake_conn.close()
    logger.debug("Connections closed. Script completed successfully.")


if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        logger.error(f"Script failed with error: {e}", exc_info=True)
        sys.exit(1)  
