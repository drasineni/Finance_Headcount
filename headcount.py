import sys
import os
import pyodbc
import traceback
from datetime import datetime, timedelta
import urllib
import pandas as pd
from sqlalchemy import create_engine, text
import json
from sqlalchemy.dialects import registry
import snowflake.connector
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend

def is_third_working_day():
    today = pd.Timestamp.today().normalize()
    month = today.month
    year = today.year
    
    # Get last day of the month
    last_day = pd.date_range(start=f"{year}-{month:02d}-01", end=f"{year}-{month:02d}-28") + pd.offsets.MonthEnd(0)
    last_day = last_day[-1]
    
    # Generate all days in the month
    all_days = pd.date_range(start=f"{year}-{month:02d}-01", end=last_day)
    
    # Keep only weekdays (Mon-Fri)
    working_days = [d for d in all_days if d.weekday() < 5]
    
    # Check if today is the 3rd working day
    if len(working_days) >= 3 and today == working_days[2]:
        return True
    return False


if not is_third_working_day():
    print("Not the 3rd working day of the month. Exiting.")
    sys.exit(0)


LOG_DIR = r"//bird/pss_finance_etl_loader/PA_SBGF_Feeds/run_logs/hc_feed_logs"
os.makedirs(LOG_DIR, exist_ok=True)


LOG_FILE = os.path.join(
    LOG_DIR, f"finance_headcount_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
)

def log_message(message: str):
    """Log message to both console and log file"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    entry = f"[{timestamp}] {message}"
    print(entry)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(entry + "\n")


# Register Snowflake dialect
registry.register('snowflake', 'snowflake.sqlalchemy', 'dialect')

# Load config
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
connection_string = f"mssql+pyodbc:///?odbc_connect={params}"
source_engine = create_engine(connection_string)

# Snowflake connection
snowflake_conn_params = config['snowflake']

# Load secrets from secrets.json
with open(snowflake_conn_params['credentials_path'], 'r') as secrets_file:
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
    user=secrets['user'],
    account=secrets['account'],
    private_key=der_private_key,
    warehouse=snowflake_conn_params['warehouse'],
    database=snowflake_conn_params['database'],
    schema=snowflake_conn_params['schema'],
    role=snowflake_conn_params['role']
)
curs = snowflake_conn.cursor()

snowflake_engine = create_engine(
    f"snowflake://{secrets['user']}@{secrets['account']}/"
    f"{snowflake_conn_params['database']}/{snowflake_conn_params['schema']}?"
    f"warehouse={snowflake_conn_params['warehouse']}&role={snowflake_conn_params['role']}",
    connect_args={"private_key": der_private_key}
)


def get_snowflake_table_schema(table_name):
    query = f"DESC TABLE {table_name}"
    df = pd.read_sql(query, snowflake_engine)
    return df['name'].tolist()

def alter_snowflake_table(df, table_name):
    existing_columns = get_snowflake_table_schema(table_name)
    new_columns = [col for col in df.columns if col.upper() not in [c.upper() for c in existing_columns]]

    for col in new_columns:
        dtype = str(df[col].dtype)
        if 'int' in dtype:
            snowflake_type = 'NUMBER'
        elif 'float' in dtype:
            snowflake_type = 'FLOAT'
        elif 'datetime' in dtype:
            snowflake_type = 'TIMESTAMP_NTZ'
        else:
            snowflake_type = 'VARCHAR'

        alter_query = f'ALTER TABLE {table_name} ADD COLUMN {col} {snowflake_type}'
        try:
            curs.execute(alter_query)
            log_message(f"Added column {col} to {table_name}.")
        except Exception as e:
            log_message(f"Error adding column {col}: {e}")


def read_history_data():
    query = "SELECT * FROM dbo.finance_headcount ORDER BY snapshot_dt DESC"
    df = pd.read_sql(query, source_engine)
    log_message("Historical data read successfully.")
    return df

def read_incr_data(max_date):
    log_message(f"Reading incremental data after {max_date}...")
    if isinstance(max_date, str):
        from datetime import datetime as dt
        max_date = dt.strptime(max_date, "%Y-%m-%d").date()
    query = "SELECT * FROM dbo.finance_headcount WHERE snapshot_dt > ? ORDER BY snapshot_dt DESC"
    df = pd.read_sql(query, source_engine, params=(max_date,))
    log_message("Incremental data read successfully.")
    return df

def write_to_snowflake(df, table_name, chunksize=100000):
    log_message(f"Writing data to Snowflake table {table_name}...")
    try:
        for start in range(0, len(df), chunksize):
            alter_snowflake_table(df, table_name)
            end = start + chunksize
            chunk = df.iloc[start:end]
            chunk.to_sql(table_name, snowflake_engine, if_exists='append', index=False)
            log_message(f"Data chunk {start} to {end} written successfully.")
        log_message("All data written to Snowflake.")
    except Exception as e:
        log_message(f"Error writing data to Snowflake: {e}")
        raise  # rethrow so job fails

def get_max_timestamp():
    try:
        query = "SELECT max(snapshot_dt) FROM PA_FINANCE_HEADCOUNT"
        max_timestamp = pd.read_sql(query, snowflake_engine)
        log_message("Max snapshot_dt retrieved from Snowflake.")
        return max_timestamp.iloc[0, 0]
    except Exception as e:
        log_message(f"Error retrieving max timestamp: {e}")
        return None


def main():
    try:

        max_date = get_max_timestamp()

        if max_date:
            log_message(f"Max date found: {max_date}")
            df_incr = read_incr_data(max_date)
            if df_incr.empty:
                log_message("No new incremental data found.")
            else:
                write_to_snowflake(df_incr, 'pa_finance_headcount')
        else:
            log_message("No max date found, loading full history...")
            df_history = read_history_data()
            write_to_snowflake(df_history, 'pa_finance_headcount')

        log_message("==== Finance Headcount Job SUCCESS ====")
        sys.exit(0)

    except Exception as e:
        log_message(f"Job failed with error: {e}")
        with open(LOG_FILE, "a") as f:
            traceback.print_exc(file=f)
        sys.exit(1)

    finally:
        try:
            source_engine.dispose()
            snowflake_conn.close()
            log_message("Connections closed.")
        except Exception as e:
            log_message(f"Error closing connections: {e}")


if __name__ == "__main__":
    main()



