from dotenv import load_dotenv
import snowflake.connector
import os
from snowflake.connector.pandas_tools import write_pandas

load_dotenv()
def get_connection():
    conn = snowflake.connector.connect(
        user = os.getenv("SNOWFLAKE_USER"),
        private_key_file = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH"),
        account = os.getenv("SNOWFLAKE_ACCOUNT"),
        role = os.getenv("SNOWFLAKE_ROLE"),
        warehouse = os.getenv("SNOWFLAKE_WAREHOUSE"),
        database = os.getenv("SNOWFLAKE_DATABASE"),
        authenticator="SNOWFLAKE_JWT"
    )
    return conn

def merge_dataframe(conn, df, target_table, key_columns):
    if df.empty:
        print("No rows to load.")
        return

    df = df.drop_duplicates(subset=key_columns, keep="last")
    df = df.dropna(subset=key_columns)
    
    stage_table = f"{target_table}_STAGE"
    write_pandas(
        conn,
        df,
        table_name=stage_table,
        schema="RAW",
        auto_create_table=True,
        overwrite=True,
        table_type="temporary",
        quote_identifiers=False,
    )

    cols = list(df.columns)
    non_key_cols = [c for c in cols if c not in key_columns]

    on_clause = " AND ".join(f"t.{k} = s.{k}" for k in key_columns)
    update_clause = ", ".join(f"t.{c} = s.{c}" for c in non_key_cols)
    insert_cols = ", ".join(cols)
    insert_vals = ", ".join(f"s.{c}" for c in cols)

    sql = f"""
        MERGE INTO RAW.{target_table} t
        USING RAW.{stage_table} s
        ON {on_clause}
        WHEN MATCHED THEN UPDATE SET
            {update_clause},
            t._LOADED_AT = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT ({insert_cols}, _LOADED_AT)
            VALUES ({insert_vals}, CURRENT_TIMESTAMP())
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        inserted, updated = cur.fetchone()

    print(f"{target_table}: {inserted} inserted, {updated} updated")
    return inserted, updated

if __name__ == "__main__":
    connection = get_connection()
    with connection.cursor() as cur:
        cur.execute("SELECT CURRENT_USER(), CURRENT_DATABASE(), CURRENT_WAREHOUSE()")
        current_user, current_database, current_warehouse = cur.fetchone()
        print(f"Current User: {current_user}")
        print(f"Current Database: {current_database}")
        print(f"Current Warehouse: {current_warehouse}")
    connection.close()