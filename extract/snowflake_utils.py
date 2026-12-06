from dotenv import load_dotenv
import snowflake.connector
import os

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

if __name__ == "__main__":
    connection = get_connection()
    with connection.cursor() as cur:
        cur.execute("SELECT CURRENT_USER(), CURRENT_DATABASE(), CURRENT_WAREHOUSE()")
        current_user, current_database, current_warehouse = cur.fetchone()
        print(f"Current User: {current_user}")
        print(f"Current Database: {current_database}")
        print(f"Current Warehouse: {current_warehouse}")
    connection.close()