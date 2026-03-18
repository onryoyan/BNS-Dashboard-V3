import os
from dotenv import load_dotenv
import pymysql
import psycopg2

load_dotenv()


def inspect_mysql_table(table_name):
    conn = pymysql.connect(
        host=os.getenv("SALES_HOST"),
        port=int(os.getenv("SALES_PORT")),
        user=os.getenv("SALES_USER"),
        password=os.getenv("SALES_PASS"),
        database=os.getenv("SALES_DB")
    )
    try:
        with conn.cursor() as cursor:
            print(f"\n=== MySQL: {table_name} ===")
            cursor.execute(f"DESCRIBE {table_name};")
            for row in cursor.fetchall():
                print(row)
    finally:
        conn.close()


def inspect_postgres_table(host, port, user, password, dbname, table_name, label):
    conn = psycopg2.connect(
        host=host,
        port=int(port),
        user=user,
        password=password,
        dbname=dbname
    )
    try:
        with conn.cursor() as cursor:
            print(f"\n=== PostgreSQL ({label}): {table_name} ===")
            cursor.execute("""
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_name = %s
                ORDER BY ordinal_position;
            """, (table_name,))
            for row in cursor.fetchall():
                print(row)
    finally:
        conn.close()


if __name__ == "__main__":
    inspect_mysql_table("transactions")

    inspect_postgres_table(
        os.getenv("ACCT_HOST"),
        os.getenv("ACCT_PORT"),
        os.getenv("ACCT_USER"),
        os.getenv("ACCT_PASS"),
        os.getenv("ACCT_DB"),
        "transactions",
        "Accounting DB"
    )

    warehouse_tables = [
        "sales_transactions",
        "accounting_transactions",
        "valid_sales",
        "data_quality_log",
        "etl_log",
        "business_rules",
        "validation_statuses"
    ]

    for table in warehouse_tables:
        inspect_postgres_table(
            os.getenv("WH_HOST"),
            os.getenv("WH_PORT"),
            os.getenv("WH_USER"),
            os.getenv("WH_PASS"),
            os.getenv("WH_DB"),
            table,
            "Warehouse DB"
        )