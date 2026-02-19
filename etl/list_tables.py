import os
from dotenv import load_dotenv
import pymysql
import psycopg2

load_dotenv()

def list_mysql_tables():
    print("\n=== Sales DB (MySQL) ===")
    try:
        conn = pymysql.connect(
            host=os.getenv("SALES_HOST"),
            port=int(os.getenv("SALES_PORT")),
            user=os.getenv("SALES_USER"),
            password=os.getenv("SALES_PASS"),
            database=os.getenv("SALES_DB"),
        )
        cursor = conn.cursor()
        cursor.execute("SHOW TABLES;")
        tables = cursor.fetchall()

        if tables:
            for table in tables:
                print(" -", table[0])
        else:
            print(" (No tables found)")

        conn.close()
    except Exception as e:
        print("❌ Sales DB error:", e)


def list_postgres_tables(label, host, port, user, password, dbname):
    print(f"\n=== {label} ===")
    try:
        conn = psycopg2.connect(
            host=host,
            port=int(port),
            user=user,
            password=password,
            dbname=dbname,
        )
        cursor = conn.cursor()
        cursor.execute("""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public';
        """)
        tables = cursor.fetchall()

        if tables:
            for table in tables:
                print(" -", table[0])
        else:
            print(" (No tables found)")

        conn.close()
    except Exception as e:
        print(f"❌ {label} error:", e)


if __name__ == "__main__":
    list_mysql_tables()

    list_postgres_tables(
        "Accounting DB (PostgreSQL)",
        os.getenv("ACCT_HOST"),
        os.getenv("ACCT_PORT"),
        os.getenv("ACCT_USER"),
        os.getenv("ACCT_PASS"),
        os.getenv("ACCT_DB"),
    )

    list_postgres_tables(
        "Warehouse DB (PostgreSQL)",
        os.getenv("WH_HOST"),
        os.getenv("WH_PORT"),
        os.getenv("WH_USER"),
        os.getenv("WH_PASS"),
        os.getenv("WH_DB"),
    )
