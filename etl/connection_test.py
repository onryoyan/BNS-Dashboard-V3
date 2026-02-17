import os
from dotenv import load_dotenv
import pymysql
import psycopg2

load_dotenv()

print("Testing Sales MySQL...")
try:
    conn = pymysql.connect(
        host=os.getenv("SALES_HOST"),
        port=int(os.getenv("SALES_PORT")),
        user=os.getenv("SALES_USER"),
        password=os.getenv("SALES_PASS"),
        database=os.getenv("SALES_DB")
    )
    print("✅ Sales DB connected")
    conn.close()
except Exception as e:
    print("❌ Sales DB failed:", e)

print("Testing Accounting Postgres...")
try:
    conn = psycopg2.connect(
        host=os.getenv("ACCT_HOST"),
        port=int(os.getenv("ACCT_PORT")),
        user=os.getenv("ACCT_USER"),
        password=os.getenv("ACCT_PASS"),
        dbname=os.getenv("ACCT_DB")
    )
    print("✅ Accounting DB connected")
    conn.close()
except Exception as e:
    print("❌ Accounting DB failed:", e)

print("Testing Warehouse Postgres...")
try:
    conn = psycopg2.connect(
        host=os.getenv("WH_HOST"),
        port=int(os.getenv("WH_PORT")),
        user=os.getenv("WH_USER"),
        password=os.getenv("WH_PASS"),
        dbname=os.getenv("WH_DB")
    )
    print("✅ Warehouse DB connected")
    conn.close()
except Exception as e:
    print("❌ Warehouse DB failed:", e)
