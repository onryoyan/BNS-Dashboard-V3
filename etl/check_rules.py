import os
from dotenv import load_dotenv
import psycopg2

load_dotenv()

conn = psycopg2.connect(
    host=os.getenv("WH_HOST"),
    port=int(os.getenv("WH_PORT")),
    user=os.getenv("WH_USER"),
    password=os.getenv("WH_PASS"),
    dbname=os.getenv("WH_DB")
)

try:
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT rule_name, rule_category, threshold_value, is_active
            FROM business_rules
            ORDER BY rule_name;
        """)
        rows = cursor.fetchall()

        print("\n=== business_rules ===")
        for row in rows:
            print(row)
finally:
    conn.close()