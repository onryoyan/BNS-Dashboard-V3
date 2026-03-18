import os
from datetime import datetime, date
from decimal import Decimal
from collections import defaultdict
from dotenv import load_dotenv
import pymysql
import psycopg2

load_dotenv()

DEFAULT_THRESHOLDS = {
    "cross_source_variance_pct": Decimal("5.00"),
    "inventory_aging_days": 90,
    "forecast_error_rate_pct": Decimal("20.00"),
    "data_timeliness_hours": 24,
    "supplier_late_rate_pct": Decimal("15.00"),
    "supplier_variability_days": Decimal("5.00"),
}


# --------------------------------------------------
# CONNECTIONS
# --------------------------------------------------
def get_sales_conn():
    return pymysql.connect(
        host=os.getenv("SALES_HOST"),
        port=int(os.getenv("SALES_PORT")),
        user=os.getenv("SALES_USER"),
        password=os.getenv("SALES_PASS"),
        database=os.getenv("SALES_DB"),
        cursorclass=pymysql.cursors.DictCursor
    )


def get_acct_conn():
    return psycopg2.connect(
        host=os.getenv("ACCT_HOST"),
        port=int(os.getenv("ACCT_PORT")),
        user=os.getenv("ACCT_USER"),
        password=os.getenv("ACCT_PASS"),
        dbname=os.getenv("ACCT_DB")
    )


def get_wh_conn():
    return psycopg2.connect(
        host=os.getenv("WH_HOST"),
        port=int(os.getenv("WH_PORT")),
        user=os.getenv("WH_USER"),
        password=os.getenv("WH_PASS"),
        dbname=os.getenv("WH_DB")
    )


# --------------------------------------------------
# HELPERS
# --------------------------------------------------
def safe_decimal(value):
    if value is None:
        return Decimal("0.00")
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def safe_int(value, default=0):
    try:
        return int(value)
    except Exception:
        return default


def calculate_variance_percentage(left_value, right_value):
    left_value = safe_decimal(left_value)
    right_value = safe_decimal(right_value)

    if right_value == 0:
        if left_value == 0:
            return Decimal("0.00")
        return Decimal("100.00")

    variance = abs((left_value - right_value) / right_value) * Decimal("100")
    return variance.quantize(Decimal("0.01"))


def hours_between(older_dt, newer_dt):
    return (newer_dt - older_dt).total_seconds() / 3600


def decimal_avg(values):
    if not values:
        return Decimal("0.00")
    total = sum([safe_decimal(v) for v in values], Decimal("0.00"))
    return (total / Decimal(str(len(values)))).quantize(Decimal("0.01"))


def decimal_stddev(values):
    if not values:
        return Decimal("0.00")

    mean = decimal_avg(values)
    squared = []

    for v in values:
        diff = safe_decimal(v) - mean
        squared.append(diff * diff)

    variance = sum(squared, Decimal("0.00")) / Decimal(str(len(squared)))
    return variance.sqrt().quantize(Decimal("0.01")) if variance != 0 else Decimal("0.00")


def get_status_id(conn, status_name):
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT status_id
            FROM validation_statuses
            WHERE UPPER(status_name) = UPPER(%s)
            LIMIT 1
        """, (status_name,))
        row = cursor.fetchone()
        if not row:
            raise Exception(f"Missing validation status: {status_name}")
        return row[0]


def get_rule_threshold(conn, keywords, default_value):
    clauses = []
    params = []

    for kw in keywords:
        clauses.append("LOWER(rule_name) LIKE LOWER(%s)")
        params.append(f"%{kw}%")

    where_sql = " OR ".join(clauses)

    with conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT threshold_value
            FROM business_rules
            WHERE is_active = TRUE
              AND ({where_sql})
            ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST
            LIMIT 1
        """, tuple(params))
        row = cursor.fetchone()

    if row and row[0] is not None:
        if isinstance(default_value, int):
            return int(row[0])
        return safe_decimal(row[0]).quantize(Decimal("0.01"))

    return default_value


def get_existing_rule_name(conn, keywords, fallback_label):
    """
    Returns a real active rule_name from business_rules so FK constraints pass.
    """
    clauses = []
    params = []

    for kw in keywords:
        clauses.append("LOWER(rule_name) LIKE LOWER(%s)")
        params.append(f"%{kw}%")

    with conn.cursor() as cursor:
        if clauses:
            where_sql = " OR ".join(clauses)
            cursor.execute(f"""
                SELECT rule_name
                FROM business_rules
                WHERE is_active = TRUE
                  AND ({where_sql})
                ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST, rule_name
                LIMIT 1
            """, tuple(params))
            row = cursor.fetchone()
            if row:
                return row[0]

        cursor.execute("""
            SELECT rule_name
            FROM business_rules
            WHERE is_active = TRUE
            ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST, rule_name
            LIMIT 1
        """)
        row = cursor.fetchone()
        if row:
            return row[0]

    raise Exception(
        f"Could not find an active business rule for {fallback_label}. "
        f"Please verify business_rules contains active rows."
    )


def get_sales_source_id(conn):
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT source_id
                FROM source_systems
                WHERE LOWER(source_name) LIKE LOWER(%s)
                LIMIT 1
            """, ("%sales%",))
            row = cursor.fetchone()
            if row:
                return row[0]
    except Exception:
        pass

    return 1


def table_exists_postgres(conn, table_name):
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name = %s
            )
        """, (table_name,))
        return cursor.fetchone()[0]


def get_postgres_columns(conn, table_name):
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = %s
            ORDER BY ordinal_position
        """, (table_name,))
        return [row[0] for row in cursor.fetchall()]


def first_present(columns, candidates):
    for c in candidates:
        if c in columns:
            return c
    return None


# --------------------------------------------------
# EXTRACT
# --------------------------------------------------
def extract_sales_transactions():
    query = """
        SELECT
            transaction_id,
            transaction_date,
            product_id,
            product_name,
            quantity,
            unit_price,
            total_amount,
            created_at,
            category_id,
            location_id
        FROM transactions
        ORDER BY transaction_date, transaction_id
    """
    conn = get_sales_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return cursor.fetchall()
    finally:
        conn.close()


def extract_accounting_transactions():
    query = """
        SELECT
            t.transaction_id,
            t.transaction_date,
            t.product_id,
            t.product_name,
            t.quantity,
            t.unit_price,
            t.total_amount,
            t.recorded_at,
            t.account_id,
            ac.account_code
        FROM transactions t
        LEFT JOIN account_codes ac
            ON t.account_id = ac.account_id
        ORDER BY t.transaction_date, t.transaction_id
    """
    conn = get_acct_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            cols = [desc[0] for desc in cursor.description]
            return [dict(zip(cols, row)) for row in cursor.fetchall()]
    finally:
        conn.close()


# --------------------------------------------------
# WAREHOUSE LOOKUPS
# --------------------------------------------------
def get_valid_product_ids(conn):
    with conn.cursor() as cursor:
        cursor.execute("SELECT product_id FROM dim_product")
        return {row[0] for row in cursor.fetchall()}


# --------------------------------------------------
# LOAD valid_sales
# --------------------------------------------------
def clear_valid_sales(conn):
    with conn.cursor() as cursor:
        cursor.execute("DELETE FROM valid_sales;")
    conn.commit()


def filter_sales_rows_by_dim_product(sales_rows, valid_product_ids):
    valid_rows = []
    skipped_rows = []

    for row in sales_rows:
        if row["product_id"] in valid_product_ids:
            valid_rows.append(row)
        else:
            skipped_rows.append(row)

    return valid_rows, skipped_rows


def load_valid_sales(conn, sales_rows, source_id):
    insert_sql = """
        INSERT INTO valid_sales (
            transaction_date,
            product_id,
            quantity,
            unit_price,
            total_amount,
            source_id,
            loaded_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """

    inserted = 0
    loaded_at = datetime.now()

    with conn.cursor() as cursor:
        for row in sales_rows:
            cursor.execute(insert_sql, (
                row["transaction_date"],
                row["product_id"],
                row["quantity"],
                safe_decimal(row["unit_price"]),
                safe_decimal(row["total_amount"]),
                source_id,
                loaded_at
            ))
            inserted += 1

    conn.commit()
    return inserted


# --------------------------------------------------
# DATA QUALITY LOG
# --------------------------------------------------
def clear_metric_log(conn, metric_name):
    with conn.cursor() as cursor:
        cursor.execute("""
            DELETE FROM data_quality_log
            WHERE metric_name = %s
        """, (metric_name,))
    conn.commit()


def insert_quality_log_rows(conn, rows):
    pass_status_id = get_status_id(conn, "PASS")
    fail_status_id = get_status_id(conn, "FAIL")

    insert_sql = """
        INSERT INTO data_quality_log (
            metric_name,
            check_date,
            status_id,
            details,
            can_display,
            variance_percentage,
            sales_total,
            accounting_total,
            checked_at,
            rule_name
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    checked_at = datetime.now()
    inserted = 0

    with conn.cursor() as cursor:
        for row in rows:
            status_id = pass_status_id if row["status_name"] == "PASS" else fail_status_id

            cursor.execute(insert_sql, (
                row["metric_name"],
                row["check_date"],
                status_id,
                row["details"],
                row["can_display"],
                row.get("variance_percentage"),
                row.get("sales_total"),
                row.get("accounting_total"),
                checked_at,
                row["rule_name"]
            ))
            inserted += 1

    conn.commit()
    return inserted


# --------------------------------------------------
# CORE BEHAVIOR 1: CROSS-SOURCE VALIDATION
# --------------------------------------------------
def summarize_daily_totals(rows):
    totals = defaultdict(lambda: Decimal("0.00"))
    for row in rows:
        totals[row["transaction_date"]] += safe_decimal(row["total_amount"])
    return totals


def build_cross_source_rows(sales_rows, acct_rows, threshold_pct, rule_name):
    metric_name = "Cross Source Validation"

    sales_daily = summarize_daily_totals(sales_rows)
    acct_daily = summarize_daily_totals(acct_rows)

    all_dates = sorted(set(sales_daily.keys()) | set(acct_daily.keys()))
    rows = []

    for check_date in all_dates:
        sales_total = sales_daily.get(check_date, Decimal("0.00"))
        acct_total = acct_daily.get(check_date, Decimal("0.00"))
        variance_pct = calculate_variance_percentage(sales_total, acct_total)

        is_conflict = variance_pct > threshold_pct

        rows.append({
            "metric_name": metric_name,
            "check_date": check_date,
            "status_name": "FAIL" if is_conflict else "PASS",
            "details": (
                f"POS total = {sales_total}, Accounting total = {acct_total}, "
                f"Variance = {variance_pct}%. "
                f"{'Conflicting sources - suppress KPI.' if is_conflict else 'Sources aligned - display KPI.'}"
            ),
            "can_display": not is_conflict,
            "variance_percentage": variance_pct,
            "sales_total": sales_total,
            "accounting_total": acct_total,
            "rule_name": rule_name
        })

    return rows


# --------------------------------------------------
# CORE BEHAVIOR 2: INVENTORY AGING
# --------------------------------------------------
def build_inventory_aging_rows(sales_rows, aging_days_threshold, rule_name):
    metric_name = "Inventory Aging"
    latest_txn_date = max([row["transaction_date"] for row in sales_rows]) if sales_rows else date.today()

    last_sale_by_product = {}

    for row in sales_rows:
        product_id = row["product_id"]
        txn_date = row["transaction_date"]
        if product_id not in last_sale_by_product or txn_date > last_sale_by_product[product_id]:
            last_sale_by_product[product_id] = txn_date

    rows = []

    for product_id, last_sale_date in sorted(last_sale_by_product.items()):
        days_since_sale = (latest_txn_date - last_sale_date).days
        is_dead_stock = days_since_sale > aging_days_threshold

        rows.append({
            "metric_name": metric_name,
            "check_date": latest_txn_date,
            "status_name": "FAIL" if is_dead_stock else "PASS",
            "details": (
                f"Product {product_id} last sold on {last_sale_date}. "
                f"Days since last sale = {days_since_sale}. "
                f"{'Classified as dead stock.' if is_dead_stock else 'Inventory aging within threshold.'}"
            ),
            "can_display": True,
            "variance_percentage": None,
            "sales_total": None,
            "accounting_total": None,
            "rule_name": rule_name
        })

    return rows


# --------------------------------------------------
# CORE BEHAVIOR 3: FORECAST RELIABILITY
# --------------------------------------------------
def try_extract_forecast_rows(conn):
    candidate_tables = [
        "forecast_history",
        "forecast_accuracy",
        "forecasts",
        "valid_forecast_accuracy"
    ]

    for table_name in candidate_tables:
        if not table_exists_postgres(conn, table_name):
            continue

        columns = get_postgres_columns(conn, table_name)

        date_col = first_present(columns, ["week_start", "forecast_date", "date", "check_date"])
        forecast_col = first_present(columns, ["forecast_qty", "forecast_value", "forecast_amount", "forecast_total"])
        actual_col = first_present(columns, ["actual_qty", "actual_value", "actual_amount", "actual_total"])

        if not date_col or not forecast_col or not actual_col:
            continue

        with conn.cursor() as cursor:
            cursor.execute(f"""
                SELECT {date_col}, {forecast_col}, {actual_col}
                FROM {table_name}
                WHERE {date_col} IS NOT NULL
                ORDER BY {date_col} DESC
                LIMIT 28
            """)
            rows = cursor.fetchall()

        normalized = []
        for r in rows:
            normalized.append({
                "forecast_date": r[0],
                "forecast_value": r[1],
                "actual_value": r[2]
            })

        return normalized

    return []


def build_forecast_reliability_rows(forecast_rows, error_threshold_pct, rule_name):
    metric_name = "Forecast Reliability"

    if not forecast_rows:
        return []

    forecast_rows = sorted(forecast_rows, key=lambda x: x["forecast_date"])
    latest_date = forecast_rows[-1]["forecast_date"]
    recent_rows = forecast_rows[-28:]

    error_rates = []

    for row in recent_rows:
        forecast_val = safe_decimal(row["forecast_value"])
        actual_val = safe_decimal(row["actual_value"])

        if actual_val == 0:
            error_pct = Decimal("0.00") if forecast_val == 0 else Decimal("100.00")
        else:
            error_pct = (abs(forecast_val - actual_val) / actual_val * Decimal("100")).quantize(Decimal("0.01"))

        error_rates.append(error_pct)

    avg_error_rate = decimal_avg(error_rates)
    warning_flag = avg_error_rate > error_threshold_pct

    return [{
        "metric_name": metric_name,
        "check_date": latest_date,
        "status_name": "FAIL" if warning_flag else "PASS",
        "details": (
            f"Average forecast error over latest 4-week window = {avg_error_rate}%. "
            f"{'Yellow warning flag. Use fallback reorder method.' if warning_flag else 'Forecast reliable. Display normally.'}"
        ),
        "can_display": True,
        "variance_percentage": avg_error_rate,
        "sales_total": None,
        "accounting_total": None,
        "rule_name": rule_name
    }]


# --------------------------------------------------
# CORE BEHAVIOR 4: DATA TIMELINESS
# --------------------------------------------------
def build_data_timeliness_rows(sales_rows, acct_rows, stale_hours_threshold, rule_name):
    metric_name = "Data Timeliness"
    now_dt = datetime.now()
    rows = []

    sales_last_update = max([row["created_at"] for row in sales_rows if row.get("created_at") is not None], default=None)
    acct_last_update = max([row["recorded_at"] for row in acct_rows if row.get("recorded_at") is not None], default=None)

    for system_name, last_update in [("Sales DB", sales_last_update), ("Accounting DB", acct_last_update)]:
        if last_update is None:
            rows.append({
                "metric_name": metric_name,
                "check_date": date.today(),
                "status_name": "FAIL",
                "details": f"{system_name} has no last-update timestamp. Marking metrics as stale.",
                "can_display": False,
                "variance_percentage": None,
                "sales_total": None,
                "accounting_total": None,
                "rule_name": rule_name
            })
            continue

        age_hours = Decimal(str(round(hours_between(last_update, now_dt), 2)))
        is_stale = age_hours > Decimal(str(stale_hours_threshold))

        rows.append({
            "metric_name": metric_name,
            "check_date": last_update.date(),
            "status_name": "FAIL" if is_stale else "PASS",
            "details": (
                f"{system_name} last update = {last_update}. "
                f"Age = {age_hours} hours. "
                f"{'Stale - suppress affected metrics.' if is_stale else 'Current - display allowed.'}"
            ),
            "can_display": not is_stale,
            "variance_percentage": age_hours,
            "sales_total": None,
            "accounting_total": None,
            "rule_name": rule_name
        })

    return rows


# --------------------------------------------------
# CORE BEHAVIOR 5: SUPPLIER RISK
# --------------------------------------------------
def try_extract_supplier_rows(conn):
    candidate_tables = [
        "supplier_deliveries",
        "purchase_orders",
        "inbound_shipments",
        "supplier_performance"
    ]

    for table_name in candidate_tables:
        if not table_exists_postgres(conn, table_name):
            continue

        columns = get_postgres_columns(conn, table_name)

        supplier_col = first_present(columns, ["supplier_id", "supplier_code", "supplier_name"])
        expected_col = first_present(columns, ["expected_date", "promised_date", "due_date"])
        actual_col = first_present(columns, ["actual_date", "delivered_date", "receipt_date"])

        if not supplier_col or not expected_col or not actual_col:
            continue

        with conn.cursor() as cursor:
            cursor.execute(f"""
                SELECT {supplier_col}, {expected_col}, {actual_col}
                FROM {table_name}
                WHERE {supplier_col} IS NOT NULL
                  AND {expected_col} IS NOT NULL
                  AND {actual_col} IS NOT NULL
            """)
            rows = cursor.fetchall()

        normalized = []
        for r in rows:
            normalized.append({
                "supplier_key": r[0],
                "expected_date": r[1],
                "actual_date": r[2]
            })

        return normalized

    return []


def build_supplier_risk_rows(supplier_rows, late_rate_threshold_pct, variability_days_threshold, rule_name):
    metric_name = "Supplier Risk"

    if not supplier_rows:
        return []

    grouped = defaultdict(list)
    for row in supplier_rows:
        grouped[row["supplier_key"]].append(row)

    today_date = date.today()
    rows = []

    for supplier_key, items in sorted(grouped.items(), key=lambda x: str(x[0])):
        total_deliveries = len(items)
        late_count = 0
        delays = []

        for item in items:
            expected_date = item["expected_date"]
            actual_date = item["actual_date"]
            delay_days = (actual_date - expected_date).days
            delays.append(delay_days)
            if delay_days > 0:
                late_count += 1

        late_rate = (
            Decimal(str(late_count)) / Decimal(str(total_deliveries)) * Decimal("100")
        ).quantize(Decimal("0.01"))
        variation_days = decimal_stddev([Decimal(str(d)) for d in delays])

        high_risk = late_rate > late_rate_threshold_pct or variation_days > variability_days_threshold

        rows.append({
            "metric_name": metric_name,
            "check_date": today_date,
            "status_name": "FAIL" if high_risk else "PASS",
            "details": (
                f"Supplier {supplier_key}: late delivery rate = {late_rate}%, "
                f"delivery variation = {variation_days} days. "
                f"{'High risk - increase safety stock recommendation.' if high_risk else 'Supplier within threshold.'}"
            ),
            "can_display": True,
            "variance_percentage": late_rate,
            "sales_total": None,
            "accounting_total": None,
            "rule_name": rule_name
        })

    return rows


# --------------------------------------------------
# ETL LOGGING
# --------------------------------------------------
def insert_etl_log(conn, job_name, start_time, end_time, status, rows_processed, error_message=None):
    with conn.cursor() as cursor:
        cursor.execute("""
            INSERT INTO etl_log (
                job_name,
                start_time,
                end_time,
                status,
                rows_processed,
                error_message,
                created_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            job_name,
            start_time,
            end_time,
            status,
            rows_processed,
            error_message,
            datetime.now()
        ))
    conn.commit()


# --------------------------------------------------
# MAIN
# --------------------------------------------------
def run_etl():
    job_name = "core_behavior_etl"
    start_time = datetime.now()
    wh_conn = None

    try:
        print("Starting ETL pipeline...")

        print("1. Extracting sales transactions...")
        sales_rows = extract_sales_transactions()
        print(f"   Extracted {len(sales_rows)} sales rows")

        print("2. Extracting accounting transactions...")
        acct_rows = extract_accounting_transactions()
        print(f"   Extracted {len(acct_rows)} accounting rows")

        wh_conn = get_wh_conn()

        print("3. Reading dim_product...")
        valid_product_ids = get_valid_product_ids(wh_conn)
        valid_sales_rows, skipped_sales_rows = filter_sales_rows_by_dim_product(sales_rows, valid_product_ids)
        print(f"   Valid rows for valid_sales: {len(valid_sales_rows)}")
        print(f"   Skipped rows missing dim_product match: {len(skipped_sales_rows)}")

        if skipped_sales_rows:
            skipped_ids = sorted({row['product_id'] for row in skipped_sales_rows})
            print("   Missing dim_product IDs:")
            for pid in skipped_ids:
                print(f"   - {pid}")

        print("4. Refreshing valid_sales...")
        clear_valid_sales(wh_conn)
        source_id = get_sales_source_id(wh_conn)
        valid_sales_loaded = load_valid_sales(wh_conn, valid_sales_rows, source_id)
        print(f"   Loaded {valid_sales_loaded} rows into valid_sales")

        # Thresholds
        cross_source_threshold = get_rule_threshold(
            wh_conn,
            ["cross", "variance", "sales", "accounting"],
            DEFAULT_THRESHOLDS["cross_source_variance_pct"]
        )
        inventory_aging_days = get_rule_threshold(
            wh_conn,
            ["inventory", "aging", "dead stock"],
            DEFAULT_THRESHOLDS["inventory_aging_days"]
        )
        forecast_error_threshold = get_rule_threshold(
            wh_conn,
            ["forecast", "error", "accuracy"],
            DEFAULT_THRESHOLDS["forecast_error_rate_pct"]
        )
        data_timeliness_hours = get_rule_threshold(
            wh_conn,
            ["timeliness", "stale", "update"],
            DEFAULT_THRESHOLDS["data_timeliness_hours"]
        )
        supplier_late_rate_threshold = get_rule_threshold(
            wh_conn,
            ["supplier", "late"],
            DEFAULT_THRESHOLDS["supplier_late_rate_pct"]
        )
        supplier_variability_days = get_rule_threshold(
            wh_conn,
            ["supplier", "variation", "variability"],
            DEFAULT_THRESHOLDS["supplier_variability_days"]
        )

        # Real FK-safe rule names
        cross_source_rule_name = get_existing_rule_name(
            wh_conn,
            ["cross", "variance", "sales", "accounting"],
            "Cross Source Validation"
        )
        inventory_aging_rule_name = get_existing_rule_name(
            wh_conn,
            ["inventory", "aging", "dead stock"],
            "Inventory Aging"
        )
        forecast_rule_name = get_existing_rule_name(
            wh_conn,
            ["forecast", "accuracy", "error"],
            "Forecast Reliability"
        )
        timeliness_rule_name = get_existing_rule_name(
            wh_conn,
            ["timeliness", "stale", "update"],
            "Data Timeliness"
        )
        supplier_rule_name = get_existing_rule_name(
            wh_conn,
            ["supplier", "late", "variation", "variability", "risk"],
            "Supplier Risk"
        )

        total_quality_rows = 0

        print("5. Running Cross-Source Validation...")
        clear_metric_log(wh_conn, "Cross Source Validation")
        cross_rows = build_cross_source_rows(
            sales_rows,
            acct_rows,
            cross_source_threshold,
            cross_source_rule_name
        )
        inserted = insert_quality_log_rows(wh_conn, cross_rows)
        total_quality_rows += inserted
        print(f"   Logged {inserted} cross-source rows using rule '{cross_source_rule_name}'")

        print("6. Running Inventory Aging...")
        clear_metric_log(wh_conn, "Inventory Aging")
        aging_rows = build_inventory_aging_rows(
            sales_rows,
            inventory_aging_days,
            inventory_aging_rule_name
        )
        inserted = insert_quality_log_rows(wh_conn, aging_rows)
        total_quality_rows += inserted
        print(f"   Logged {inserted} inventory-aging rows using rule '{inventory_aging_rule_name}'")

        print("7. Running Forecast Reliability...")
        clear_metric_log(wh_conn, "Forecast Reliability")
        forecast_source_rows = try_extract_forecast_rows(wh_conn)
        if forecast_source_rows:
            forecast_rows = build_forecast_reliability_rows(
                forecast_source_rows,
                forecast_error_threshold,
                forecast_rule_name
            )
            inserted = insert_quality_log_rows(wh_conn, forecast_rows)
            total_quality_rows += inserted
            print(f"   Logged {inserted} forecast-reliability rows using rule '{forecast_rule_name}'")
        else:
            print("   Skipped: no usable forecast source table/columns found")

        print("8. Running Data Timeliness...")
        clear_metric_log(wh_conn, "Data Timeliness")
        timeliness_rows = build_data_timeliness_rows(
            sales_rows,
            acct_rows,
            data_timeliness_hours,
            timeliness_rule_name
        )
        inserted = insert_quality_log_rows(wh_conn, timeliness_rows)
        total_quality_rows += inserted
        print(f"   Logged {inserted} data-timeliness rows using rule '{timeliness_rule_name}'")

        print("9. Running Supplier Risk...")
        clear_metric_log(wh_conn, "Supplier Risk")
        supplier_source_rows = try_extract_supplier_rows(wh_conn)
        if supplier_source_rows:
            supplier_rows = build_supplier_risk_rows(
                supplier_source_rows,
                supplier_late_rate_threshold,
                supplier_variability_days,
                supplier_rule_name
            )
            inserted = insert_quality_log_rows(wh_conn, supplier_rows)
            total_quality_rows += inserted
            print(f"   Logged {inserted} supplier-risk rows using rule '{supplier_rule_name}'")
        else:
            print("   Skipped: no usable supplier delivery table/columns found")

        end_time = datetime.now()
        total_rows_processed = valid_sales_loaded + total_quality_rows

        insert_etl_log(
            wh_conn,
            job_name=job_name,
            start_time=start_time,
            end_time=end_time,
            status="SUCCESS",
            rows_processed=total_rows_processed,
            error_message=None
        )

        print("\nETL completed successfully.")
        print(f"Total valid_sales rows loaded: {valid_sales_loaded}")
        print(f"Total data_quality_log rows written: {total_quality_rows}")

    except Exception as e:
        end_time = datetime.now()
        print(f"\nETL failed: {e}")

        try:
            if wh_conn is None:
                wh_conn = get_wh_conn()
            else:
                wh_conn.rollback()

            insert_etl_log(
                wh_conn,
                job_name=job_name,
                start_time=start_time,
                end_time=end_time,
                status="FAILED",
                rows_processed=0,
                error_message=str(e)
            )
        except Exception as log_error:
            print(f"Could not write ETL log: {log_error}")

    finally:
        if wh_conn:
            wh_conn.close()


if __name__ == "__main__":
    run_etl()