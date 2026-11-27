"""Seed manual test dataset (APP.M_CUSTOMERS, APP.T_ORDERS) into Oracle DB."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
import sys

import oracledb


def main() -> int:
    user = os.environ.get("ORACLE_USER")
    password = os.environ.get("ORACLE_PASSWORD")
    dsn = os.environ.get("ORACLE_DSN")

    if not user or not password or not dsn:
        print(
            "Error: ORACLE_USER, ORACLE_PASSWORD, and ORACLE_DSN must be set "
            "(e.g. `source credentials.env`).",
            file=sys.stderr,
        )
        return 1

    print(f"Connecting to {dsn} as {user}...")
    with oracledb.connect(user=user, password=password, dsn=dsn) as conn:
        with conn.cursor() as cur:
            _ensure_app_user(cur)
            _recreate_tables(cur)
            _seed_customers(cur, count=100)
            _seed_orders(cur, days=5, per_day=100, null_count=10)
        conn.commit()

    print("Manual test dataset seeded successfully.")
    return 0


def _ensure_app_user(cur: oracledb.Cursor) -> None:
    cur.execute("SELECT COUNT(*) FROM dba_users WHERE username = 'APP'")
    row = cur.fetchone()
    if row is not None and row[0] == 0:
        cur.execute('CREATE USER APP IDENTIFIED BY "AppManual1!"')
        cur.execute("GRANT CREATE SESSION, CREATE TABLE TO APP")
        cur.execute("ALTER USER APP QUOTA UNLIMITED ON USERS")
        print("Created user APP.")
    else:
        print("User APP already exists.")


def _recreate_tables(cur: oracledb.Cursor) -> None:
    for table in ("T_ORDERS", "M_CUSTOMERS"):
        cur.execute(
            "SELECT COUNT(*) FROM all_tables WHERE owner = 'APP' AND table_name = :tbl",
            tbl=table,
        )
        row = cur.fetchone()
        if row is not None and row[0] > 0:
            cur.execute(f"DROP TABLE APP.{table} PURGE")

    cur.execute(
        """
        CREATE TABLE APP.M_CUSTOMERS (
            CUSTOMER_ID NUMBER(10) PRIMARY KEY,
            CUSTOMER_CODE VARCHAR2(20) NOT NULL,
            CUSTOMER_NAME NVARCHAR2(100) NOT NULL,
            EMAIL VARCHAR2(120),
            IS_ACTIVE NUMBER(1) DEFAULT 1 NOT NULL,
            CREDIT_LIMIT NUMBER(12, 2),
            CREATED_AT TIMESTAMP(6) NOT NULL,
            UPDATED_DATE DATE
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE APP.T_ORDERS (
            ORDER_ID NUMBER(12) PRIMARY KEY,
            CUSTOMER_ID NUMBER(10) NOT NULL,
            ORDER_STATUS VARCHAR2(20) NOT NULL,
            TOTAL_AMOUNT NUMBER(12, 2) NOT NULL,
            CURRENCY CHAR(3) DEFAULT 'JPY' NOT NULL,
            NOTES VARCHAR2(200),
            CREATED_AT TIMESTAMP(6)
        )
        """
    )
    print("Recreated APP.M_CUSTOMERS and APP.T_ORDERS.")


def _seed_customers(cur: oracledb.Cursor, count: int) -> None:
    base_dt = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC).replace(tzinfo=None)
    rows = []
    for i in range(1, count + 1):
        rows.append(
            (
                i,
                f"CUST-{i:05d}",
                f"テスト顧客 {i}",
                f"customer{i}@example.com" if i % 10 != 0 else None,
                1 if i % 5 != 0 else 0,
                round(100000.0 + i * 1500.5, 2) if i % 7 != 0 else None,
                base_dt + timedelta(hours=i),
                (base_dt + timedelta(days=i % 30)).date() if i % 4 != 0 else None,
            )
        )

    cur.executemany(
        """
        INSERT INTO APP.M_CUSTOMERS (
            CUSTOMER_ID, CUSTOMER_CODE, CUSTOMER_NAME, EMAIL,
            IS_ACTIVE, CREDIT_LIMIT, CREATED_AT, UPDATED_DATE
        ) VALUES (:1, :2, :3, :4, :5, :6, :7, :8)
        """,
        rows,
    )
    print(f"Inserted {len(rows)} rows into APP.M_CUSTOMERS.")


def _seed_orders(
    cur: oracledb.Cursor, days: int, per_day: int, null_count: int
) -> None:
    base_dt = datetime(2026, 11, 20, 0, 0, 0)
    statuses = ("NEW", "PAID", "SHIPPED", "CANCELLED")
    rows = []
    order_id = 1

    for day in range(days):
        for idx in range(per_day):
            created_at = base_dt + timedelta(days=day, minutes=idx * 10)
            rows.append(
                (
                    order_id,
                    (order_id % 100) + 1,
                    statuses[order_id % len(statuses)],
                    round(500.0 + (order_id * 123.45) % 50000, 2),
                    "JPY" if order_id % 10 != 0 else "USD",
                    f"Order note #{order_id}" if order_id % 3 == 0 else None,
                    created_at,
                )
            )
            order_id += 1

    for _ in range(null_count):
        rows.append(
            (
                order_id,
                (order_id % 100) + 1,
                "PENDING",
                1000.00,
                "JPY",
                "Missing CREATED_AT for NULL chunk test",
                None,
            )
        )
        order_id += 1

    cur.executemany(
        """
        INSERT INTO APP.T_ORDERS (
            ORDER_ID, CUSTOMER_ID, ORDER_STATUS, TOTAL_AMOUNT,
            CURRENCY, NOTES, CREATED_AT
        ) VALUES (:1, :2, :3, :4, :5, :6, :7)
        """,
        rows,
    )
    print(f"Inserted {len(rows)} rows into APP.T_ORDERS (including {null_count} NULL CREATED_AT).")


if __name__ == "__main__":
    raise SystemExit(main())
