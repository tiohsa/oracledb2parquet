"""Session fixtures managing a disposable Oracle Free Docker container for E2E tests."""

from __future__ import annotations

import asyncio
import os
import secrets
import shutil
import time
from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import oracledb
import pytest

from oracle2parquet.infrastructure.backoff import SleepBackoff
from tests.e2e.helpers import OracleE2EEnv

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DSN = "127.0.0.1:1521/FREEPDB1"


def _docker_executable() -> str:
    docker_bin = shutil.which("docker")
    if docker_bin is None:
        raise RuntimeError("docker executable not found in PATH")
    return docker_bin


async def _run_compose_async(
    docker_bin: str,
    cmd: list[str],
    env: dict[str, str],
) -> int:
    proc = await asyncio.create_subprocess_exec(docker_bin, *cmd, env=env)
    return await proc.wait()


def _run_compose(
    docker_bin: str,
    project_name: str,
    compose_args: list[str],
    env: dict[str, str],
) -> None:
    cmd = [
        "compose",
        "-p",
        project_name,
        "--project-directory",
        str(REPO_ROOT),
        "-f",
        str(REPO_ROOT / "compose.yml"),
        *compose_args,
    ]
    rc = asyncio.run(_run_compose_async(docker_bin, cmd, env))
    if rc != 0:
        raise RuntimeError(f"docker compose {' '.join(compose_args)} failed with exit code {rc}")


def _wait_for_oracle(dsn: str, password: str, timeout_s: float = 180.0) -> None:
    deadline = time.monotonic() + timeout_s
    backoff = SleepBackoff()
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with oracledb.connect(user="SYSTEM", password=password, dsn=dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 FROM DUAL")
                    cur.fetchone()
                return
        except Exception as exc:
            last_err = exc
            backoff.sleep(3.0)
    raise RuntimeError(f"Oracle Free did not become ready within {timeout_s}s: {last_err}")


def _ensure_users(conn: oracledb.Connection, reader_password: str) -> None:
    app_pwd = secrets.token_urlsafe(16)
    with conn.cursor() as cur:
        cur.execute(
            """
            DECLARE
                v_cnt NUMBER;
            BEGIN
                SELECT COUNT(*) INTO v_cnt FROM dba_users WHERE username = 'E2E_APP';
                IF v_cnt = 0 THEN
                    EXECUTE IMMEDIATE 'CREATE USER E2E_APP IDENTIFIED BY "' || :1 || '"';
                    EXECUTE IMMEDIATE 'GRANT CREATE SESSION, CREATE TABLE TO E2E_APP';
                    EXECUTE IMMEDIATE 'ALTER USER E2E_APP QUOTA UNLIMITED ON USERS';
                END IF;
                SELECT COUNT(*) INTO v_cnt FROM dba_users WHERE username = 'E2E_READER';
                IF v_cnt = 0 THEN
                    EXECUTE IMMEDIATE 'CREATE USER E2E_READER IDENTIFIED BY "' || :2 || '"';
                    EXECUTE IMMEDIATE 'GRANT CREATE SESSION TO E2E_READER';
                ELSE
                    EXECUTE IMMEDIATE 'ALTER USER E2E_READER IDENTIFIED BY "' || :2 || '"';
                END IF;
            END;
            """,
            [app_pwd, reader_password],
        )
    conn.commit()


def _recreate_table(conn: oracledb.Connection, table_name: str, ddl: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            DECLARE
                v_cnt NUMBER;
            BEGIN
                SELECT COUNT(*) INTO v_cnt
                FROM all_tables
                WHERE owner = 'E2E_APP' AND table_name = :1;
                IF v_cnt > 0 THEN
                    EXECUTE IMMEDIATE 'DROP TABLE E2E_APP.' || :1 || ' PURGE';
                END IF;
            END;
            """,
            [table_name],
        )
        cur.execute(ddl)
        cur.execute(f"GRANT SELECT ON E2E_APP.{table_name} TO E2E_READER")


_TABLE_DDLS: tuple[tuple[str, str], ...] = (
    (
        "ORDERS",
        """
        CREATE TABLE E2E_APP.ORDERS (
            ID NUMBER(18, 0),
            AMOUNT NUMBER(12, 2) NOT NULL,
            QTY INTEGER NOT NULL,
            CREATED_AT DATE NOT NULL,
            UPDATED_TS TIMESTAMP(6) NOT NULL,
            STATUS VARCHAR2(32) NOT NULL
        )
        """,
    ),
    (
        "ITEMS",
        """
        CREATE TABLE E2E_APP.ITEMS (
            ITEM_ID NUMBER(10, 0) NOT NULL,
            NAME NVARCHAR2(64) NOT NULL
        )
        """,
    ),
    (
        "EMPTY_TBL",
        "CREATE TABLE E2E_APP.EMPTY_TBL (ID NUMBER(10, 0) NOT NULL, NOTE VARCHAR2(20))",
    ),
    (
        "BAD_CLOB",
        "CREATE TABLE E2E_APP.BAD_CLOB (ID NUMBER(10, 0) NOT NULL, PAYLOAD CLOB)",
    ),
    (
        "TYPES_TBL",
        """
        CREATE TABLE E2E_APP.TYPES_TBL (
            ID NUMBER(10, 0) NOT NULL,
            BIG_NUM NUMBER(38, 0) NOT NULL,
            CODE CHAR(8) NOT NULL,
            NCODE NCHAR(8) NOT NULL,
            TS3 TIMESTAMP(3) NOT NULL,
            OPT_TXT VARCHAR2(16)
        )
        """,
    ),
    (
        "ALL_NULL_TBL",
        """
        CREATE TABLE E2E_APP.ALL_NULL_TBL (
            ID NUMBER(10, 0),
            VAL VARCHAR2(16) NOT NULL
        )
        """,
    ),
    (
        "BULK_TBL",
        """
        CREATE TABLE E2E_APP.BULK_TBL (
            ID NUMBER(10, 0) NOT NULL,
            PAYLOAD VARCHAR2(64) NOT NULL
        )
        """,
    ),
    (
        "BAD_UNBOUNDED_NUM",
        "CREATE TABLE E2E_APP.BAD_UNBOUNDED_NUM (ID NUMBER(10, 0) NOT NULL, VAL NUMBER)",
    ),
    (
        "BAD_TS9",
        "CREATE TABLE E2E_APP.BAD_TS9 (ID NUMBER(10, 0) NOT NULL, TS TIMESTAMP(9))",
    ),
    (
        "BAD_TS_TZ",
        """
        CREATE TABLE E2E_APP.BAD_TS_TZ (
            ID NUMBER(10, 0) NOT NULL,
            TS TIMESTAMP(6) WITH TIME ZONE
        )
        """,
    ),
    (
        "BOUNDARY_TBL",
        """
        CREATE TABLE E2E_APP.BOUNDARY_TBL (
            ID NUMBER(18, 0) NOT NULL,
            NUM19 NUMBER(19, 0) NOT NULL,
            FRAC38 NUMBER(38, 38) NOT NULL,
            TS0 TIMESTAMP(0) NOT NULL,
            BOUND_DT DATE NOT NULL
        )
        """,
    ),
    (
        "SPARSE_TBL",
        """
        CREATE TABLE E2E_APP.SPARSE_TBL (
            ID NUMBER(10, 0) NOT NULL,
            VAL VARCHAR2(16) NOT NULL
        )
        """,
    ),
    (
        "BAD_BC_DATE",
        "CREATE TABLE E2E_APP.BAD_BC_DATE (ID NUMBER(10, 0) NOT NULL, DT DATE NOT NULL)",
    ),
    (
        "BAD_BLOB",
        "CREATE TABLE E2E_APP.BAD_BLOB (ID NUMBER(10, 0) NOT NULL, PAYLOAD BLOB)",
    ),
    (
        "BAD_NCLOB",
        "CREATE TABLE E2E_APP.BAD_NCLOB (ID NUMBER(10, 0) NOT NULL, PAYLOAD NCLOB)",
    ),
    (
        "BAD_BIN_FLOAT",
        "CREATE TABLE E2E_APP.BAD_BIN_FLOAT (ID NUMBER(10, 0) NOT NULL, VAL BINARY_FLOAT)",
    ),
    (
        "BAD_BIN_DOUBLE",
        "CREATE TABLE E2E_APP.BAD_BIN_DOUBLE (ID NUMBER(10, 0) NOT NULL, VAL BINARY_DOUBLE)",
    ),
    (
        "BAD_RAW",
        "CREATE TABLE E2E_APP.BAD_RAW (ID NUMBER(10, 0) NOT NULL, VAL RAW(16))",
    ),
    (
        "BAD_INTERVAL",
        """
        CREATE TABLE E2E_APP.BAD_INTERVAL (
            ID NUMBER(10, 0) NOT NULL,
            VAL INTERVAL DAY TO SECOND
        )
        """,
    ),
    (
        "BAD_NEG_SCALE",
        "CREATE TABLE E2E_APP.BAD_NEG_SCALE (ID NUMBER(10, 0) NOT NULL, VAL NUMBER(10, -1))",
    ),
    (
        "BAD_SCALE_GT_PREC",
        "CREATE TABLE E2E_APP.BAD_SCALE_GT_PREC (ID NUMBER(10, 0) NOT NULL, VAL NUMBER(5, 6))",
    ),
    (
        "JOIN_CUSTOMERS",
        """
        CREATE TABLE E2E_APP.JOIN_CUSTOMERS (
            CUST_ID NUMBER(10, 0) NOT NULL,
            TENANT_ID NUMBER(10, 0) NOT NULL,
            NAME NVARCHAR2(64) NOT NULL,
            TIER_CODE VARCHAR2(16) NOT NULL
        )
        """,
    ),
    (
        "JOIN_TIERS",
        """
        CREATE TABLE E2E_APP.JOIN_TIERS (
            TIER_CODE VARCHAR2(16) NOT NULL,
            DISCOUNT_RATE NUMBER(5, 2) NOT NULL,
            NOTES CLOB
        )
        """,
    ),
    (
        "JOIN_ORDERS",
        """
        CREATE TABLE E2E_APP.JOIN_ORDERS (
            ORDER_ID NUMBER(18, 0),
            CUST_ID NUMBER(10, 0),
            TENANT_ID NUMBER(10, 0) NOT NULL,
            AMOUNT NUMBER(12, 2) NOT NULL,
            RAW_PAYLOAD CLOB
        )
        """,
    ),
    (
        "JOIN_ORDER_ITEMS",
        """
        CREATE TABLE E2E_APP.JOIN_ORDER_ITEMS (
            ITEM_SEQ NUMBER(10, 0) NOT NULL,
            ORDER_ID NUMBER(18, 0) NOT NULL,
            SKU VARCHAR2(32) NOT NULL
        )
        """,
    ),
)


def _seed_join_tables(cur: oracledb.Cursor) -> None:
    cur.executemany(
        "INSERT INTO E2E_APP.JOIN_CUSTOMERS VALUES (:1, :2, :3, :4)",
        [(10, 1, "Alice", "GOLD"), (20, 1, "Bob", "SILVER"), (10, 2, "Charlie", "GOLD")],
    )
    cur.executemany(
        "INSERT INTO E2E_APP.JOIN_TIERS VALUES (:1, :2, :3)",
        [("GOLD", Decimal("15.50"), "gold tier note"), ("SILVER", Decimal("5.00"), "silver note")],
    )
    cur.executemany(
        "INSERT INTO E2E_APP.JOIN_ORDERS VALUES (:1, :2, :3, :4, :5)",
        [
            (1, 10, 1, Decimal("100.00"), "clob-1"),
            (2, 20, 1, Decimal("200.50"), "clob-2"),
            (12, 99, 1, Decimal("50.00"), "clob-3"),
            (15, 10, 2, Decimal("300.00"), "clob-4"),
            (None, 10, 1, Decimal("0.00"), "clob-null"),
        ],
    )
    cur.executemany(
        "INSERT INTO E2E_APP.JOIN_ORDER_ITEMS VALUES (:1, :2, :3)",
        [(1, 1, "SKU-A"), (2, 1, "SKU-B"), (3, 2, "SKU-C")],
    )


def _seed_tables(dsn: str, system_password: str, reader_password: str) -> None:
    with oracledb.connect(user="SYSTEM", password=system_password, dsn=dsn) as conn:
        _ensure_users(conn, reader_password)
        for table_name, ddl in _TABLE_DDLS:
            _recreate_table(conn, table_name, ddl)
        with conn.cursor() as cur:
            cur.setinputsizes(
                None, None, None, oracledb.DB_TYPE_DATE, oracledb.DB_TYPE_TIMESTAMP, None
            )
            cur.executemany(
                "INSERT INTO E2E_APP.ORDERS VALUES (:1, :2, :3, :4, :5, :6)",
                [
                    (
                        1,
                        Decimal("10.50"),
                        2,
                        datetime(2026, 1, 1, 8, 30, 0),
                        datetime(2026, 1, 1, 8, 30, 0, 123456),
                        "NEW",
                    ),
                    (
                        5,
                        Decimal("25.00"),
                        1,
                        datetime(2026, 1, 2, 12, 0, 0),
                        datetime(2026, 1, 2, 12, 0, 0, 654321),
                        "PAID",
                    ),
                    (
                        15,
                        Decimal("99.95"),
                        4,
                        datetime(2026, 1, 3, 18, 45, 30),
                        datetime(2026, 1, 3, 18, 45, 30, 100000),
                        "SHIPPED",
                    ),
                    (
                        None,
                        Decimal("0.00"),
                        0,
                        datetime(2026, 1, 4, 0, 0, 0),
                        datetime(2026, 1, 4, 0, 0, 0, 0),
                        "ORPHAN",
                    ),
                ],
            )
            cur.executemany(
                "INSERT INTO E2E_APP.ITEMS VALUES (:1, :2)",
                [(101, "Alpha"), (102, "日本語アイテム")],
            )
            cur.setinputsizes(
                None, None, None, None, oracledb.DB_TYPE_TIMESTAMP, None
            )
            cur.executemany(
                "INSERT INTO E2E_APP.TYPES_TBL VALUES (:1, :2, :3, :4, :5, :6)",
                [
                    (
                        1,
                        Decimal("12345678901234567890123456789012345678"),
                        "AB",
                        "日本語",
                        datetime(2026, 2, 1, 10, 20, 30, 123000),
                        "",
                    ),
                    (
                        2,
                        Decimal("-98765432109876543210987654321098765432"),
                        "XYZ",
                        "TEST",
                        datetime(2026, 2, 2, 0, 0, 0, 0),
                        "present",
                    ),
                ],
            )
            cur.executemany(
                "INSERT INTO E2E_APP.ALL_NULL_TBL VALUES (:1, :2)",
                [(None, "n1"), (None, "n2")],
            )
            cur.execute(
                """
                INSERT /*+ APPEND */ INTO E2E_APP.BULK_TBL
                SELECT LEVEL, RPAD('row-' || TO_CHAR(LEVEL), 40, 'x')
                FROM DUAL
                CONNECT BY LEVEL <= 25000
                """
            )
            cur.setinputsizes(
                None, None, None, oracledb.DB_TYPE_TIMESTAMP, oracledb.DB_TYPE_DATE
            )
            cur.executemany(
                "INSERT INTO E2E_APP.BOUNDARY_TBL VALUES (:1, :2, :3, :4, :5)",
                [
                    (
                        -999_999_999_999_999_999,
                        -1_000_000_000_000_000_000,
                        Decimal("-0.12345678901234567890123456789012345678"),
                        datetime(1, 1, 1, 0, 0, 0),
                        datetime(1, 1, 1, 0, 0, 0),
                    ),
                    (
                        999_999_999_999_999_999,
                        1_000_000_000_000_000_000,
                        Decimal("0." + "1" * 38),
                        datetime(9999, 12, 31, 23, 59, 59),
                        datetime(9999, 12, 31, 23, 59, 59),
                    ),
                    (
                        0,
                        0,
                        Decimal("0"),
                        datetime(2026, 1, 1, 0, 0, 0),
                        datetime(2026, 1, 1, 0, 0, 0),
                    ),
                    (
                        1,
                        42,
                        Decimal("0.5"),
                        datetime(2026, 1, 1, 23, 59, 59),
                        datetime(2026, 1, 1, 23, 59, 59),
                    ),
                ],
            )
            cur.executemany(
                "INSERT INTO E2E_APP.SPARSE_TBL VALUES (:1, :2)",
                [(1, "first"), (2, "second"), (25, "last")],
            )
            cur.execute(
                "INSERT INTO E2E_APP.BAD_BC_DATE VALUES (1, TO_DATE('-0001-01-01', 'SYYYY-MM-DD'))"
            )
            _seed_join_tables(cur)
        conn.commit()


@pytest.fixture(scope="session")
def oracle_e2e_env() -> Iterator[OracleE2EEnv]:
    """Provide a live disposable Oracle Free database for E2E tests."""
    existing_dsn = os.environ.get("E2E_ORACLE_DSN")
    reader_password = f"E2eRead_{secrets.token_hex(8)}!"
    if existing_dsn:
        sys_pwd = os.environ["E2E_ORACLE_PASSWORD"]
        _wait_for_oracle(existing_dsn, sys_pwd)
        _seed_tables(existing_dsn, sys_pwd, reader_password)
        yield OracleE2EEnv(
            dsn=existing_dsn,
            reader_user="E2E_READER",
            reader_password=reader_password,
        )
        return

    docker_bin = _docker_executable()
    sys_pwd = os.environ.get("E2E_ORACLE_PASSWORD", f"E2eSys_{secrets.token_hex(8)}!")
    project_name = f"oracle2parquet-e2e-{os.getpid()}"
    compose_env = {**os.environ, "E2E_ORACLE_PASSWORD": sys_pwd}
    _run_compose(docker_bin, project_name, ["up", "-d", "--wait"], compose_env)
    try:
        _wait_for_oracle(DEFAULT_DSN, sys_pwd)
        _seed_tables(DEFAULT_DSN, sys_pwd, reader_password)
        yield OracleE2EEnv(
            dsn=DEFAULT_DSN,
            reader_user="E2E_READER",
            reader_password=reader_password,
        )
    finally:
        _run_compose(docker_bin, project_name, ["down", "-v"], compose_env)
