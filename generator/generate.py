
import argparse
import os
import random
import time

import psycopg


DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "operational"),
    "user": os.getenv("DB_USER", "app"),
    "password": os.getenv("DB_PASSWORD", "app_password"),
}

OWNERS = [
    "Иванов",
    "Петров",
    "Сидоров",
    "Смирнов",
    "Козлов",
    "Новиков",
    "Морозов",
]

STATUSES = [
    "ACTIVE",
    "BLOCKED",
    "CLOSED",
]


INITIAL_ACCOUNTS = [
    (101, "Иванов", "ACTIVE"),
    (102, "Петров", "ACTIVE"),
    (103, "Сидоров", "BLOCKED"),
    (104, "Смирнов", "ACTIVE"),
    (105, "Козлов", "CLOSED"),
]


def connect():
    return psycopg.connect(**DB_CONFIG)


def initialize():
    """Create source table and populate initial records."""

    with connect() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                CREATE TABLE IF NOT EXISTS accounts (
                    account_id BIGINT PRIMARY KEY,
                    owner VARCHAR(255) NOT NULL,
                    status VARCHAR(50) NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
            """)

            # Preserve full previous row in PostgreSQL WAL.
            cur.execute("""
                ALTER TABLE accounts REPLICA IDENTITY FULL;
            """)

            cur.executemany("""
                INSERT INTO accounts (
                    account_id,
                    owner,
                    status
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (account_id) DO NOTHING;
            """, INITIAL_ACCOUNTS)

        conn.commit()

    print("[INIT] Database initialized.")
    print(f"[INIT] {len(INITIAL_ACCOUNTS)} accounts prepared.")


def generate_event(conn):
    """Generate one random account update."""

    with conn.cursor() as cur:

        # Select a random account.
        cur.execute("""
            SELECT account_id, owner, status
            FROM accounts
            ORDER BY random()
            LIMIT 1;
        """)

        account_id, old_owner, old_status = cur.fetchone()

        # Ensure at least one business attribute changes.
        new_owner = random.choice([
            owner for owner in OWNERS
            if owner != old_owner
        ])

        new_status = random.choice(STATUSES)

        cur.execute("""
            UPDATE accounts
            SET
                owner = %s,
                status = %s,
                updated_at = clock_timestamp()
            WHERE account_id = %s
            RETURNING updated_at;
        """, (new_owner, new_status, account_id))

        updated_at = cur.fetchone()[0]

    conn.commit()

    print(
        f"[CDC SOURCE] account={account_id} | "
        f"{old_owner} -> {new_owner} | "
        f"{old_status} -> {new_status} | "
        f"time={updated_at}",
        flush=True
    )


def stream(interval: float):
    """Continuously generate changes."""

    print(f"[STREAM] Starting generator. Interval: {interval}s")

    with connect() as conn:

        while True:
            try:
                generate_event(conn)
                time.sleep(interval)

            except KeyboardInterrupt:
                print("[STREAM] Stopping generator.")
                break

            except Exception as exc:
                conn.rollback()
                print(f"[ERROR] {exc}", flush=True)
                time.sleep(interval)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--init-only",
        action="store_true",
        help="Create table and insert initial records"
    )

    parser.add_argument(
        "--stream",
        action="store_true",
        help="Start continuous change generation"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("GENERATOR_INTERVAL", "5")),
        help="Interval between updates in seconds"
    )

    args = parser.parse_args()

    if args.init_only:
        initialize()

    elif args.stream:
        stream(args.interval)

    else:
        parser.print_help()


if __name__ == "__main__":
    main()
