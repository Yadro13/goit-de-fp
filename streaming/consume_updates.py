import argparse
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from time import monotonic
from uuid import uuid4

from kafka import KafkaConsumer

from stream_contract import OUTPUT_TOPIC


def initialize_store(store):
    with store:
        store.execute("""
            CREATE TABLE IF NOT EXISTS applied_updates (
                update_id TEXT NOT NULL PRIMARY KEY,
                payload TEXT NOT NULL
            )
        """)
        store.execute("""
            CREATE TABLE IF NOT EXISTS consumer_identity (
                slot INTEGER PRIMARY KEY CHECK (slot = 1),
                group_id TEXT NOT NULL
            )
        """)
        store.execute(
            "INSERT INTO consumer_identity VALUES (1, ?) ON CONFLICT(slot) DO NOTHING",
            (f"athlete-stats-{uuid4()}",),
        )
    return store.execute("SELECT group_id FROM consumer_identity WHERE slot = 1").fetchone()[0]


def apply_messages(store, messages):
    before = store.total_changes
    rows = [(json.loads(payload)["update_id"], payload.decode("utf-8")) for payload in messages]
    with store:
        store.executemany("""
            INSERT INTO applied_updates (update_id, payload) VALUES (?, ?)
            ON CONFLICT(update_id) DO NOTHING
        """, rows)
    return store.total_changes - before


def consume(store, idle_timeout):
    consumer = KafkaConsumer(
        OUTPUT_TOPIC,
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        group_id=initialize_store(store),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    last_message = monotonic()
    received = applied = 0
    try:
        while idle_timeout is None or monotonic() - last_message < idle_timeout:
            polled = consumer.poll(timeout_ms=1_000, max_records=500)
            messages = [record.value for partition in polled.values() for record in partition]
            if not messages:
                continue
            # Підтверджую офсети після транзакції, яка зберегла результат у SQLite.
            applied += apply_messages(store, messages)
            consumer.commit()
            received += len(messages)
            last_message = monotonic()
    finally:
        consumer.close(autocommit=False)
    stored = store.execute("SELECT COUNT(*) FROM applied_updates").fetchone()[0]
    print(f"Consumer received={received} applied={applied} duplicates={received - applied} stored={stored}")


def main():
    parser = argparse.ArgumentParser(description="Apply each Kafka update once in a durable local SQLite store")
    parser.add_argument("--idle-timeout", type=float, help="Stop after this many seconds without records")
    args = parser.parse_args()
    if args.idle_timeout is not None and args.idle_timeout <= 0:
        parser.error("--idle-timeout must be positive")
    path = Path(os.environ["KAFKA_CONSUMER_DB"])
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30)) as store:
        consume(store, args.idle_timeout)


if __name__ == "__main__":
    main()
