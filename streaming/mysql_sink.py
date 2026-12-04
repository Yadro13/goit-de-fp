import os
from contextlib import closing
from itertools import islice

import mysql.connector

from stream_contract import GROUP_FIELDS


OUTPUT_TABLE = "streaming_avg_stats"
FIELDS = (
    "update_id", "checkpoint_id", *GROUP_FIELDS,
    "avg_height", "avg_weight", "event_count", "timestamp", "batch_id",
)
UPSERT = f"""
INSERT INTO {OUTPUT_TABLE} ({", ".join(FIELDS)})
VALUES ({", ".join(["%s"] * len(FIELDS))})
ON DUPLICATE KEY UPDATE update_id = {OUTPUT_TABLE}.update_id
"""


def write_partition(rows):
    values = (tuple(row[field] for field in FIELDS) for row in rows)
    chunk = list(islice(values, 500))
    if not chunk:
        return

    with closing(mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        database=os.environ["MYSQL_DATABASE"],
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        autocommit=False,
    )) as connection:
        with closing(connection.cursor()) as cursor:
            while chunk:
                cursor.executemany(UPSERT, chunk)
                chunk = list(islice(values, 500))
        connection.commit()
