"""Inject damaged output with a current-writer connection in a test database."""
from contextlib import closing
import sqlite3
import sys

with closing(sqlite3.connect(sys.argv[1])) as database, database:
    database.create_collation("__orch8_writer_protocol_v1", lambda a, b: (a > b) - (a < b))
    cursor = database.execute(
        "UPDATE block_outputs SET output = ? WHERE instance_id = ? AND block_id = 'unrelated'",
        ("{damaged JSON", sys.argv[2]),
    )
    print(cursor.rowcount)
