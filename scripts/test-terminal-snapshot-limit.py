#!/usr/bin/env python3
"""Exercise the real SQLite capture trigger under a small single-value limit."""
import json
from pathlib import Path
import sqlite3
import uuid

root = Path(__file__).resolve().parents[1]
schema = (root / "orch8-storage/src/sqlite/schema.rs").read_text().split('r#"', 1)[1].split('"#;', 1)[0]
connection = sqlite3.connect(":memory:")
connection.executescript(schema)
for file in ["terminal_externalized.sql", "terminal_capture.sql"]:
    connection.executescript((root / "orch8-storage/src/sqlite" / file).read_text())
sequence, instance = str(uuid.uuid4()), str(uuid.uuid4())
at = "2026-12-05T00:00:00Z"
connection.execute("INSERT INTO sequences(id,tenant_id,namespace,name,version,blocks,created_at) VALUES(?,?,?,?,?,?,?)", (sequence, "limit", "default", "limit", 1, "[]", at))
connection.execute("INSERT INTO task_instances(id,sequence_id,tenant_id,namespace,state,created_at,updated_at) VALUES(?,?,?,?,?,?,?)", (instance, sequence, "limit", "default", "waiting", at, at))
for index in range(16):
    connection.execute("INSERT INTO block_outputs(id,instance_id,block_id,output,output_size,attempt,created_at) VALUES(?,?,?,?,?,?,?)", (str(uuid.uuid4()), instance, str(index), json.dumps("o" * 32768), 32768, 0, at))
    connection.execute("INSERT INTO externalized_state(ref_key,instance_id,payload_bytes,compression,size_bytes) VALUES(?,?,?,?,?)", (f"{instance}:{index}", instance, bytes(range(256)) * 256, "zstd", 65536))
connection.commit()
# Every source value fits; their aggregate and even one hex-expanded payload do
# not. Cancellation must still capture all evidence and all four policy intents.
connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 128 * 1024)
connection.execute("UPDATE task_instances SET state='cancelled' WHERE id=?", (instance,))
connection.commit()
assert connection.execute("SELECT length(record) FROM terminal_snapshots").fetchone()[0] < 16384
assert connection.execute("SELECT count(*) FROM terminal_snapshot_outputs").fetchone()[0] == 16
assert connection.execute("SELECT count(*),sum(length(payload_bytes)) FROM terminal_snapshot_payloads").fetchone() == (16, 16 * 65536)
assert connection.execute("SELECT count(*) FROM terminal_intents").fetchone()[0] == 4
print("OK: cancellation froze 1 MiB of payload bytes and 512 KiB of outputs under a 128 KiB SQLite value limit")
