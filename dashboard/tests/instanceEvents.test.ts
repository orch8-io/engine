import assert from "node:assert/strict";
import { test } from "node:test";
import { decodeEventPage, expiredCursor, pageSize } from "../src/lib/instanceEvents.ts";

const event = (sequence: number) => ({
  instance_id: "run", sequence, operation_id: "op", schema_version: 1,
  created_at: "2026-12-12T00:00:00Z", kind: "state_changed", payload: { to: "paused" },
});

test("lookahead leaves the extra event for the next exclusive cursor", () => {
  const rows = Array.from({ length: pageSize + 1 }, (_, i) => event(i + 11));
  const first = decodeEventPage(rows, "run", 10);
  assert.deepEqual(first.events, rows.slice(0, pageSize));
  assert.equal(first.next, 10 + pageSize);
  assert.equal(decodeEventPage(first.events, "run", 10).next, null);
  assert.deepEqual(decodeEventPage([], "run", 10), { events: [], next: null });
});

test("refuses invalid rows, foreign runs and ambiguous sequence positions", () => {
  for (const rows of [{}, [{}], [event(3)], [event(5), event(4)], [event(4), event(4)],
    [event(2 ** 53)], [{ ...event(4), instance_id: "other" }]]) {
    assert.throws(() => decodeEventPage(rows, "run", 3), /Invalid event/);
  }
});

test("only a forward, safe cursor from the expiry response can resume history", () => {
  const body = (resume_after: unknown) => JSON.stringify({ error: {
    code: "event_cursor_expired", details: { resume_after },
  } });
  assert.equal(expiredCursor(body(12), 3), 12);
  for (const text of ["invalid", "null", body(3), body(-1), body("4"), body(2 ** 53),
    body(12).replace("event_cursor_expired", "other")]) {
    assert.equal(expiredCursor(text, 3), null);
  }
});
