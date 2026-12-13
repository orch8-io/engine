export const pageSize = 25;

interface InstanceEvent {
  instance_id: string;
  sequence: number;
  operation_id: string;
  schema_version: number;
  created_at: string;
  kind: string;
  payload: unknown;
}

export interface EventPage {
  events: InstanceEvent[];
  next: number | null;
}

export function decodeEventPage(raw: unknown, id: string, after: number): EventPage {
  if (!Array.isArray(raw) || raw.length > pageSize + 1) throw new Error("Invalid event page.");
  let previous = after;
  for (const row of raw) {
    if (row?.instance_id !== id || !Number.isSafeInteger(row.sequence) || row.sequence <= previous
      || typeof row.kind !== "string" || typeof row.operation_id !== "string"
      || !Number.isSafeInteger(row.schema_version) || typeof row.created_at !== "string"
      || !Number.isFinite(Date.parse(row.created_at)) || !("payload" in row)) {
      throw new Error("Invalid event in execution history.");
    }
    previous = row.sequence;
  }
  const events: InstanceEvent[] = raw.slice(0, pageSize);
  // The lookahead row belongs to the next page. Only advance past displayed rows.
  return { events, next: raw.length > pageSize ? events[pageSize - 1].sequence : null };
}

export function expiredCursor(body: string, after: number): number | null {
  try {
    const error = JSON.parse(body)?.error;
    const cursor = error?.details?.resume_after;
    if (error?.code === "event_cursor_expired" && Number.isSafeInteger(cursor) && cursor > after) {
      return cursor;
    }
  } catch {
    // Preserve the original HTTP error if the response isn't an expiry envelope.
  }
  return null;
}
