import { useEffect, useState } from "react";
import { ApiRequestError, getInstanceEvents } from "../api";
import { expiredCursor, type EventPage } from "../lib/instanceEvents";
import { Button } from "./ui/Button";
import { Empty, Table, TD, TH, THead, TR } from "./ui/Table";

type Result = { page: EventPage } | { error: string; resume: number | null };

export function InstanceEvents({ instanceId }: { instanceId: string }) {
  const [cursors, setCursors] = useState([0]);
  const [result, setResult] = useState<Result | null>(null);
  const after = cursors[cursors.length - 1];

  function load(history: number[]) {
    setResult(null);
    setCursors(history);
  }

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    getInstanceEvents(instanceId, after, signal).then(
      (page) => {
        if (!signal.aborted) setResult({ page });
      },
      (error) => {
        if (signal.aborted) return;
        const resume = error instanceof ApiRequestError && error.status === 410
          ? expiredCursor(error.body, after) : null;
        setResult({ error: error instanceof Error ? error.message : String(error), resume });
      },
    );
    return () => controller.abort();
  }, [instanceId, after, cursors]);

  const page = result && "page" in result ? result.page : null;
  const next = page?.next ?? null;
  const resume = result && "error" in result ? result.resume : null;
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-2">
        <p className="mr-auto text-[13px] text-muted">
          Committed events · {after ? `after #${after}` : "oldest first"}
        </p>
        <Button size="sm" disabled={!result} onClick={() => load([...cursors])}>Refresh events</Button>
        <Button size="sm" disabled={cursors.length === 1} onClick={() => load(cursors.slice(0, -1))}>
          Previous
        </Button>
        <Button size="sm" disabled={next === null} onClick={() => next !== null && load([...cursors, next])}>
          Next
        </Button>
      </div>
      {cursors[0] > 0 && <p className="text-muted">History through #{cursors[0]} has expired.</p>}
      {!result && <p role="status">Loading events…</p>}
      {result && "error" in result && (
        <div role="alert" className="space-y-2 text-[13px] break-words">
          {resume === null ? result.error : (
            <>
              <p>Event history through #{resume} has expired.</p>
              <Button size="sm" onClick={() => load([resume])}>Show retained events</Button>
            </>
          )}
        </div>
      )}
      {page && (
        <Table aria-label="Committed events">
          <THead><TH>Sequence</TH><TH>Event</TH><TH>Created</TH><TH>Details</TH></THead>
          <tbody>
            {!page.events.length && <Empty colSpan={4}>No committed events</Empty>}
            {page.events.map((event) => (
              <TR key={event.sequence}>
                <TD className="tabular">#{event.sequence}</TD>
                <TD>{event.kind.replaceAll("_", " ")}</TD>
                <TD><time dateTime={event.created_at}>{new Date(event.created_at).toLocaleString()}</time></TD>
                <TD>
                  <details>
                    <summary className="cursor-pointer text-signal">Inspect event #{event.sequence}</summary>
                    <p className="my-2 text-muted break-all">Operation {event.operation_id} · Schema v{event.schema_version}</p>
                    <pre className="max-h-64 max-w-md overflow-auto text-[12px]">{JSON.stringify(event.payload, null, 2)}</pre>
                  </details>
                </TD>
              </TR>
            ))}
          </tbody>
        </Table>
      )}
    </div>
  );
}
