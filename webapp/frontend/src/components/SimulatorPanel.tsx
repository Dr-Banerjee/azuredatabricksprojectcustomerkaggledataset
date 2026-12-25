import { getApiErrorMessage } from "../api/ordersApi";
import { useSimulateOrders } from "../hooks/useSimulateOrders";

export function SimulatorPanel() {
  const simulate = useSimulateOrders();

  return (
    <section className="panel">
      <h2>Streaming simulator</h2>
      <p className="lede">
        Sends the next 10 lines from `sample_events.jsonl`. Each line already
        follows the 5.2 Event-JSON schema.
      </p>
      <button
        type="button"
        onClick={() => simulate.mutate()}
        disabled={simulate.isPending}
      >
        {simulate.isPending
          ? "Sending…"
          : "Send 10 orders to Event Hubs"}
      </button>

      {simulate.isError ? (
        <p className="status error">{getApiErrorMessage(simulate.error)}</p>
      ) : null}

      {simulate.isSuccess ? (
        <div className="status success">
          <p>
            Sent {simulate.data.sent_count} events
            {simulate.data.wrapped ? " (sample file wrapped to the start)" : ""}.
          </p>
          <ul className="event-ids">
            {simulate.data.event_ids.map((eventId) => (
              <li key={eventId}>
                <code>{eventId}</code>
              </li>
            ))}
          </ul>
        </div>
      ) : null}
    </section>
  );
}
