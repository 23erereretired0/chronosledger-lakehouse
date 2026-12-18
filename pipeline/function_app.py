"""Azure Function entry points (Python v2 programming model). All logic lives in steps.py.

on_bronze_event: one Service Bus message = one Event Grid BlobCreated event for bronze/.
  Raising makes Service Bus redeliver the message; after max_delivery_count (3) it moves to the
  queue's dead-letter queue automatically, and the pipeline keeps processing other messages.
weekly_maintenance: vacuums old Delta files every Sunday 03:00 UTC.
"""
import logging
import os

import azure.functions as func

import steps

app = func.FunctionApp()
MAX_DELIVERY = int(os.environ.get("SB_MAX_DELIVERY", "3"))
logging.getLogger("chronos").setLevel(logging.INFO)
logging.getLogger("azure").setLevel(logging.WARNING)  # keep SDK HTTP logs out of App Insights


@app.function_name("on_bronze_event")
@app.service_bus_queue_trigger(arg_name="msg", queue_name="bronze-events", connection="ServiceBusConnection")
def on_bronze_event(msg: func.ServiceBusMessage) -> None:
    body = msg.get_body().decode("utf-8", errors="replace")
    attempt = msg.delivery_count or 1
    source = f"message_{msg.message_id}"
    try:
        container, path = steps.parse_event(body)
        source = f"{container}/{path}"
        steps.handle_blob(container, path)
    except steps.FileRejected as exc:
        # Deterministic: retrying cannot fix it. Record the reason now; Service Bus dead-letters it.
        steps.record_rejection(source, str(exc), message_id=msg.message_id, delivery_count=attempt,
                               body_preview=body[:500])
        raise
    except Exception as exc:
        # Possibly transient (network, throttling): retry; record the reason on the last attempt only.
        steps.log_event("message_failed", source=source, delivery_count=attempt, error=str(exc)[:500])
        if attempt >= MAX_DELIVERY:
            steps.record_rejection(source, f"FAILED_AFTER_{attempt}_ATTEMPTS: {exc}",
                                   message_id=msg.message_id, body_preview=body[:500])
        raise


@app.function_name("weekly_maintenance")
@app.timer_trigger(arg_name="timer", schedule="0 0 3 * * 0", run_on_startup=False)
def weekly_maintenance(timer: func.TimerRequest) -> None:
    steps.vacuum_all()
