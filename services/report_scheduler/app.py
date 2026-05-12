"""
Report Scheduler Service

Uses:
  - Input Binding: cron-report (Cron trigger every 120s)
  - Distributed Lock: try_lock/unlock to prevent duplicate execution
  - State Management: save/get report state
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability, tracer

init_observability("report-scheduler")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("report-scheduler")

from fastapi import FastAPI, Request  # noqa: E402

app = FastAPI(title="Report Scheduler")

STORE = "statestore"
LOCKSTORE = "lockstore"


@app.post("/cron-report")
async def cron_report_handler(request: Request):
    return await _generate_report()


async def _generate_report():
    with tracer().start_as_current_span("generate_report"):
        client_id = f"report-worker-{uuid.uuid4().hex[:4]}"

        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                lock_resp = client.try_lock(
                    store_name=LOCKSTORE, resource_id="daily-report-job",
                    lock_owner=client_id, expiry_in_seconds=60,
                )
                if not lock_resp.success:
                    log.info("Report generation skipped: lock held by another instance")
                    return

                try:
                    report_id = f"report_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
                    report_data = json.dumps({
                        "report_id": report_id,
                        "generated_at": datetime.now(timezone.utc).isoformat(),
                        "worker": client_id,
                        "metrics": {"total_orders": "simulated", "revenue": "simulated"},
                    })
                    client.save_state(store_name=STORE, key=report_id, value=report_data)
                    log.info("Report generated: %s", report_id)
                    return {"report_id": report_id, "status": "generated"}
                finally:
                    client.unlock(store_name=LOCKSTORE, resource_id="daily-report-job", lock_owner=client_id)
        except Exception as e:
            log.warning("Binding/Lock error: %s", e)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)
