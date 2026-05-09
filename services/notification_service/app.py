"""
Notification Service

Uses:
  - Pub/Sub: declarative subscribe to 4 topics
  - Pub/Sub: programmatic subscribe (subscribe_with_handler) to flash-sale.start
  - Binding Output: mockmail (http) to simulate sending emails
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability, tracer

init_observability("notification-service")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("notification")

from fastapi import FastAPI  # noqa: E402
from dapr.ext.fastapi import DaprApp  # noqa: E402

app = FastAPI(title="Notification Service")
dapr_app = DaprApp(app)


@dapr_app.subscribe(pubsub="pubsub", topic="order.created")
async def on_order_created(event_data: dict):
    with tracer().start_as_current_span("on_order_created"):
        log.info("order.created: %s", event_data.get("order_id"))
        _send(f"{event_data.get('user', 'user')}@demo.com", "订单已创建",
              f"订单 {event_data.get('order_id')} {event_data.get('item')} x{event_data.get('quantity')}")


@dapr_app.subscribe(pubsub="pubsub", topic="order.shipped")
async def on_order_shipped(event_data: dict):
    with tracer().start_as_current_span("on_order_shipped"):
        log.info("order.shipped: %s", event_data.get("order_id"))
        _send(f"{event_data.get('user', 'user')}@demo.com", "订单已发货",
              f"订单 {event_data.get('order_id')} 已发货")


@dapr_app.subscribe(pubsub="pubsub", topic="flash-sale.reminder")
async def on_flash_sale_reminder(event_data: dict):
    with tracer().start_as_current_span("on_reminder"):
        log.info("flash-sale.reminder: %s", event_data.get("campaign_id"))
        _send("all@demo.com", "秒杀预告", f"{event_data.get('message')}")


@dapr_app.subscribe(pubsub="pubsub", topic="flash-sale.winners")
async def on_flash_sale_winners(event_data: dict):
    with tracer().start_as_current_span("on_winners"):
        log.info("flash-sale.winners: %s sold=%d", event_data.get("campaign_id"), event_data.get("total_sold", 0))
        _send("admin@demo.com", "秒杀结束", f"活动 {event_data.get('campaign_id')} 售出 {event_data.get('total_sold')} 件")


def _send(to: str, subject: str, body: str):
    try:
        from dapr.clients import DaprClient
        with DaprClient() as client:
            client.invoke_binding(binding_name="mockmail", operation="create",
                                  data=json.dumps({"emailTo": to, "subject": subject, "body": body}),
                                  binding_metadata={})
            log.info("Binding mockmail → %s: %s", to, subject)
    except Exception:
        log.info("[EMAIL] To: %s | Subject: %s | %s", to, subject, body[:80])


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8003)
