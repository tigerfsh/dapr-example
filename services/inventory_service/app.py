"""
Inventory Service (gRPC)

Uses:
  - Service Invocation (gRPC): check_stock, reserve_stock
  - State Management: CRUD + transaction (execute_state_transaction)
  - Pub/Sub: declarative subscribe to order.created
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability, tracer

init_observability("inventory-service")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("inventory")

from dapr.ext.grpc import App, InvokeMethodRequest, InvokeMethodResponse  # noqa: E402

app = App()
STORE = "statestore"
PUBSUB = "pubsub"

_initial_inventory = {"book": 100, "phone": 50, "laptop": 30}


@app.method(name="check_stock")
def check_stock(request: InvokeMethodRequest) -> InvokeMethodResponse:
    data = json.loads(request.text())
    item, quantity = data["item"], int(data["quantity"])

    with tracer().start_as_current_span("check_stock"):
        from dapr.clients import DaprClient
        with DaprClient() as client:
            resp = client.get_state(store_name=STORE, key=f"inventory:{item}")
            stock = json.loads(resp.data)["count"] if resp.data else _initial_inventory.get(item, 0)
            log.info("check_stock: %s req=%d avail=%d", item, quantity, stock)
            if stock >= quantity:
                return InvokeMethodResponse(json.dumps({"available": True, "stock": stock}).encode(), "application/json")
            return InvokeMethodResponse(json.dumps({"available": False, "stock": stock}).encode(), "application/json", status_code=400)


@app.method(name="reserve_stock")
def reserve_stock(request: InvokeMethodRequest) -> InvokeMethodResponse:
    data = json.loads(request.text())
    item, quantity, order_id = data["item"], int(data["quantity"]), data.get("order_id", "unknown")

    with tracer().start_as_current_span("reserve_stock"):
        from dapr.clients import DaprClient
        from dapr.clients.grpc._request import TransactionalStateOperation, TransactionOperationType

        with DaprClient() as client:
            inv_key = f"inventory:{item}"
            resp = client.get_state(store_name=STORE, key=inv_key)
            stock = json.loads(resp.data)["count"] if resp.data else _initial_inventory.get(item, 0)

            if stock < quantity:
                return InvokeMethodResponse(
                    json.dumps({"reserved": False, "reason": "insufficient_stock"}).encode(),
                    "application/json", status_code=400,
                )

            client.execute_state_transaction(
                store_name=STORE,
                operations=[
                    TransactionalStateOperation(
                        operation_type=TransactionOperationType.upsert,
                        key=inv_key,
                        data=json.dumps({"item": item, "count": stock - quantity}),
                    ),
                    TransactionalStateOperation(
                        operation_type=TransactionOperationType.upsert,
                        key=f"order:{order_id}:reserve",
                        data=json.dumps({"item": item, "quantity": quantity, "reserved": True}),
                    ),
                ],
            )
            log.info("TX: reserved %d %s for %s, remaining=%d", quantity, item, order_id, stock - quantity)
            return InvokeMethodResponse(
                json.dumps({"reserved": True, "item": item, "quantity": quantity, "remaining": stock - quantity}).encode(),
                "application/json",
            )


@app.subscribe(pubsub_name=PUBSUB, topic="order.created")
def on_order_created(event_data):
    log.info("PubSub: order.created => %s", event_data.get("order_id", "?"))
    return None


@app.subscribe(pubsub_name=PUBSUB, topic="flash-sale.reminder")
def on_reminder(event_data):
    log.info("PubSub: flash-sale.reminder => %s", event_data.get("campaign_id", "?"))
    return None


if __name__ == "__main__":
    from dapr.clients import DaprClient
    with DaprClient() as client:
        for item, count in _initial_inventory.items():
            client.save_state(store_name=STORE, key=f"inventory:{item}",
                              value=json.dumps({"item": item, "count": count}))
    log.info("Inventory initialized: %s", _initial_inventory)
    app.run(50051)
