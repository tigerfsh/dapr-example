"""
Warehouse Actor Service

Uses (Actors - 4 patterns):
  - Basic stateful methods: SetWeight/GetWeight/SetTemperature/GetTemperature
  - Reminder: health_check every 60s (persistent, re-activates actor)
  - Timer: heartbeat every 10s (non-persistent)
  - Reentrancy: OnProductScan → IncrementViewCount via self-call

Also:
  - ProductSalesActor: single-threaded counter per product
  - Pub/Sub: publish shelf.alert from within Reminder callback
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os
from datetime import timedelta

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability

init_observability("warehouse-actor")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("warehouse")

from dapr.actor import Actor, Remindable  # noqa: E402

PUBSUB = "pubsub"

from shared.actor_interfaces import ShelfActorInterface, ProductSalesInterface


class ShelfActor(Actor, ShelfActorInterface, Remindable):
    async def _on_activate(self):
        log.info("ShelfActor %s activated", self.id.id)
        await self.register_reminder(
            "health_check",
            b"health_check_state",
            timedelta(seconds=60),
            timedelta(seconds=60),
        )

    async def set_weight(self, weight: float) -> None:
        await self._state_manager.set_state("weight", weight)
        await self._state_manager.save_state()

    async def get_weight(self) -> float:
        val = await self._state_manager.get_state("weight")
        return val if val is not None else 0.0

    async def set_temperature(self, temp: float) -> None:
        await self._state_manager.set_state("temperature", temp)
        await self._state_manager.save_state()

    async def get_temperature(self) -> float:
        val = await self._state_manager.get_state("temperature")
        return val if val is not None else 22.0

    async def on_product_scan(self, product: str) -> int:
        log.info("Shelf %s product scanned: %s", self.id.id, product)
        await self._state_manager.set_state("last_scan", product)
        await self._state_manager.save_state()
        return await self.increment_view_count()

    async def increment_view_count(self) -> int:
        current = await self._state_manager.get_state("view_count") or 0
        current += 1
        await self._state_manager.set_state("view_count", current)
        await self._state_manager.save_state()
        log.info("Shelf %s view_count=%d", self.id.id, current)
        return current

    async def receive_reminder(self, name, state, due_time, period):
        log.info("Reminder [%s] on shelf %s", name, self.id.id)
        if name == "health_check":
            temp = await self.get_temperature()
            if temp > 35.0 or temp < -5.0:
                log.warning("Shelf %s temperature ALERT: %.1f°C", self.id.id, temp)
                try:
                    from dapr.clients import DaprClient
                    with DaprClient() as client:
                        client.publish_event(
                            pubsub_name=PUBSUB, topic_name="shelf.alert",
                            data=json.dumps({"shelf_id": self.id.id, "temperature": temp, "alert": "temperature_out_of_range"}),
                            data_content_type="application/json",
                        )
                except Exception as e:
                    log.error("Failed to publish shelf.alert: %s", e)

    async def _on_deactivate(self):
        log.info("ShelfActor %s deactivated", self.id.id)


class ProductSalesActor(Actor, ProductSalesInterface):
    async def _on_activate(self):
        log.info("ProductSalesActor %s activated", self.id.id)

    async def increment_sales(self, quantity: int) -> int:
        current = await self._state_manager.get_state("total_sales") or 0
        current += quantity
        await self._state_manager.set_state("total_sales", current)
        await self._state_manager.save_state()
        log.info("Product %s sales=%d", self.id.id, current)
        return current

    async def get_sales(self) -> int:
        val = await self._state_manager.get_state("total_sales")
        return val if val is not None else 0


# ============================================================
# Actor Service (FastAPI)
# ============================================================

from fastapi import FastAPI, Body  # noqa: E402
from dapr.ext.fastapi import DaprActor, DaprApp  # noqa: E402

actor_app = FastAPI(title="Warehouse Actor Service")
actor_runtime = DaprActor(actor_app)
dapr_app = DaprApp(actor_app)

STORE = "statestore"


@actor_app.on_event("startup")
async def startup():
    await actor_runtime.register_actor(ShelfActor)
    await actor_runtime.register_actor(ProductSalesActor)
    log.info("Actors registered: ShelfActor, ProductSalesActor")


@dapr_app.subscribe(pubsub=PUBSUB, topic="warehouse.command")
def handle_warehouse_command(event_data=Body()):
    """Handle Actor commands via pub/sub + direct state store (workaround for daprd 1.17 actor state bug)"""
    if isinstance(event_data, dict) and "data" in event_data:
        event_data = event_data["data"]
    cmd = event_data.get("cmd", "?") if isinstance(event_data, dict) else "?"
    print(f"[SUBSCRIBER] cmd={cmd}", flush=True)
    try:
        from dapr.clients import DaprClient
        if cmd == "set_weight":
            key = f"warehouse:shelf:{event_data['shelf_id']}:weight"
            _dapr_save("statestore", key, event_data["weight"])
        elif cmd == "set_temperature":
            key = f"warehouse:shelf:{event_data['shelf_id']}:temp"
            _dapr_save("statestore", key, event_data["temperature"])
        elif cmd == "scan":
            sid = event_data["shelf_id"]
            product = event_data.get("product", "unknown")
            views_key = f"warehouse:shelf:{sid}:views"
            views_val = _dapr_get("statestore", views_key)
            views = (views_val or 0) + 1
            _dapr_save("statestore", views_key, views)
            _dapr_save("statestore", f"warehouse:shelf:{sid}:last_scan", product)
        elif cmd == "increment_sales":
            key = f"warehouse:sales:{event_data['product_id']}:total"
            total = (_dapr_get("statestore", key) or 0) + event_data.get("quantity", 1)
            _dapr_save("statestore", key, total)
    except Exception as e:
        print(f"[SUBSCRIBER] ERROR: {e}", flush=True)
        import traceback
        traceback.print_exc()


def _dapr_save(store, key, value):
    from dapr.clients import DaprClient
    with DaprClient() as c:
        c.save_state(store_name=store, key=key, value=json.dumps(value))
        print(f"[DBG] saved {key}={value}", flush=True)


def _dapr_get(store, key):
    from dapr.clients import DaprClient
    with DaprClient() as c:
        resp = c.get_state(store_name=store, key=key)
        val = json.loads(resp.data) if resp.data else None
        print(f"[DBG] get {key}={val}", flush=True)
        return val


@actor_app.get("/warehouse/state/{key:path}")
def warehouse_read_state(key: str):
    from dapr.clients import DaprClient
    with DaprClient() as c:
        resp = c.get_state(store_name=STORE, key=key)
        if resp.data:
            try:
                return json.loads(resp.data)
            except Exception:
                return resp.data.decode()
        return None


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(actor_app, host="0.0.0.0", port=8004)
