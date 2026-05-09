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

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability

init_observability("warehouse-actor")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("warehouse")

from dapr.actor import Actor, Remindable, actormethod, ActorInterface  # noqa: E402

PUBSUB = "pubsub"


class ShelfActorInterface(ActorInterface):
    @actormethod(name="SetWeight")
    async def set_weight(self, weight: float) -> None: ...

    @actormethod(name="GetWeight")
    async def get_weight(self) -> float: ...

    @actormethod(name="SetTemperature")
    async def set_temperature(self, temp: float) -> None: ...

    @actormethod(name="GetTemperature")
    async def get_temperature(self) -> float: ...

    @actormethod(name="OnProductScan")
    async def on_product_scan(self, product: str) -> int: ...

    @actormethod(name="IncrementViewCount")
    async def increment_view_count(self) -> int: ...


class ShelfActor(Actor, ShelfActorInterface, Remindable):
    async def _on_activate(self):
        log.info("ShelfActor %s activated", self.id.id)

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


class ProductSalesInterface(ActorInterface):
    @actormethod(name="IncrementSales")
    async def increment_sales(self, quantity: int) -> int: ...

    @actormethod(name="GetSales")
    async def get_sales(self) -> int: ...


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

from fastapi import FastAPI  # noqa: E402
from dapr.ext.fastapi import DaprActor  # noqa: E402

actor_app = FastAPI(title="Warehouse Actor Service")
actor_runtime = DaprActor(actor_app)


@actor_app.on_event("startup")
async def startup():
    await actor_runtime.register_actor(ShelfActor)
    await actor_runtime.register_actor(ProductSalesActor)
    log.info("Actors registered: ShelfActor, ProductSalesActor")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(actor_app, host="0.0.0.0", port=8004)
