"""
API Gateway Service

Uses:
  - Service Invocation (HTTP Proxy): forward /invoke/{app-id}/method/{method}
  - Configuration: get_configuration on startup
  - State Management: save user cart with TTL auto-expiry
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os
import uuid

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability, tracer

init_observability("api-gateway")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("gateway")

from fastapi import FastAPI, HTTPException  # noqa: E402
from dapr.ext.fastapi import DaprApp  # noqa: E402
from pydantic import BaseModel  # noqa: E402
import requests  # noqa: E402

app = FastAPI(title="API Gateway")
dapr_app = DaprApp(app)

STORE = "statestore"

DAPR_HTTP = "http://localhost:3500"


class CartItem(BaseModel):
    item: str
    quantity: int


@app.on_event("startup")
async def startup():
    with tracer().start_as_current_span("gateway_startup"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.get_configuration(
                    store_name="configstore",
                    keys=["feature_flash_sale", "gateway_timeout"],
                )
                flash_sale = resp.items.get("feature_flash_sale", {}).get("value", "false")
                log.info("Config loaded: feature_flash_sale=%s", flash_sale)
        except Exception as e:
            log.warning("Config load failed: %s", e)


@app.get("/products")  # HTTP Proxy → inventory-service
def list_products():
    with tracer().start_as_current_span("list_products"):
        try:
            resp = requests.get(
                f"{DAPR_HTTP}/v1.0/invoke/inventory-service/method/products",
                timeout=5,
            )
            return resp.json() if resp.ok else {"products": ["book", "phone", "laptop"]}
        except Exception:
            return {"products": ["book", "phone", "laptop"]}


@app.post("/cart/add")
def add_to_cart(user_id: str, item: CartItem):
    with tracer().start_as_current_span("add_to_cart"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                cart_key = f"cart:{user_id}"
                resp = client.get_state(store_name=STORE, key=cart_key)
                cart = json.loads(resp.data) if resp.data else {"user_id": user_id, "items": []}
                cart["items"].append({"item": item.item, "quantity": item.quantity})
                client.save_state(
                    store_name=STORE, key=cart_key,
                    value=json.dumps(cart),
                    state_metadata={"ttlInSeconds": "1800"},
                )
                log.info("Cart updated: user=%s items=%d", user_id, len(cart["items"]))
                return {"cart": cart}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/cart/{user_id}")
def get_cart(user_id: str):
    with tracer().start_as_current_span("get_cart"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.get_state(store_name=STORE, key=f"cart:{user_id}")
                cart = json.loads(resp.data) if resp.data else {"user_id": user_id, "items": []}
                return {"cart": cart}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/campaigns")
def proxy_campaigns():
    """HTTP Proxy to flash-sale"""
    with tracer().start_as_current_span("proxy_campaigns"):
        try:
            resp = requests.get(f"{DAPR_HTTP}/v1.0/invoke/flash-sale/method/campaigns/active", timeout=5)
            return resp.json()
        except Exception:
            return {"campaigns": []}


@app.post("/flash-sale/join")
def proxy_join_flash_sale(item: dict):
    """HTTP Proxy to flash-sale join"""
    with tracer().start_as_current_span("proxy_join"):
        try:
            resp = requests.post(
                f"{DAPR_HTTP}/v1.0/invoke/flash-sale/method/flash-sale/join",
                json=item, timeout=10,
            )
            return resp.json()
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
