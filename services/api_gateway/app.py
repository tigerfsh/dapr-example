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

from fastapi import FastAPI, HTTPException, Query  # noqa: E402
from fastapi.responses import HTMLResponse  # noqa: E402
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


# ============================================================
# Test proxy routes for trace validation
# ============================================================

@app.post("/test/campaigns/create")
def test_create_campaign(body: dict):
    with tracer().start_as_current_span("test_create_campaign"):
        try:
            resp = requests.post(
                f"{DAPR_HTTP}/v1.0/invoke/flash-sale/method/campaigns/create",
                json=body, timeout=10,
            )
            return resp.json()
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/flash-sale/end/{campaign_id}")
def test_end_campaign(campaign_id: str):
    with tracer().start_as_current_span("test_end_campaign"):
        try:
            resp = requests.post(
                f"{DAPR_HTTP}/v1.0/invoke/flash-sale/method/flash-sale/end/{campaign_id}",
                timeout=10,
            )
            return resp.json()
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.get("/test/campaigns/active")
def test_active_campaigns():
    with tracer().start_as_current_span("test_active_campaigns"):
        try:
            resp = requests.get(
                f"{DAPR_HTTP}/v1.0/invoke/flash-sale/method/campaigns/active",
                timeout=5,
            )
            return resp.json()
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/inventory/check-stock")
def test_check_stock(body: dict):
    with tracer().start_as_current_span("test_check_stock"):
        try:
            resp = requests.post(
                f"{DAPR_HTTP}/v1.0/invoke/inventory-service/method/check_stock",
                json=body, timeout=10,
            )
            return {"status": resp.status_code, "body": resp.json()}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/inventory/reserve-stock")
def test_reserve_stock(body: dict):
    with tracer().start_as_current_span("test_reserve_stock"):
        try:
            resp = requests.post(
                f"{DAPR_HTTP}/v1.0/invoke/inventory-service/method/reserve_stock",
                json=body, timeout=10,
            )
            return {"status": resp.status_code, "body": resp.json()}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/payment/process")
def test_process_payment(body: dict):
    with tracer().start_as_current_span("test_process_payment"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="payment-service", method_name="process_payment",
                    data=json.dumps(body).encode(),
                    http_verb="POST", content_type="application/json",
                )
                return {"status": resp.status_code, "body": json.loads(resp.text())}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/payment/refund")
def test_refund(body: dict):
    with tracer().start_as_current_span("test_refund"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="payment-service", method_name="refund",
                    data=json.dumps(body).encode(),
                    http_verb="POST", content_type="application/json",
                )
                return {"status": resp.status_code, "body": json.loads(resp.text())}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.get("/test/report/trigger")
def test_report_trigger():
    with tracer().start_as_current_span("test_report_trigger"):
        try:
            resp = requests.post(
                f"{DAPR_HTTP}/v1.0/invoke/report-scheduler/method/cron-report",
                json={"trigger": "manual_test"}, timeout=10,
            )
            return {"status": resp.status_code, "body": resp.text}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/warehouse/shelf/set-weight")
async def test_shelf_set_weight(body: dict):
    with tracer().start_as_current_span("test_shelf_weight"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ShelfActor")
                actor_id = ActorId(body.get("shelf_id", "shelf-1"))
                proxy = ActorProxy(client, actor_type, actor_id)
                await proxy.SetWeight(body.get("weight", 10.0))
                return {"status": "ok", "weight": body.get("weight")}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.get("/test/warehouse/shelf/get-weight")
async def test_shelf_get_weight(shelf_id: str = Query("shelf-1")):
    with tracer().start_as_current_span("test_shelf_get"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ShelfActor")
                actor_id = ActorId(shelf_id)
                proxy = ActorProxy(client, actor_type, actor_id)
                w = await proxy.GetWeight()
                return {"shelf_id": shelf_id, "weight": w}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/warehouse/shelf/set-temp")
async def test_shelf_set_temp(body: dict):
    with tracer().start_as_current_span("test_shelf_temp"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ShelfActor")
                actor_id = ActorId(body.get("shelf_id", "shelf-1"))
                proxy = ActorProxy(client, actor_type, actor_id)
                await proxy.SetTemperature(body.get("temperature", 22.0))
                return {"status": "ok", "temperature": body.get("temperature")}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.get("/test/warehouse/shelf/get-temp")
async def test_shelf_get_temp(shelf_id: str = Query("shelf-1")):
    with tracer().start_as_current_span("test_shelf_get_temp"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ShelfActor")
                actor_id = ActorId(shelf_id)
                proxy = ActorProxy(client, actor_type, actor_id)
                t = await proxy.GetTemperature()
                return {"shelf_id": shelf_id, "temperature": t}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/warehouse/shelf/scan")
async def test_shelf_scan(body: dict):
    with tracer().start_as_current_span("test_shelf_scan"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ShelfActor")
                actor_id = ActorId(body.get("shelf_id", "shelf-1"))
                proxy = ActorProxy(client, actor_type, actor_id)
                vc = await proxy.OnProductScan(body.get("product", "book"))
                return {"shelf_id": body.get("shelf_id"), "view_count": vc}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/warehouse/sales/increment")
async def test_sales_increment(body: dict):
    with tracer().start_as_current_span("test_sales_inc"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ProductSalesActor")
                actor_id = ActorId(body.get("product_id", "book"))
                proxy = ActorProxy(client, actor_type, actor_id)
                s = await proxy.IncrementSales(body.get("quantity", 1))
                return {"product_id": body.get("product_id"), "total_sales": s}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.get("/test/warehouse/sales/get")
async def test_sales_get(product_id: str = Query("book")):
    with tracer().start_as_current_span("test_sales_get"):
        try:
            from dapr.clients import DaprClient
            from dapr.actor import ActorProxy, ActorId, ActorType
            with DaprClient() as client:
                actor_type = ActorType("ProductSalesActor")
                actor_id = ActorId(product_id)
                proxy = ActorProxy(client, actor_type, actor_id)
                s = await proxy.GetSales()
                return {"product_id": product_id, "total_sales": s}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test", response_class=HTMLResponse)
def test_page():
    html_path = os.path.join(os.path.dirname(__file__), "test_panel.html")
    with open(html_path, "r", encoding="utf-8") as f:
        return f.read()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
