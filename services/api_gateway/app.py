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

app = FastAPI(title="API Gateway")
dapr_app = DaprApp(app)

STORE = "statestore"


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


@app.get("/products")  # Service Invocation → inventory-service
def list_products():
    with tracer().start_as_current_span("list_products"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="inventory-service", method_name="products",
                    data=b"{}", http_verb="GET", content_type="application/json",
                )
                return json.loads(resp.text()) if resp.status_code == 200 else {"products": ["book", "phone", "laptop"]}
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
    """Service Invocation to flash-sale"""
    with tracer().start_as_current_span("proxy_campaigns"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="flash-sale", method_name="campaigns/active",
                    data=b"{}", http_verb="GET", content_type="application/json",
                )
                return json.loads(resp.text()) if resp.status_code == 200 else {"campaigns": []}
        except Exception:
            return {"campaigns": []}


@app.post("/flash-sale/join")
def proxy_join_flash_sale(item: dict):
    """Service Invocation to flash-sale join"""
    with tracer().start_as_current_span("proxy_join"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="flash-sale", method_name="flash-sale/join",
                    data=json.dumps(item).encode(), http_verb="POST", content_type="application/json",
                )
                return json.loads(resp.text())
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


# ============================================================
# Test proxy routes for trace validation
# ============================================================

@app.post("/test/campaigns/create")
def test_create_campaign(body: dict):
    with tracer().start_as_current_span("test_create_campaign"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="flash-sale", method_name="campaigns/create",
                    data=json.dumps(body).encode(), http_verb="POST", content_type="application/json",
                )
                return json.loads(resp.text())
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/flash-sale/end/{campaign_id}")
def test_end_campaign(campaign_id: str):
    with tracer().start_as_current_span("test_end_campaign"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="flash-sale", method_name=f"flash-sale/end/{campaign_id}",
                    data=b"{}", http_verb="POST", content_type="application/json",
                )
                return json.loads(resp.text())
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.get("/test/campaigns/active")
def test_active_campaigns():
    with tracer().start_as_current_span("test_active_campaigns"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="flash-sale", method_name="campaigns/active",
                    data=b"{}", http_verb="GET", content_type="application/json",
                )
                return json.loads(resp.text())
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/inventory/check-stock")
def test_check_stock(body: dict):
    with tracer().start_as_current_span("test_check_stock"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="inventory-service", method_name="check_stock",
                    data=json.dumps(body).encode(), http_verb="POST", content_type="application/json",
                )
                return {"status": resp.status_code, "body": json.loads(resp.text())}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/test/inventory/reserve-stock")
def test_reserve_stock(body: dict):
    with tracer().start_as_current_span("test_reserve_stock"):
        try:
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="inventory-service", method_name="reserve_stock",
                    data=json.dumps(body).encode(), http_verb="POST", content_type="application/json",
                )
                return {"status": resp.status_code, "body": json.loads(resp.text())}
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
            from dapr.clients import DaprClient
            with DaprClient() as client:
                resp = client.invoke_method(
                    app_id="report-scheduler", method_name="cron-report",
                    data=json.dumps({"trigger": "manual_test"}).encode(),
                    http_verb="POST", content_type="application/json",
                )
                return {"status": resp.status_code, "body": resp.text()}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

# ============================================================
# Actor test routes (pub/sub publish → warehouse-actor subscriber → state store)
# https://docs.dapr.io/developing-applications/sdks/python/python-sdk-extensions/python-fastapi/
# ============================================================

STORE = "statestore"
PUBSUB = "pubsub"


def _publish_command(cmd: str, payload: dict):
    from dapr.clients import DaprClient
    import time
    payload["cmd"] = cmd
    with DaprClient() as c:
        c.publish_event(
            pubsub_name=PUBSUB, topic_name="warehouse.command",
            data=json.dumps(payload), data_content_type="application/json",
        )
    time.sleep(0.5)


def _read_state(key: str, default=None):
    from dapr.clients import DaprClient
    import urllib.parse
    with DaprClient() as c:
        resp = c.invoke_method(
            app_id="warehouse-actor",
            method_name=f"warehouse/state/{urllib.parse.quote(key, safe='')}",
            data=b"{}", http_verb="GET", content_type="application/json",
        )
        if resp.status_code == 200 and resp.text():
            try:
                return json.loads(resp.text())
            except Exception:
                return resp.text()
        return default


@app.post("/test/warehouse/shelf/set-weight")
def test_shelf_set_weight(body: dict):
    with tracer().start_as_current_span("test_shelf_weight"):
        try:
            shelf_id = body.get("shelf_id", "shelf-1")
            weight = body.get("weight", 10.0)
            _publish_command("set_weight", {"shelf_id": shelf_id, "weight": weight})
            return {"status": "ok", "weight": weight}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test/warehouse/shelf/get-weight")
def test_shelf_get_weight(shelf_id: str = Query("shelf-1")):
    with tracer().start_as_current_span("test_shelf_get"):
        try:
            w = _read_state(f"warehouse:shelf:{shelf_id}:weight", 0.0)
            return {"shelf_id": shelf_id, "weight": w}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.post("/test/warehouse/shelf/set-temp")
def test_shelf_set_temp(body: dict):
    with tracer().start_as_current_span("test_shelf_temp"):
        try:
            shelf_id = body.get("shelf_id", "shelf-1")
            temp = body.get("temperature", 22.0)
            _publish_command("set_temperature", {"shelf_id": shelf_id, "temperature": temp})
            return {"status": "ok", "temperature": temp}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test/warehouse/shelf/get-temp")
def test_shelf_get_temp(shelf_id: str = Query("shelf-1")):
    with tracer().start_as_current_span("test_shelf_get_temp"):
        try:
            t = _read_state(f"warehouse:shelf:{shelf_id}:temp", 22.0)
            return {"shelf_id": shelf_id, "temperature": t}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.post("/test/warehouse/shelf/scan")
def test_shelf_scan(body: dict):
    with tracer().start_as_current_span("test_shelf_scan"):
        try:
            shelf_id = body.get("shelf_id", "shelf-1")
            product = body.get("product", "book")
            _publish_command("scan", {"shelf_id": shelf_id, "product": product})
            vc = _read_state(f"warehouse:shelf:{shelf_id}:views", 0)
            return {"shelf_id": shelf_id, "view_count": vc}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.post("/test/warehouse/sales/increment")
def test_sales_increment(body: dict):
    with tracer().start_as_current_span("test_sales_inc"):
        try:
            product_id = body.get("product_id", "book")
            quantity = body.get("quantity", 1)
            _publish_command("increment_sales", {"product_id": product_id, "quantity": quantity})
            s = _read_state(f"warehouse:sales:{product_id}:total", 0)
            return {"product_id": product_id, "total_sales": s}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test/warehouse/sales/get")
def test_sales_get(product_id: str = Query("book")):
    with tracer().start_as_current_span("test_sales_get"):
        try:
            s = _read_state(f"warehouse:sales:{product_id}:total", 0)
            return {"product_id": product_id, "total_sales": s}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


# ============================================================
# Native Actor HTTP invoke routes (test real Actor pattern)
# ============================================================

DAPR_ACTORS = "http://localhost:3500/v1.0/actors"


def _actor_call(actor_type: str, actor_id: str, method: str, data=None):
    import requests
    url = f"{DAPR_ACTORS}/{actor_type}/{actor_id}/method/{method}"
    if data is not None:
        resp = requests.post(url, json=data, timeout=10)
    else:
        resp = requests.post(url, timeout=10)
    return resp


@app.post("/test/warehouse/native/shelf/set-weight")
def test_native_shelf_set_weight(body: dict):
    with tracer().start_as_current_span("native_shelf_weight"):
        try:
            shelf_id = body.get("shelf_id", "shelf-1")
            weight = body.get("weight", 10.0)
            resp = _actor_call("ShelfActor", shelf_id, "SetWeight", weight)
            return {"status": "ok" if resp.ok else "error", "weight": weight, "actor_result": resp.text}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test/warehouse/native/shelf/get-weight")
def test_native_shelf_get_weight(shelf_id: str = Query("shelf-1")):
    with tracer().start_as_current_span("native_shelf_get"):
        try:
            resp = _actor_call("ShelfActor", shelf_id, "GetWeight")
            w = resp.json() if resp.ok else 0.0
            return {"shelf_id": shelf_id, "weight": w}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.post("/test/warehouse/native/shelf/set-temp")
def test_native_shelf_set_temp(body: dict):
    with tracer().start_as_current_span("native_shelf_temp"):
        try:
            shelf_id = body.get("shelf_id", "shelf-1")
            temp = body.get("temperature", 22.0)
            resp = _actor_call("ShelfActor", shelf_id, "SetTemperature", temp)
            return {"status": "ok" if resp.ok else "error", "temperature": temp}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test/warehouse/native/shelf/get-temp")
def test_native_shelf_get_temp(shelf_id: str = Query("shelf-1")):
    with tracer().start_as_current_span("native_shelf_get_temp"):
        try:
            resp = _actor_call("ShelfActor", shelf_id, "GetTemperature")
            t = resp.json() if resp.ok else 22.0
            return {"shelf_id": shelf_id, "temperature": t}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.post("/test/warehouse/native/shelf/scan")
def test_native_shelf_scan(body: dict):
    with tracer().start_as_current_span("native_shelf_scan"):
        try:
            shelf_id = body.get("shelf_id", "shelf-1")
            product = body.get("product", "book")
            resp = _actor_call("ShelfActor", shelf_id, "OnProductScan", product)
            vc = resp.json() if resp.ok else 0
            return {"shelf_id": shelf_id, "view_count": vc}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.post("/test/warehouse/native/sales/increment")
def test_native_sales_increment(body: dict):
    with tracer().start_as_current_span("native_sales_inc"):
        try:
            product_id = body.get("product_id", "book")
            quantity = body.get("quantity", 1)
            resp = _actor_call("ProductSalesActor", product_id, "IncrementSales", quantity)
            s = resp.json() if resp.ok else 0
            return {"product_id": product_id, "total_sales": s}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))


@app.get("/test/warehouse/native/sales/get")
def test_native_sales_get(product_id: str = Query("book")):
    with tracer().start_as_current_span("native_sales_get"):
        try:
            resp = _actor_call("ProductSalesActor", product_id, "GetSales")
            s = resp.json() if resp.ok else 0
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
