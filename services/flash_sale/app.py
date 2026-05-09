"""
Flash Sale Service

Uses:
  - Distributed Lock: try_lock/unlock for stock deduction
  - State Management: ETag optimistic lock for inventory state
  - Service Invocation: gRPC call to inventory-service
  - Pub/Sub: publish order.created / flash-sale.reminder (with TTL) / flash-sale.winners (bulk)
  - Configuration: subscribe to feature toggle changes (hot reload)
  - State Management: query_state for active campaigns
  - Observability: OpenTelemetry auto-instrumentation (trace propagation by Dapr)
"""
import json
import logging
import uuid
from datetime import datetime, timezone

from dapr.clients import DaprClient
from dapr.ext.fastapi import DaprApp
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import sys
import os
sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability, tracer

init_observability("flash-sale")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("flash-sale")

app = FastAPI(title="Flash Sale Service")
dapr_app = DaprApp(app)

STORE = "statestore"
PUBSUB = "pubsub"
LOCKSTORE = "lockstore"


class JoinFlashSaleRequest(BaseModel):
    campaign_id: str
    item: str
    quantity: int = 1


class CreateCampaignRequest(BaseModel):
    campaign_id: str
    item: str
    total_stock: int
    starts_in_seconds: int = 10


def _ensure_campaign_state(client, campaign_id, item, total_stock):
    campaign_key = f"campaign:{campaign_id}"
    resp = client.get_state(store_name=STORE, key=campaign_key)
    if not resp.data:
        initial_data = json.dumps({
            "campaign_id": campaign_id, "item": item,
            "total_stock": total_stock, "remaining": total_stock,
            "status": "active", "version": 0,
            "created_at": datetime.now(timezone.utc).isoformat(),
        })
        client.save_state(store_name=STORE, key=campaign_key, value=initial_data)
        log.info("Campaign %s created, stock=%d", campaign_id, total_stock)


@app.post("/campaigns/create")
def create_campaign(req: CreateCampaignRequest):
    with tracer().start_as_current_span("create_campaign"):
        with DaprClient() as client:
            _ensure_campaign_state(client, req.campaign_id, req.item, req.total_stock)
            remind_data = json.dumps({
                "campaign_id": req.campaign_id, "item": req.item,
                "starts_in": req.starts_in_seconds,
                "message": f"秒杀 {req.item} 即将开始",
            })
            client.publish_event(
                pubsub_name=PUBSUB, topic_name="flash-sale.reminder",
                data=remind_data, data_content_type="application/json",
                publish_metadata={"ttlInSeconds": str(req.starts_in_seconds)},
            )
            log.info("flash-sale.reminder with TTL=%ds, campaign=%s", req.starts_in_seconds, req.campaign_id)
            return {"status": "created", "campaign_id": req.campaign_id}


@app.post("/flash-sale/join")
def join_flash_sale(req: JoinFlashSaleRequest):
    client_id = str(uuid.uuid4())[:8]
    resource_id = f"campaign:{req.campaign_id}:stock"
    campaign_key = f"campaign:{req.campaign_id}"

    with tracer().start_as_current_span("flash_sale_join"):
        with DaprClient() as client:
            lock_resp = client.try_lock(
                store_name=LOCKSTORE, resource_id=resource_id,
                lock_owner=client_id, expiry_in_seconds=10,
            )
            if not lock_resp.success:
                raise HTTPException(status_code=423, detail="秒杀太火爆，稍后再试")

            try:
                config_resp = client.get_configuration(
                    store_name="configstore", keys=["flash_sale_enabled", "max_order_per_user"],
                )
                enabled = config_resp.items.get("flash_sale_enabled", {}).get("value", "false")
                if enabled != "true":
                    raise HTTPException(status_code=503, detail="秒杀已关闭")

                state_resp = client.get_state(store_name=STORE, key=campaign_key)
                if not state_resp.data:
                    raise HTTPException(status_code=404, detail="活动不存在")

                campaign = json.loads(state_resp.data)
                etag = state_resp.etag
                if campaign["remaining"] <= 0:
                    raise HTTPException(status_code=400, detail="已售罄")

                inv_resp = client.invoke_method(
                    app_id="inventory-service", method_name="check_stock",
                    data=json.dumps({"item": req.item, "quantity": req.quantity}).encode(),
                    http_verb="POST", content_type="application/json",
                )
                if inv_resp.status_code != 200:
                    raise HTTPException(status_code=400, detail="库存不足")

                campaign["remaining"] -= req.quantity
                campaign["version"] += 1
                try:
                    client.save_state(store_name=STORE, key=campaign_key,
                                      value=json.dumps(campaign), etag=etag,
                                      state_metadata={"concurrency": "first-write"})
                except Exception:
                    raise HTTPException(status_code=409, detail="并发冲突，请重试")

                order_id = f"order_{uuid.uuid4().hex[:8]}"
                client.publish_event(
                    pubsub_name=PUBSUB, topic_name="order.created",
                    data=json.dumps({"order_id": order_id, "campaign_id": req.campaign_id,
                                     "item": req.item, "quantity": req.quantity, "user": "demo_user"}),
                    data_content_type="application/json",
                )
                log.info("Order %s created, remaining=%d", order_id, campaign["remaining"])
                return {"order_id": order_id, "status": "created", "remaining": campaign["remaining"]}
            finally:
                client.unlock(store_name=LOCKSTORE, resource_id=resource_id, lock_owner=client_id)


@app.post("/flash-sale/end/{campaign_id}")
def end_campaign(campaign_id: str):
    with tracer().start_as_current_span("end_campaign"):
        with DaprClient() as client:
            campaign_key = f"campaign:{campaign_id}"
            resp = client.get_state(store_name=STORE, key=campaign_key)
            if not resp.data:
                raise HTTPException(status_code=404, detail="活动不存在")
            campaign = json.loads(resp.data)
            campaign["status"] = "ended"
            client.save_state(store_name=STORE, key=campaign_key, value=json.dumps(campaign))

            winners_data = json.dumps({
                "campaign_id": campaign_id, "item": campaign["item"],
                "total_sold": campaign["total_stock"] - campaign["remaining"],
            })
            client.publish_bulk_event(
                pubsub_name=PUBSUB, topic_name="flash-sale.winners",
                events=[winners_data], publish_metadata={},
            )
            log.info("Bulk pub flash-sale.winners for %s", campaign_id)
            return {"status": "ended", "campaign_id": campaign_id}


@app.get("/campaigns/active")
def list_active_campaigns():
    with tracer().start_as_current_span("query_active_campaigns"):
        with DaprClient() as client:
            query = json.dumps({
                "filter": {"EQ": {"status": "active"}},
                "sort": [{"key": "created_at", "order": "DESC"}],
                "page": {"limit": 20},
            })
            resp = client.query_state(store_name=STORE, query=query)
            campaigns = [json.loads(r.data) for r in resp.results if r.data]
            return {"campaigns": campaigns}


_subscription_id = None


@app.on_event("startup")
async def startup():
    global _subscription_id
    try:
        dapr_client = DaprClient()

        def on_config_change(items):
            for k, v in items.items():
                log.info("Config changed: %s => %s", k, v.value)

        _subscription_id = dapr_client.subscribe_configuration(
            store_name="configstore",
            keys=["flash_sale_enabled", "max_order_per_user"],
            handler=on_config_change,
        )
        log.info("Config subscription active: %s", _subscription_id)
        dapr_client.close()
    except Exception as e:
        log.warning("Config subscribe unavailable: %s", e)


@app.on_event("shutdown")
async def shutdown():
    if _subscription_id:
        try:
            with DaprClient() as c:
                c.unsubscribe_configuration(store_name="configstore", subscription_id=_subscription_id)
        except Exception:
            pass


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)
