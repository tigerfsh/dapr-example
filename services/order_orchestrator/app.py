"""
Order Orchestrator Service (Workflow)

Uses (all 6 Workflow patterns):
  - Task Chaining: validate → reserve → pay → ship
  - Fan-out/Fan-in: parallel fraud_check + credit_limit_check
  - Human Approval: wait_for_external_event("manager.approval")
  - Child Workflow: refund_workflow
  - Timer: payment grace period timeout
  - Saga Compensation: cancel / refund / release / notify on failure

Also:
  - Service Invocation: call payment-service and inventory-service from activities
  - Pub/Sub: programmatic subscription to order.created
  - State Management: save/read workflow data
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os
import uuid
import threading
from datetime import timedelta
from time import sleep
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability

init_observability("order-orchestrator")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("orchestrator")

import dapr.ext.workflow as wf  # noqa: E402

wf_runtime = wf.WorkflowRuntime()
STORE = "statestore"
PUBSUB = "pubsub"


@wf_runtime.activity(name="validate_order")
def validate_order(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity validate: %s", order.get("order_id"))
    if order.get("quantity", 0) <= 0:
        raise ValueError("invalid quantity")
    return {"validated": True, "order": order}


@wf_runtime.activity(name="fraud_check")
def fraud_check(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity fraud: %s", order.get("order_id"))
    passed = order.get("amount", 0) < 50000
    return {"passed": passed, "reason": "ok" if passed else "amount_too_high"}


@wf_runtime.activity(name="credit_limit_check")
def credit_limit_check(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity credit: %s", order.get("order_id"))
    passed = order.get("amount", 0) < 100000
    return {"passed": passed, "reason": "ok" if passed else "credit_exceeded"}


@wf_runtime.activity(name="reserve_inventory_wf")
def reserve_inventory_wf(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity reserve: %s", order.get("order_id"))
    from dapr.clients import DaprClient
    with DaprClient() as client:
        resp = client.invoke_method(
            app_id="inventory-service", method_name="reserve_stock",
            data=json.dumps({"item": order.get("item", "book"), "quantity": order.get("quantity", 1),
                             "order_id": order.get("order_id")}).encode(),
            http_verb="POST", content_type="application/json",
        )
        result = json.loads(resp.text())
        if not result.get("reserved"):
            raise Exception(f"insufficient stock: {result.get('reason')}")
        return {"reserved": True, "order": order}


@wf_runtime.activity(name="process_payment_wf")
def process_payment_wf(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity pay: %s", order.get("order_id"))
    from dapr.clients import DaprClient
    with DaprClient() as client:
        resp = client.invoke_method(
            app_id="payment-service", method_name="process_payment",
            data=json.dumps({"order_id": order.get("order_id"), "amount": order.get("amount", 99.9),
                             "card_number": order.get("card_number", "4111111111111111")}).encode(),
            http_verb="POST", content_type="application/json",
        )
        result = json.loads(resp.text())
        if not result.get("paid"):
            raise Exception("payment failed")
        return {"paid": True, "order": order}


@wf_runtime.activity(name="ship_order_wf")
def ship_order_wf(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity ship: %s", order.get("order_id"))
    from dapr.clients import DaprClient
    with DaprClient() as client:
        client.publish_event(pubsub_name=PUBSUB, topic_name="order.shipped",
                             data=json.dumps({"order_id": order.get("order_id"), "user": order.get("user", "demo_user")}),
                             data_content_type="application/json")
    return {"shipped": True, "order": order}


@wf_runtime.activity(name="cancel_order_wf")
def cancel_order_wf(ctx, activity_input: dict) -> dict:
    log.info("Activity cancel (compensation): %s", activity_input.get("reason"))
    return {"cancelled": True}


@wf_runtime.activity(name="refund_payment_wf")
def refund_payment_wf(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity refund (compensation): %s", order.get("order_id"))
    from dapr.clients import DaprClient
    with DaprClient() as client:
        client.invoke_method(app_id="payment-service", method_name="refund",
                             data=json.dumps({"order_id": order.get("order_id"), "amount": order.get("amount")}).encode(),
                             http_verb="POST", content_type="application/json")
    return {"refunded": True}


@wf_runtime.activity(name="release_inventory_wf")
def release_inventory_wf(ctx, activity_input: dict) -> dict:
    log.info("Activity release inventory (compensation)")
    return {"released": True}


@wf_runtime.activity(name="notify_cancellation_wf")
def notify_cancellation_wf(ctx, activity_input: dict) -> dict:
    order = activity_input.get("order", activity_input)
    log.info("Activity notify cancel: %s", order.get("order_id"))
    from dapr.clients import DaprClient
    with DaprClient() as client:
        client.publish_event(pubsub_name=PUBSUB, topic_name="order.cancelled",
                             data=json.dumps({"order_id": order.get("order_id"), "reason": str(activity_input.get("reason"))}),
                             data_content_type="application/json")
    return {"notified": True}


@wf_runtime.workflow(name="order_processing")
def order_processing(ctx: wf.DaprWorkflowContext, wf_input: dict):
    order = wf_input.get("order", wf_input)
    order_id = order.get("order_id", "unknown")
    log.info("WF start: %s", order_id)

    try:
        validated = yield ctx.call_activity(validate_order, input=wf_input)

        parallel_results = yield ctx.call_activities([
            wf.call_activity(fraud_check, input=validated),
            wf.call_activity(credit_limit_check, input=validated),
        ])
        for r in parallel_results:
            if not r.get("passed"):
                raise Exception(f"checks failed: {r.get('reason')}")

        if order.get("amount", 0) > 10000:
            log.info("WF %s waiting for manager.approval", order_id)
            yield ctx.wait_for_external_event("manager.approval")
            log.info("WF %s approved", order_id)

        yield ctx.call_activity(reserve_inventory_wf, input=validated)
        yield ctx.call_activity(process_payment_wf, input=validated)

        timeout_at = ctx.current_utc_datetime + timedelta(seconds=1800)
        payment_timer = yield ctx.create_timer(fire_at=timeout_at)
        yield payment_timer

        result = yield ctx.call_activity(ship_order_wf, input=validated)
        return {"workflow": "order_processing", "order_id": order_id, "status": "completed", "result": result}
    except Exception as e:
        log.error("WF %s failed, starting Saga: %s", order_id, e)
        yield ctx.call_activity(cancel_order_wf, input={"order": order, "reason": str(e)})
        yield ctx.call_activity(refund_payment_wf, input={"order": order, "reason": str(e)})
        yield ctx.call_activity(release_inventory_wf, input={"order": order, "reason": str(e)})
        yield ctx.call_activity(notify_cancellation_wf, input={"order": order, "reason": str(e)})
        raise


@wf_runtime.workflow(name="refund_workflow")
def refund_workflow(ctx: wf.DaprWorkflowContext, wf_input: dict):
    order = wf_input.get("order", wf_input)
    order_id = order.get("order_id", "unknown")
    log.info("Child WF refund: %s", order_id)
    yield ctx.call_activity(refund_payment_wf, input={"order": order})
    yield ctx.call_activity(release_inventory_wf, input={"order": order})
    yield ctx.call_activity(notify_cancellation_wf, input={"order": order, "reason": "user_requested_refund"})
    return {"workflow": "refund", "order_id": order_id, "status": "completed"}


def _on_order_created(data: Any):
    try:
        order_data = json.loads(data) if isinstance(data, (str, bytes)) else data
        wf_client = wf.DaprWorkflowClient()
        order_id = order_data.get("order_id", f"wf_{uuid.uuid4().hex[:8]}")
        wf_input = {"order": {
            "order_id": order_id, "amount": order_data.get("amount", 99.9),
            "quantity": order_data.get("quantity", 1), "item": order_data.get("item", "book"),
            "user": order_data.get("user", "demo_user"),
            "card_number": order_data.get("card_number", "4111111111111111"),
        }}
        instance_id = wf_client.schedule_new_workflow(workflow=order_processing, input=wf_input)
        log.info("WF scheduled: order=%s instance=%s", order_id, instance_id)
    except Exception as e:
        log.error("Failed to start workflow: %s", e)


if __name__ == "__main__":
    wf_runtime.start()
    sleep(5)
    log.info("Workflow runtime ready, listening for order.created...")
    try:
        from dapr.clients import DaprClient
        with DaprClient() as client:
            client.subscribe_with_handler(
                PUBSUB, "order.created", _on_order_created,
            )
            threading.Event().wait()
    except KeyboardInterrupt:
        pass
    finally:
        wf_runtime.shutdown()
