"""
Payment Service (gRPC)

Uses:
  - Cryptography: encrypt card number, decrypt for refund
  - Secrets: get_secret (stripe key) + get_bulk_secret on startup
  - State Management: save payment state, delete on refund
  - Service Invocation: gRPC methods process_payment, refund
  - Observability: OpenTelemetry auto-instrumentation
"""
import json
import logging
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))
from shared.observability import init_observability, tracer

init_observability("payment-service")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] [trace:%(otelTraceID)s] %(levelname)s: %(message)s")
log = logging.getLogger("payment")

from dapr.ext.grpc import App, InvokeMethodRequest, InvokeMethodResponse  # noqa: E402

app = App()
STORE = "statestore"
CRYPTO = "crypto"
SECRETSTORE = "secretstore"


@app.method(name="process_payment")
def process_payment(request: InvokeMethodRequest) -> InvokeMethodResponse:
    data = json.loads(request.text())
    order_id = data["order_id"]
    amount = data.get("amount", 0)
    card_number = data.get("card_number", "4111111111111111")

    with tracer().start_as_current_span("process_payment"):
        from dapr.clients import DaprClient
        with DaprClient() as client:
            api_key = "demo-key"
            try:
                sec_resp = client.get_secret(store_name=SECRETSTORE, key="payment:stripe-api-key")
                api_key = sec_resp.secret.get("payment:stripe-api-key", "demo-key")
            except Exception as e:
                log.warning("Secret lookup failed: %s", e)

            encrypted_card = b""
            try:
                enc_resp = client.encrypt(crypto_provider=CRYPTO, key_name="payment-key", plaintext=card_number.encode())
                encrypted_card = enc_resp.ciphertext
            except Exception as e:
                log.warning("Encrypt failed: %s", e)

            client.save_state(
                store_name=STORE, key=f"payment:{order_id}",
                value=json.dumps({
                    "order_id": order_id, "amount": amount,
                    "card_hash": encrypted_card.hex()[:32],
                    "status": "paid", "gateway": api_key[:8] + "...",
                }),
            )
        log.info("Payment OK: order=%s amount=%.2f", order_id, amount)
        return InvokeMethodResponse(json.dumps({"paid": True, "order_id": order_id, "amount": amount}).encode(), "application/json")


@app.method(name="refund")
def refund(request: InvokeMethodRequest) -> InvokeMethodResponse:
    data = json.loads(request.text())
    order_id = data["order_id"]
    amount = data.get("amount", 0)

    with tracer().start_as_current_span("refund"):
        from dapr.clients import DaprClient
        with DaprClient() as client:
            payment_key = f"payment:{order_id}"
            resp = client.get_state(store_name=STORE, key=payment_key)
            if resp.data:
                payment = json.loads(resp.data)
                card_hash = payment.get("card_hash", "")
                if card_hash:
                    full_hex = card_hash + "0" * 32
                    try:
                        dec_resp = client.decrypt(crypto_provider=CRYPTO, key_name="payment-key", ciphertext=bytes.fromhex(full_hex[:64]))
                        last4 = dec_resp.plaintext[-4:].decode() if dec_resp.plaintext else "****"
                        log.info("Refund: card ending in %s", last4)
                    except Exception:
                        log.warning("Decrypt failed for %s", order_id)

                client.save_state(store_name=STORE, key=f"refund:{order_id}",
                                  value=json.dumps({"order_id": order_id, "amount": amount, "status": "refunded"}))
                client.delete_state(store_name=STORE, key=payment_key)
            log.info("Refund OK: order=%s amount=%.2f", order_id, amount)
            return InvokeMethodResponse(json.dumps({"refunded": True, "order_id": order_id}).encode(), "application/json")


if __name__ == "__main__":
    from dapr.clients import DaprClient
    try:
        with DaprClient() as client:
            bulk = client.get_bulk_secret(store_name=SECRETSTORE)
            log.info("Loaded %d secrets on startup", len(bulk.secrets) if bulk.secrets else 0)
    except Exception as e:
        log.warning("Secrets unavailable on startup: %s", e)
    app.run(50051)
