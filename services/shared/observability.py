"""
Shared Observability module for Dapr services.

- Dapr auto-propagates W3C trace context across services (Service Invocation / PubSub).
- This module provides OpenTelemetry initialization for within-service tracing.
- Logs are auto-injected with trace_id/span_id via LoggingInstrumentor.
- Usage: in each service's main, call init_observability("service-name").
"""
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.instrumentation.logging import LoggingInstrumentor

_tracer = None


def init_observability(service_name: str):
    global _tracer
    resource = Resource.create({SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)
    try:
        exporter = OTLPSpanExporter(endpoint="http://otel-collector:4317", insecure=True)
        provider.add_span_processor(BatchSpanProcessor(exporter))
    except Exception:
        pass
    trace.set_tracer_provider(provider)
    LoggingInstrumentor().instrument(set_logging_format=True)
    _tracer = trace.get_tracer(service_name)


def tracer():
    return _tracer or trace.get_tracer("default")
