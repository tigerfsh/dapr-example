"""
Shared Observability module for Dapr services.

- Dapr auto-propagates W3C trace context across services (Service Invocation / PubSub).
- This module provides OpenTelemetry initialization for within-service tracing.
- Logs are auto-injected with trace_id/span_id via LoggingInstrumentor.
- Logs are exported via OTLP to OTEL Collector for trace-log correlation in OpenObserve.
- Usage: in each service's main, call init_observability("service-name").
"""
import logging

from opentelemetry import trace
from opentelemetry._logs import set_logger_provider
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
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

    log_provider = LoggerProvider(resource=resource)
    try:
        log_exporter = OTLPLogExporter(endpoint="http://otel-collector:4317", insecure=True)
        log_provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))
    except Exception:
        pass
    set_logger_provider(log_provider)

    handler = LoggingHandler(logger_provider=log_provider)
    logging.getLogger().addHandler(handler)

    LoggingInstrumentor().instrument(set_logging_format=True)

    _tracer = trace.get_tracer(service_name)


def tracer():
    return _tracer or trace.get_tracer("default")
