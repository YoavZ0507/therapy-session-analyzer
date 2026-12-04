"""Record request timing and status using only server-defined HTTP attributes."""

import os

from fastapi.routing import APIRoute
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor, SpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from starlette.types import ASGIApp, Message, Receive, Scope, Send

HTTP_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH"})


def create_request_tracer_provider(exporter: SpanExporter | None) -> TracerProvider | None:
    if exporter is None:
        if os.getenv("SESSION_TRACE_CONSOLE", "false").strip().lower() != "true":
            return None
        exporter = ConsoleSpanExporter()
    provider = TracerProvider(resource=Resource({"service.name": "session-api"}), shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider


class RequestTracingMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or (tracer := scope["app"].state.request_tracer) is None:
            await self.app(scope, receive, send)
            return

        method = scope["method"] if scope["method"] in HTTP_METHODS else "_OTHER"
        status_code = 500

        async def send_with_status(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        with tracer.start_as_current_span(
            "HTTP request", context=Context(), kind=SpanKind.SERVER,
            record_exception=False, set_status_on_exception=False,
        ) as span:
            try:
                await self.app(scope, receive, send_with_status)
            finally:
                span.set_attribute("http.request.method", method)
                span.set_attribute("http.response.status_code", status_code)
                route = scope.get("route")
                if isinstance(route, APIRoute):
                    span.set_attribute("http.route", route.path)
                    span.update_name(f"{method} {route.path}")
                if status_code >= 500:
                    span.set_status(StatusCode.ERROR)
