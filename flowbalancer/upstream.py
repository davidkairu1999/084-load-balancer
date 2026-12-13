"""Independent synthetic upstream service; all state is local to this process."""

import asyncio
import hashlib
import os
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from .models import REQUEST_BYTES, UPSTREAM_IDS, EchoRequest, strict_json


class BoundedBody:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        data = bytearray()
        status, code = 400, "invalid_json"
        try:
            async with asyncio.timeout(1):
                while True:
                    frame = await receive()
                    if frame["type"] == "http.disconnect":
                        return
                    chunk = frame.get("body", b"")
                    if len(data) + len(chunk) > REQUEST_BYTES:
                        status, code = 413, "request_too_large"
                        raise ValueError(code)
                    data.extend(chunk)
                    if not frame.get("more_body", False):
                        break
                    await asyncio.sleep(0)
            if data:
                strict_json(bytes(data))
        except TimeoutError:
            status, code = 408, "upload_timeout"
        except (ValueError, UnicodeError):
            pass
        else:
            delivered = False

            async def replay():
                nonlocal delivered
                if not delivered:
                    delivered = True
                    return {"type": "http.request", "body": bytes(data), "more_body": False}
                return await receive()

            return await self.app(scope, replay, send)
        await JSONResponse({"error": {"code": code}}, status_code=status)(scope, receive, send)


def create_upstream(upstream_id: str, *, slow_ms: int = 1000):
    if upstream_id not in UPSTREAM_IDS or type(slow_ms) is not int or not 50 <= slow_ms <= 2000:
        raise ValueError("invalid upstream identity or bounded delay")
    generation = uuid.uuid4().hex
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(BoundedBody)

    def identity():
        return {"upstream_id": upstream_id, "generation_id": generation, "pid": os.getpid()}

    @app.exception_handler(RequestValidationError)
    async def invalid(_request, _error):
        return JSONResponse({"error": {"code": "invalid_request"}}, status_code=422)

    @app.get("/health")
    async def health():
        return {"status": "ready", **identity()}

    async def echo_response(request, message):
        body = await request.body()
        observed = {
            name: request.headers.get(name)
            for name in ("x-client-hop", "x-client-end", "x-forwarded-for", "host")
        }
        return JSONResponse(
            {
                **identity(),
                "method": request.method,
                "message": message,
                "body_sha256": hashlib.sha256(body).hexdigest(),
                "observed_headers": observed,
            },
            headers={
                "Connection": "X-Upstream-Hop, keep-alive",
                "X-Upstream-Hop": "remove-me",
                "X-Upstream-End": "retained",
            },
        )

    @app.get("/v1/echo")
    async def get_echo(request: Request):
        return await echo_response(request, "synthetic echo")

    @app.post("/v1/echo")
    async def post_echo(request: Request, payload: EchoRequest):
        return await echo_response(request, payload.message)

    @app.get("/v1/slow")
    async def slow(request: Request):
        await asyncio.sleep(slow_ms / 1000)
        return await echo_response(request, "synthetic slow response")

    return app
