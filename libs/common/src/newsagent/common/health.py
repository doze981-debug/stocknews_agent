"""Tiny aiohttp server exposing /health, /ready and /metrics."""

from collections.abc import Awaitable, Callable

from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

ReadyCheck = Callable[[], Awaitable[bool]]


async def start_health_server(port: int, ready_checks: dict[str, ReadyCheck]) -> web.AppRunner:
    async def health(_: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def ready(_: web.Request) -> web.Response:
        results: dict[str, bool] = {}
        for name, check in ready_checks.items():
            try:
                results[name] = bool(await check())
            except Exception:  # noqa: BLE001
                results[name] = False
        ok = all(results.values())
        return web.json_response(
            {"status": "ok" if ok else "unavailable", "checks": results},
            status=200 if ok else 503,
        )

    async def metrics(_: web.Request) -> web.Response:
        return web.Response(body=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    app = web.Application()
    app.add_routes(
        [web.get("/health", health), web.get("/ready", ready), web.get("/metrics", metrics)]
    )
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", port).start()
    return runner
