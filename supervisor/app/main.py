"""FastAPI 监管器入口：进程状态/冷却/试启动查询，服务启停，依赖故障模拟。"""
from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .supervisor import DEPENDENCY_URL, Supervisor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

sup = Supervisor()


@asynccontextmanager
async def lifespan(app: FastAPI):
    sup.start()
    yield
    await sup.shutdown()


app = FastAPI(title="collector-supervisor", lifespan=lifespan)


class ReadyReport(BaseModel):
    service: str
    token: str


class SlowStopRequest(BaseModel):
    seconds: float = 0.0


@app.get("/")
async def index():
    return {
        "service": "collector-supervisor",
        "endpoints": [
            "GET  /status",
            "POST /services/{name}/enable[?wait_reap=true]",
            "POST /services/{name}/disable",
            "POST /services/{name}/kill   (测试辅助：模拟崩溃)",
            "POST /services/{name}/test/slow-stop  (测试辅助：慢退出钩子)",
            "POST /dependency/fail",
            "POST /dependency/recover",
            "POST /internal/ready         (子进程就绪回调)",
        ],
    }


@app.get("/status")
async def status():
    snap = sup.snapshot()
    snap["dependency"] = await _dependency_state()
    return snap


@app.post("/internal/ready")
async def internal_ready(rep: ReadyReport):
    code, body = await sup.report_ready(rep.service, rep.token)
    return JSONResponse(body, status_code=code)


@app.post("/services/{name}/enable")
async def enable_service(name: str, wait_reap: bool = Query(False)):
    """重新启用服务。

    默认立即受理：若旧实例仍在回收，响应与 /status 均带 ``reaping=true``，
    新实例只在旧进程退出确认后拉起。``?wait_reap=true`` 时接口在锁外等待
    旧实例回收确认（受 REAP_CONFIRM_TIMEOUT_SECONDS 限制）后再答复。
    """
    try:
        return await sup.set_enabled(name, True, wait_reap=wait_reap)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")


@app.post("/services/{name}/disable")
async def disable_service(name: str):
    try:
        return await sup.set_enabled(name, False)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")


@app.post("/services/{name}/kill")
async def kill_service(name: str):
    try:
        killed = await sup.kill(name)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")
    if not killed:
        raise HTTPException(409, f"service not running: {name}")
    return {"service": name, "killed": True}


@app.post("/services/{name}/test/slow-stop")
async def set_slow_stop(name: str, req: SlowStopRequest):
    """测试辅助：设置慢退出钩子（{"seconds": 12}）；seconds=0 清除。"""
    try:
        return await sup.set_slow_stop(name, req.seconds)
    except KeyError:
        raise HTTPException(404, f"unknown service: {name}")


@app.post("/dependency/fail")
async def dependency_fail():
    return await _dependency_admin("fail")


@app.post("/dependency/recover")
async def dependency_recover():
    return await _dependency_admin("recover")


@app.post("/admin/shutdown")
async def admin_shutdown():
    """演示便利：停止全部子进程后退出监管器进程。"""
    await sup.shutdown()
    asyncio.get_running_loop().call_later(0.3, os._exit, 0)
    return {"shutting_down": True}


async def _dependency_admin(action: str):
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            r = await client.post(f"{DEPENDENCY_URL}/admin/{action}")
            return {"ok": r.status_code == 200, "dependency": r.json()}
    except Exception as exc:
        raise HTTPException(502, f"dependency admin unreachable: {exc}")


async def _dependency_state():
    try:
        async with httpx.AsyncClient(timeout=1.5) as client:
            r = await client.get(f"{DEPENDENCY_URL}/health")
            return {
                "url": DEPENDENCY_URL,
                "healthy": r.status_code == 200,
                "status_code": r.status_code,
            }
    except Exception as exc:
        return {"url": DEPENDENCY_URL, "healthy": False, "error": str(exc)}
