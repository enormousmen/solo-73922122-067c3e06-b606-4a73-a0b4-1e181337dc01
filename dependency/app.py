"""共享依赖模拟服务：可切换健康/故障状态，供采集进程做就绪检查。"""
from fastapi import FastAPI
from fastapi.responses import JSONResponse

app = FastAPI(title="shared-dependency-sim")
state = {"healthy": True}


@app.get("/health")
def health():
    if state["healthy"]:
        return {"ok": True}
    return JSONResponse({"ok": False, "detail": "simulated outage"}, status_code=503)


@app.post("/admin/fail")
def fail():
    state["healthy"] = False
    return {"healthy": False}


@app.post("/admin/recover")
def recover():
    state["healthy"] = True
    return {"healthy": True}


@app.get("/state")
def get_state():
    return {"healthy": state["healthy"]}
