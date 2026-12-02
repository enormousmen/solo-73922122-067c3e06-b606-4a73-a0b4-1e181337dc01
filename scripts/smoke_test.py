#!/usr/bin/env python3
"""端到端冒烟测试：共享依赖故障 → 冷却 → 试启动 → 恢复，以及试启动中途停用。

用法: python3 scripts/smoke_test.py [base_url]   默认 http://127.0.0.1:8000
前置: 监管器与依赖模拟服务已启动，且参数为默认值（冷却 15s、阈值 3）。
"""
import json
import sys
import time
import urllib.error
import urllib.request

BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000").rstrip("/")
T0 = time.time()
FAILURES = []


def ts() -> str:
    return f"{time.time() - T0:6.1f}s"


def log(msg: str) -> None:
    print(f"[{ts()}] {msg}", flush=True)


def api(method: str, path: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")


def wait_for(desc: str, cond, timeout: float = 60, interval: float = 0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, last = api("GET", "/status")
        try:
            if cond(last):
                log(f"OK: {desc}")
                return last
        except (KeyError, TypeError):
            pass
        time.sleep(interval)
    raise AssertionError(f"TIMEOUT: {desc}; last={json.dumps(last)[:500]}")


def check(desc: str, ok: bool) -> None:
    log(("PASS: " if ok else "FAIL: ") + desc)
    if not ok:
        FAILURES.append(desc)


ALL = ("collector-a", "collector-b", "collector-c")

log("=== 0) 初始状态：三进程就绪，组状态 normal ===")
st = wait_for(
    "all three ready, group normal",
    lambda s: s["group"]["mode"] == "normal"
    and all(s["services"][n]["ready"] for n in ALL),
    timeout=60,
)

log("=== 1) 共享依赖故障 → 反复重启 → 合计3次未就绪退出 → 冷却 ===")
api("POST", "/dependency/fail")
log("dependency FAILED")
st = wait_for(
    "group enters cooldown",
    lambda s: s["group"]["mode"] == "cooldown", timeout=90,
)
check("合计未就绪退出计数达到阈值(>=3)",
      st["group"]["consecutive_not_ready_exits"] >= 3)
check("冷却期间组内两服务均停止",
      not st["services"]["collector-a"]["running"]
      and not st["services"]["collector-b"]["running"])

log("=== 2) 冷却期间：自动重启确实暂停；独立服务照常重启 ===")
starts_a = st["services"]["collector-a"]["starts"]
starts_b = st["services"]["collector-b"]["starts"]
time.sleep(3)
_, st = api("GET", "/status")
check("冷却期间组内无新增启动（自动重启已暂停）",
      st["services"]["collector-a"]["starts"] == starts_a
      and st["services"]["collector-b"]["starts"] == starts_b)

code, _ = api("POST", "/services/collector-c/kill")
check("kill collector-c 成功", code == 200)
time.sleep(2.5)
_, st = api("GET", "/status")
check("独立服务 collector-c 在组冷却期间照常重启",
      st["services"]["collector-c"]["running"]
      and st["group"]["mode"] == "cooldown")

log("=== 3) 依赖仍故障：冷却结束 → 试启动 → 失败 → 重新冷却 ===")
st = wait_for("第一次试启动开始",
              lambda s: s["group"]["mode"] == "trial", timeout=60)
trial1 = st["group"]["trial"]["service"]
log(f"trial #1 -> {trial1}")
st = wait_for(
    "试启动失败后重新冷却",
    lambda s: s["group"]["mode"] == "cooldown"
    and "trial" in s["group"]["cooldown"]["reason"],
    timeout=60,
)
check("重新冷却原因记录为试启动失败",
      "trial" in st["group"]["cooldown"]["reason"])

log("=== 4) 试启动途中停用：回收进程、迟到就绪被拒、不放行同组 ===")
st = wait_for("第二次试启动开始",
              lambda s: s["group"]["mode"] == "trial", timeout=60)
trial2 = st["group"]["trial"]["service"]
token2 = st["services"][trial2]["token"]
log(f"trial #2 -> {trial2}, 立即停用")
t_dis = time.time()
code, body = api("POST", f"/services/{trial2}/disable")
check("停用接口返回 trial_aborted=true",
      code == 200 and body.get("trial_aborted") is True)

st = wait_for("被停用的试启动服务被回收",
              lambda s: not s["services"][trial2]["running"], timeout=15, interval=0.2)
check("回收及时（停用后 8s 内）", time.time() - t_dis < 8)
check("停用后组回到冷却态", st["group"]["mode"] == "cooldown")

code, body = api("POST", "/internal/ready",
                 {"service": trial2, "token": token2})
check("迟到的就绪信号被拒绝(409)", code == 409)
_, st = api("GET", "/status")
sibling = "collector-b" if trial2 == "collector-a" else "collector-a"
check("迟到就绪未放行同组（仍冷却、同伴未启动）",
      st["group"]["mode"] == "cooldown"
      and not st["services"][sibling]["running"])

log("=== 5) 下一次试启动改选另一个服务 ===")
st = wait_for("第三次试启动开始",
              lambda s: s["group"]["mode"] == "trial", timeout=60)
trial3 = st["group"]["trial"]["service"]
log(f"trial #3 -> {trial3}")
check("改试了另一个（未选已停用的服务）", trial3 != trial2)

log("=== 6) 恢复依赖 → 试启动成功 → 放行同组 ===")
api("POST", "/dependency/recover")
log("dependency RECOVERED")
st = wait_for("试启动就绪，组恢复正常",
              lambda s: s["group"]["mode"] == "normal", timeout=60)
check("试启动服务已就绪", st["services"][trial3]["ready"])
check("故障计数已清零", st["group"]["consecutive_not_ready_exits"] == 0)
check("被停用的服务保持停止", not st["services"][trial2]["running"])

log("=== 7) 重新启用被停用的服务 ===")
api("POST", f"/services/{trial2}/enable")
st = wait_for(
    "重新启用后拉起并就绪",
    lambda s: s["services"][trial2]["running"] and s["services"][trial2]["ready"],
    timeout=30,
)

log("=== 8) 终态检查 ===")
_, st = api("GET", "/status")
check("三进程全部就绪", all(st["services"][n]["ready"] for n in ALL))
check("组状态 normal", st["group"]["mode"] == "normal")
check("依赖健康", st["dependency"]["healthy"] is True)

print()
if FAILURES:
    print(f"SMOKE RESULT: FAIL ({len(FAILURES)} 项)")
    for f in FAILURES:
        print(f"  - {f}")
    sys.exit(1)
print(f"SMOKE RESULT: PASS (总耗时 {time.time() - T0:.0f}s)")
