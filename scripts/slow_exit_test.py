#!/usr/bin/env python3
"""慢退出回归测试：停用慢退出的 collector-a 期间，collector-c 的模拟崩溃
与自动重启必须并行完成；退出未确认时 /status 显示 reaping 且未就绪，
旧令牌的迟到就绪被拒；重新启用（等待回收 / 先受理两种方式）都只能在
旧进程退出确认后拉起新实例。

用法:
    python3 scripts/slow_exit_test.py [base_url]
环境变量:
    SLOW_TEST_SECONDS   慢退出时长（默认 12s）
    SLOW_SERVICE        被慢退出的组内服务（默认 collector-a）

前置: 监管器 + dependency 已启动且三进程初始就绪（默认参数即可；
本脚本自己通过 /services/{name}/test/slow-stop 注入慢退出钩子）。
仅用标准库。
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = (sys.argv[1] if len(sys.argv) > 1 else os.getenv("SUPERVISOR_BASE", "http://127.0.0.1:8000")).rstrip("/")
SLOW = float(os.getenv("SLOW_TEST_SECONDS", "12"))
SVC = os.getenv("SLOW_SERVICE", "collector-a")
SIBLING = "collector-b" if SVC == "collector-a" else "collector-a"
INDEP = "collector-c"
T0 = time.time()
FAILURES = []


def ts() -> str:
    return f"{time.time() - T0:6.1f}s"


def log(msg: str) -> None:
    print(f"[{ts()}] {msg}", flush=True)


def check(desc: str, ok: bool, detail: str = "") -> None:
    log(("PASS: " if ok else "FAIL: ") + desc + (f"  [{detail}]" if detail else ""))
    if not ok:
        FAILURES.append(desc)


def api(method: str, path: str, body=None, timeout: float = 15):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        try:
            payload = json.loads(e.read().decode() or "{}")
        except json.JSONDecodeError:
            payload = {}
        return e.code, payload


def status():
    code, st = api("GET", "/status", timeout=10)
    assert code == 200, f"/status -> {code}"
    return st


def wait_for(desc: str, cond, timeout: float = 60, interval: float = 0.25):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = status()
        try:
            if cond(last):
                log(f"OK: {desc}")
                return last
        except (KeyError, TypeError):
            pass
        time.sleep(interval)
    raise AssertionError(f"TIMEOUT: {desc}; last={json.dumps(last, ensure_ascii=False)[:800]}")


def svc(st, name):
    return st["services"][name]


log(f"=== 0) 初始状态：三进程就绪、组 normal；目标慢退出服务={SVC} slow={SLOW}s ===")
st = wait_for(
    "all three ready, group normal",
    lambda s: s["group"]["mode"] == "normal"
    and all(s["services"][n]["ready"] for n in ("collector-a", "collector-b", INDEP)),
    timeout=60,
)
old_token = svc(st, SVC)["token"]
a_starts0 = svc(st, SVC)["starts"]
c_starts0 = svc(st, INDEP)["starts"]
check("初始令牌存在", bool(old_token))

log(f"=== 1) 注入慢退出钩子（{SLOW}s）并停用 {SVC} ===")
code, body = api("POST", f"/services/{SVC}/test/slow-stop", {"seconds": SLOW})
check("慢退出钩子设置成功", code == 200 and body.get("slow_stop_seconds") == SLOW, f"code={code} body={body}")

t_dis = time.time()
code, body = api("POST", f"/services/{SVC}/disable")
check("停用接口 200 且立即受理", code == 200 and body.get("enabled") is False, f"code={code} body={body}")

# 退出未确认期间，/status 必须尽快显示 reaping + 未就绪；旧进程仍在运行。
reaping_seen = False
early_alive = False
deadline = time.time() + 3
while time.time() < deadline:
    st = status()
    a = svc(st, SVC)
    if a.get("reaping") and a.get("state") == "reaping" and a["ready"] is False:
        reaping_seen = True
        early_alive = a["running"] is True
        break
    time.sleep(0.15)
check("停用后 3s 内 /status 显示 reaping 且 ready=false", reaping_seen,
      f"delay={time.time() - t_dis:.2f}s")
check("reaping 期间旧实例进程仍存活（退出未确认）", early_alive)
check("停用响应本身带 reaping 字段", body.get("reaping") is True, f"body={body}")

log("=== 2) 旧令牌的迟到就绪必须被拒绝（409），组状态不受影响 ===")
code, body = api("POST", "/internal/ready", {"service": SVC, "token": old_token})
check("旧令牌迟到就绪 -> 409", code == 409, f"code={code} body={body}")
st = status()
check("回收期间组仍为 normal 且故障计数为 0（主动停止不计故障）",
      st["group"]["mode"] == "normal"
      and st["group"]["consecutive_not_ready_exits"] == 0,
      f"mode={st['group']['mode']} failures={st['group']['consecutive_not_ready_exits']}")
check("status 中该服务令牌已作废（null）", svc(st, SVC).get("token") is None)
check("同组同伴不受影响仍就绪", svc(st, SIBLING)["ready"] is True)

log("=== 3) 关键场景：带 wait_reap 的重新启用与 collector-c 崩溃重启并发 ===")
# 一个线程阻塞在 enable?wait_reap=true（等旧实例回收确认）；
# 主线程在其等待期间触发 collector-c 模拟崩溃并等待它自愈。
with ThreadPoolExecutor(max_workers=2) as pool:
    fut_en = pool.submit(api, "POST", f"/services/{SVC}/enable?wait_reap=true", None, 45)
    time.sleep(1.0)  # 确保 enable 请求已进入等待回收状态

    t_kill = time.time()
    code_k, body_k = api("POST", f"/services/{INDEP}/kill")
    kill_api_latency = time.time() - t_kill
    check("collector-c kill 接口 200", code_k == 200 and body_k.get("killed") is True,
          f"code={code_k} body={body_k}")
    check("慢回收占用期间 kill 接口不被阻塞（<3s 返回）", kill_api_latency < 3,
          f"latency={kill_api_latency:.2f}s")

    st_c = wait_for(
        "collector-c 崩溃后自动重启并就绪",
        lambda s: svc(s, INDEP)["running"]
        and svc(s, INDEP)["ready"]
        and svc(s, INDEP)["starts"] >= c_starts0 + 1,
        timeout=25,
    )
    c_recover = time.time() - t_kill
    a_at_c_ready = svc(st_c, SVC)
    check("collector-c 在 10s 内完成崩溃→重启→就绪", c_recover < 10,
          f"recover={c_recover:.1f}s")
    check("collector-c 恢复时 collector-a 仍在回收窗口内（并行完成）",
          a_at_c_ready.get("reaping") is True,
          f"a.state={a_at_c_ready.get('state')} reaping={a_at_c_ready.get('reaping')}")

    code_en, body_en = fut_en.result(timeout=50)

check("wait_reap 启用请求最终 200", code_en == 200, f"code={code_en} body={body_en}")
check("接口等到旧实例退出确认后答复 reap_confirmed=true",
      body_en.get("reap_confirmed") is True and body_en.get("reaping") is False,
      f"body={body_en}")

log("=== 4) 旧实例确认退出后，按最新启用指令拉起新实例（新令牌） ===")
st_a2 = wait_for(
    f"{SVC} 新实例启动并就绪",
    lambda s: svc(s, SVC)["running"] and svc(s, SVC)["ready"]
    and svc(s, SVC)["token"] not in (None, old_token),
    timeout=30,
)
new_token = svc(st_a2, SVC)["token"]
check("新实例令牌与旧令牌不同", bool(new_token) and new_token != old_token)
check("启动计数较脚本开始时增加 1 次", svc(st_a2, SVC)["starts"] >= a_starts0 + 1,
      f"before={a_starts0} after={svc(st_a2, SVC)['starts']}")
st = status()
check("组恢复/保持 normal，故障计数仍为 0",
      st["group"]["mode"] == "normal"
      and st["group"]["consecutive_not_ready_exits"] == 0)

log("=== 5) 第二种受理方式：立即 enable（不等待）→ 先受理并显示仍在回收 ===")
code, _ = api("POST", f"/services/{SVC}/test/slow-stop", {"seconds": 4})
check("第二次慢退出钩子设为 4s", code == 200)
token_cycle2 = svc(status(), SVC)["token"]
code, _ = api("POST", f"/services/{SVC}/disable")
check("第二次停用 200", code == 200)
wait_for(
    "第二次进入 reaping",
    lambda s: svc(s, SVC).get("reaping") and svc(s, SVC)["ready"] is False,
    timeout=5,
)
code, body = api("POST", "/internal/ready", {"service": SVC, "token": token_cycle2})
check("第二个周期的旧令牌迟到就绪同样 409", code == 409, f"code={code}")
t_en2 = time.time()
code, body = api("POST", f"/services/{SVC}/enable")  # 默认 wait_reap=false
enable_latency = time.time() - t_en2
check("立即受理的 enable 快速返回且显示 reaping=true",
      code == 200 and body.get("reaping") is True and body.get("reap_confirmed") is None,
      f"latency={enable_latency:.2f}s body={body}")
st = wait_for(
    "第二次重新启用后新实例就绪",
    lambda s: svc(s, SVC)["running"] and svc(s, SVC)["ready"]
    and svc(s, SVC)["token"] != token_cycle2,
    timeout=30,
)
check("先受理路径下新实例最终拉起并就绪", svc(st, SVC)["ready"] is True)

log("=== 6) 清理钩子并做终态检查 ===")
code, _ = api("POST", f"/services/{SVC}/test/slow-stop", {"seconds": 0})
check("慢退出钩子已清除", code == 200)
st = wait_for(
    "终态三进程全部就绪、组 normal、依赖健康",
    lambda s: s["group"]["mode"] == "normal"
    and all(s["services"][n]["ready"] for n in ("collector-a", "collector-b", INDEP))
    and s.get("dependency", {}).get("healthy") is True,
    timeout=30,
)
check("终态三进程全部就绪", all(svc(st, n)["ready"] for n in ("collector-a", "collector-b", INDEP)))
check("终态无 reaping 残留", all(not svc(st, n).get("reaping") for n in ("collector-a", "collector-b", INDEP)))

print()
if FAILURES:
    print(f"SLOW-EXIT RESULT: FAIL ({len(FAILURES)} 项, 总耗时 {time.time() - T0:.0f}s)")
    for f in FAILURES:
        print(f"  - {f}")
    sys.exit(1)
print(f"SLOW-EXIT RESULT: PASS (全部断言通过, 总耗时 {time.time() - T0:.0f}s)")
