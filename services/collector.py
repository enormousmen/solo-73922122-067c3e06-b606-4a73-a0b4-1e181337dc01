#!/usr/bin/env python3
"""采集进程（模拟）。

启动期：初始化后检查共享依赖，依赖不可用则"未就绪就退出"（exit 1）；
依赖可用则向监管器上报就绪（携带本次启动的令牌）。
运行期：周期性复查依赖，失联则退出（模拟依赖故障拖垮采集进程）。

停止/崩溃采用双通道：监管器先发 SIGTERM/SIGKILL；在信号受限的环境中，
子进程轮询控制文件自行退出（stop -> exit 0，die -> exit 1 模拟崩溃）。
仅用标准库，便于在任意 Python 环境运行。
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

NAME = os.environ.get("SERVICE_NAME", "collector")
TOKEN = os.environ.get("READY_TOKEN", "")
SUP = os.environ.get("SUPERVISOR_URL", "http://127.0.0.1:8000").rstrip("/")
DEP = os.environ.get("DEPENDENCY_URL", "http://127.0.0.1:9000").rstrip("/")
CONTROL_DIR = os.environ.get("CONTROL_DIR", "")
USE_DEP = os.environ.get("USE_SHARED_DEP", "1") == "1"
INIT_DELAY = float(os.environ.get("INIT_DELAY_SECONDS", "1.5"))
CHECK_TRIES = int(os.environ.get("DEP_CHECK_TRIES", "4"))
CHECK_INTERVAL = float(os.environ.get("DEP_CHECK_INTERVAL_SECONDS", "1.0"))
RECHECK = float(os.environ.get("DEP_RECHECK_SECONDS", "2.0"))


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [{NAME} pid={os.getpid()}] {msg}", flush=True)


def _control_path(kind: str) -> str:
    return os.path.join(CONTROL_DIR, f"{NAME}.{kind}.{TOKEN}")


def check_control() -> None:
    """协作式停止/崩溃：发现本实例令牌对应的控制文件即退出。"""
    if not CONTROL_DIR:
        return
    if os.path.exists(_control_path("die")):
        log("control: DIE -> simulated crash (exit 1)")
        sys.exit(1)
    if os.path.exists(_control_path("stop")):
        log("control: STOP -> graceful exit")
        sys.exit(0)


def sleep_interruptible(seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while True:
        check_control()
        remain = deadline - time.monotonic()
        if remain <= 0:
            return
        time.sleep(min(0.25, remain))


def dep_healthy() -> bool:
    if not USE_DEP:
        return True
    try:
        with urllib.request.urlopen(DEP + "/health", timeout=2) as r:
            return r.status == 200
    except Exception:
        return False


def report_ready():
    data = json.dumps({"service": NAME, "token": TOKEN}).encode()
    req = urllib.request.Request(
        SUP + "/internal/ready", data=data,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=3) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return None


def main() -> None:
    log(f"starting (init {INIT_DELAY}s, shared_dep={USE_DEP})")
    sleep_interruptible(INIT_DELAY)

    for i in range(CHECK_TRIES):
        check_control()
        if dep_healthy():
            break
        log(f"dependency not ready (attempt {i + 1}/{CHECK_TRIES})")
        sleep_interruptible(CHECK_INTERVAL)
    else:
        log("dependency unhealthy -> exit NOT READY")
        sys.exit(1)

    code = report_ready()
    log(f"ready reported, supervisor -> {code}")

    while True:
        sleep_interruptible(RECHECK)
        if not dep_healthy():
            log("dependency lost at runtime -> exit")
            sys.exit(1)


if __name__ == "__main__":
    main()
