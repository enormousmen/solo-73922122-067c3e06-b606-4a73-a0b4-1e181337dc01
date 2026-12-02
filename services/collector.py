#!/usr/bin/env python3
"""采集进程（模拟）。

启动期：初始化后检查共享依赖，依赖不可用则"未就绪就退出"（exit 1）；
依赖可用则向监管器上报就绪（携带本次启动的令牌）。
运行期：周期性复查依赖，失联则退出（模拟依赖故障拖垮采集进程）。

停止/崩溃采用双通道：监管器先发 SIGTERM/SIGKILL；在信号受限的环境中，
子进程轮询控制文件自行退出（stop -> exit 0，die -> exit 1 模拟崩溃）。
仅用标准库，便于在任意 Python 环境运行。

慢退出测试钩子（复现"停用后进程迟迟不退出"）：
  - 环境变量 SLOW_STOP_SECONDS=N：收到停止指令后延迟 N 秒才退出；
  - 控制目录下的 <NAME>.slowstop 标记文件（内容为秒数）可在运行期动态
    设置/清除，优先级高于环境变量；监管器的
    POST /services/{name}/test/slow-stop 写该标记。
  - SIGTERM/SIGINT 被显式捕获并转入同一条协作式慢退出路径，因此在信号
    可用的 Docker 环境里慢退出也不会被默认信号处置立即终止（监管器仍有
    STOP_GRACE 宽限后 SIGKILL 的既有升级规则）。
"""
import json
import os
import signal
import sys
import threading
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
SLOW_STOP = float(os.environ.get("SLOW_STOP_SECONDS", "0"))

# SIGTERM/SIGINT 只置位，由主循环每 0.25s 的 check_control 统一处理，
# 避免在任意字节码位置直接退出导致日志/状态混乱。
_term_event = threading.Event()


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [{NAME} pid={os.getpid()}] {msg}", flush=True)


def _control_path(kind: str) -> str:
    return os.path.join(CONTROL_DIR, f"{NAME}.{kind}.{TOKEN}")


def _slow_delay() -> float:
    """慢退出秒数：运行期标记文件优先，其次启动环境变量。"""
    if CONTROL_DIR:
        marker = os.path.join(CONTROL_DIR, f"{NAME}.slowstop")
        try:
            with open(marker, "r") as f:
                return max(0.0, float(f.read().strip()))
        except (OSError, ValueError):
            pass
    return SLOW_STOP


def _graceful_exit(reason: str) -> None:
    delay = _slow_delay()
    if delay > 0:
        log(f"{reason}: slow-exit hook armed, lingering {delay:.1f}s "
            f"(simulating a process that refuses to exit promptly)")
        # 阻塞等待以模拟迟迟不退出；期间不再轮询其他通道。SIGKILL 仍可强杀。
        time.sleep(delay)
    else:
        log(f"{reason}: graceful exit")
    sys.exit(0)


def check_control() -> None:
    """协作式停止/崩溃：发现本实例令牌对应的控制文件或终止信号即退出。"""
    if CONTROL_DIR:
        if os.path.exists(_control_path("die")):
            log("control: DIE -> simulated crash (exit 1)")
            sys.exit(1)
        if os.path.exists(_control_path("stop")):
            _graceful_exit("control: STOP")
    if _term_event.is_set():
        _graceful_exit("signal")


def install_signal_handlers() -> None:
    def _handler(signum, _frame):
        log(f"signal {signum} received -> cooperative stop requested")
        _term_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):
            # 非主线程或平台不支持时忽略；控制文件通道仍然可用。
            pass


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
    install_signal_handlers()
    log(f"starting (init {INIT_DELAY}s, shared_dep={USE_DEP}, slow_stop_env={SLOW_STOP})")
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
