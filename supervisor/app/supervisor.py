"""进程监管核心。

监管三个本地子进程：
  - collector-a / collector-b：共享依赖组（shared），依赖故障时会反复重启，
    合计连续 3 次"未就绪就退出"后整组暂停自动重启（冷却）；
    冷却结束后只试启动组内一个启用的服务，真正就绪才放行同组其余服务，
    试启动失败则重新冷却；试启动途中被停用的服务会被回收，其迟到的就绪
    信号（旧令牌）不能放行同组，下一次改试另一个服务。
  - collector-c：独立服务，照常重启，不参与组逻辑。

回收并发模型（本次修复要点）：
  停用/状态切换只"发起"回收——写令牌寻址的控制文件、发 SIGTERM、并启动
  一个非阻塞的回收看守任务（宽限后升级 SIGKILL）。停止流程不再在全局锁内
  ``await proc.wait()``；reconcile 每 0.5s 一拍继续轮询所有进程的
  returncode 并收割。因此某个服务（例如慢退出的 collector-a）长时间未确认
  退出时，全局锁不会被长时间占用，collector-c 的崩溃模拟、收割与自动重启都
  能并行完成。旧实例退出未确认期间，服务标记为 ``reaping`` 且
  ``ready=False``；令牌在发起回收时即作废（控制文件已先按旧令牌落盘），
  迟到的就绪回报一律 409。只有 ``_on_exit`` 确认进程真正退出后才清空
  ``proc``，并按*最新*启停指令决定是否拉起新实例。故障计数/试启动规则
  与原先完全一致。
"""
from __future__ import annotations

import asyncio
import glob
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass

log = logging.getLogger("supervisor")

# ---- 可调参数（环境变量）----
COOLDOWN_SECONDS = float(os.getenv("COOLDOWN_SECONDS", "15"))
RESTART_DELAY = float(os.getenv("RESTART_DELAY_SECONDS", "1"))
TRIAL_TIMEOUT = float(os.getenv("TRIAL_TIMEOUT_SECONDS", "20"))
FAIL_THRESHOLD = int(os.getenv("FAIL_THRESHOLD", "3"))
STOP_GRACE = float(os.getenv("STOP_GRACE_SECONDS", "3"))
KILL_GRACE = float(os.getenv("KILL_GRACE_SECONDS", "2"))
# enable?wait_reap=true 时，接口等待旧实例退出确认的最长时间；超时则先受理
REAP_CONFIRM_TIMEOUT = float(os.getenv("REAP_CONFIRM_TIMEOUT_SECONDS", "30"))

DEPENDENCY_URL = os.getenv("DEPENDENCY_URL", "http://127.0.0.1:9000").rstrip("/")
SUPERVISOR_SELF_URL = os.getenv("SUPERVISOR_SELF_URL", "http://127.0.0.1:8000").rstrip("/")
COLLECTOR_PATH = os.getenv("COLLECTOR_PATH", "/app/services/collector.py")
LOG_DIR = os.getenv("LOG_DIR", "/app/logs")
# 控制文件目录：停止/崩溃指令的协作通道。
# 正常环境以 SIGTERM/SIGKILL 为主；在信号受限的环境（如 seccomp 拦截 kill
# 系统调用的沙箱、容器内 UID 不一致）中，子进程通过轮询控制文件自行退出。
CONTROL_DIR = os.getenv("CONTROL_DIR", os.path.join(LOG_DIR, "control"))

GROUP_SHARED = "shared"
GROUP_MEMBERS = ("collector-a", "collector-b")


@dataclass
class Service:
    name: str
    group: str | None
    enabled: bool = True
    proc: asyncio.subprocess.Process | None = None
    token: str | None = None           # 当前运行实例的就绪令牌（每次启动重新签发）
    ready: bool = False
    starts: int = 0                    # 累计启动次数
    last_exit_code: int | None = None
    last_exit_at: float | None = None  # wall clock
    started_at: float | None = None    # monotonic
    next_start_at: float = 0.0         # monotonic，重启退避
    stop_requested: bool = False       # 主动停止标记（不计入故障统计）
    logfile: object | None = None
    # 回收状态：停止已发起、但旧进程退出尚未确认。reaping=True 期间
    # /status 显示"旧实例仍在回收且未就绪"，旧令牌的就绪回报被拒绝。
    reaping: bool = False
    reap_reason: str = ""
    reap_task: asyncio.Task | None = None     # 非阻塞的 SIGKILL 升级看守
    reaped_event: asyncio.Event | None = None  # 退出被收割后 set（供等待型 enable）


@dataclass
class Group:
    mode: str = "normal"               # normal | cooldown | trial
    consecutive_failures: int = 0      # 组内合计连续"未就绪就退出"次数
    cooldown_until: float = 0.0        # monotonic
    cooldown_count: int = 0
    cooldown_reason: str = ""
    trial_service: str | None = None
    trial_token: str | None = None
    trial_started_at: float | None = None
    last_trial_service: str | None = None
    note: str = ""


class Supervisor:
    def __init__(self) -> None:
        self.services: dict[str, Service] = {
            "collector-a": Service("collector-a", GROUP_SHARED),
            "collector-b": Service("collector-b", GROUP_SHARED),
            "collector-c": Service("collector-c", None),
        }
        self.group = Group()
        self.lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        self._stopping = False

    # ---------- 生命周期 ----------
    def start(self) -> None:
        os.makedirs(LOG_DIR, exist_ok=True)
        os.makedirs(CONTROL_DIR, exist_ok=True)
        self._task = asyncio.create_task(self._loop())
        log.info("supervisor loop started")

    async def shutdown(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
        watchers: list[asyncio.Task] = []
        async with self.lock:
            for svc in self.services.values():
                if (
                    svc.proc is not None
                    and svc.proc.returncode is None
                    and not svc.reaping
                ):
                    await self._initiate_stop(svc, "shutdown")
                if svc.reap_task is not None:
                    watchers.append(svc.reap_task)
        # 并发等待回收看守完成升级流程；正常情况下子进程 0.25s 内自行退出。
        if watchers:
            await asyncio.wait(watchers, timeout=STOP_GRACE + KILL_GRACE + 1.0)

    async def _loop(self) -> None:
        while not self._stopping:
            try:
                async with self.lock:
                    await self._reconcile()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("reconcile error")
            await asyncio.sleep(0.5)

    # ---------- 核心状态机 ----------
    async def _reconcile(self) -> None:
        now = time.monotonic()
        g = self.group

        # 1) 收割已退出的子进程（纯非阻塞轮询；状态迁移的唯一入口）
        for svc in self.services.values():
            p = svc.proc
            if p is not None and p.returncode is not None:
                self._on_exit(svc, p.returncode, now)

        # 2) 组状态迁移
        if g.mode == "cooldown" and now >= g.cooldown_until:
            pick = self._pick_trial()
            if pick is not None:
                g.mode = "trial"
                g.trial_service = pick.name
                g.trial_started_at = now
                g.last_trial_service = pick.name
                g.note = f"trial-start {pick.name}"
                log.warning("cooldown over, trial start: %s", pick.name)
            # 组内无启用服务：留在冷却态，等待值班员启用
        elif (
            g.mode == "trial"
            and g.trial_started_at is not None
            and now - g.trial_started_at > TRIAL_TIMEOUT
        ):
            log.warning("trial timeout: %s", g.trial_service)
            self._enter_cooldown(now, "trial-timeout")

        # 3) 按期望状态启停
        for svc in self.services.values():
            desired = self._desired(svc)
            alive = svc.proc is not None and svc.proc.returncode is None
            if desired and svc.proc is None and now >= svc.next_start_at:
                await self._start_svc(svc, now)
            elif not desired and alive and not svc.reaping:
                # 只发起回收（非阻塞）；已在回收中的实例交给轮询收割，
                # 绝不在此等待退出，避免慢退出拖垮整拍 reconcile 与全局锁。
                await self._initiate_stop(svc, "state-change")

        # 4) 试启动令牌与进程实际运行令牌对齐
        if g.mode == "trial" and g.trial_service:
            g.trial_token = self.services[g.trial_service].token

    def _desired(self, svc: Service) -> bool:
        if not svc.enabled:
            return False
        if svc.group is None:
            return True                       # 独立服务：照常运行/重启
        g = self.group
        if g.mode == "normal":
            return True
        if g.mode == "trial":
            return svc.name == g.trial_service  # 试启动期：只放行试启动服务
        return False                            # 冷却期：全组暂停

    def _on_exit(self, svc: Service, rc: int, now: float) -> None:
        was_ready = svc.ready
        intentional = svc.stop_requested
        svc.proc = None
        svc.ready = False
        svc.stop_requested = False
        svc.token = None                      # 退出即作废旧令牌 → 迟到就绪被拒
        svc.last_exit_code = rc
        svc.last_exit_at = time.time()
        svc.next_start_at = now + RESTART_DELAY
        svc.reaping = False                   # 退出已确认 → 回收结束
        svc.reap_reason = ""
        if svc.reap_task is not None and not svc.reap_task.done():
            svc.reap_task.cancel()
        svc.reap_task = None
        if svc.reaped_event is not None:
            svc.reaped_event.set()            # 唤醒 wait_reap 的启用请求
        if svc.logfile is not None:
            try:
                svc.logfile.close()
            except Exception:
                pass
            svc.logfile = None
        log.warning(
            "%s exited rc=%s was_ready=%s intentional=%s",
            svc.name, rc, was_ready, intentional,
        )

        g = self.group
        if svc.group != GROUP_SHARED or intentional:
            return
        if g.mode == "trial" and g.trial_service == svc.name:
            # 试启动失败 → 重新冷却
            self._enter_cooldown(now, f"trial-exit rc={rc}")
        elif g.mode == "normal" and not was_ready:
            # 组内合计连续"未就绪就退出"
            g.consecutive_failures += 1
            log.warning(
                "shared group consecutive not-ready exits: %d/%d",
                g.consecutive_failures, FAIL_THRESHOLD,
            )
            if g.consecutive_failures >= FAIL_THRESHOLD:
                self._enter_cooldown(now, "threshold-reached")
        # cooldown 中的退出（残余进程）不计数

    def _enter_cooldown(self, now: float, reason: str) -> None:
        g = self.group
        g.mode = "cooldown"
        g.cooldown_until = now + COOLDOWN_SECONDS
        g.cooldown_count += 1
        g.cooldown_reason = reason
        g.trial_service = None
        g.trial_token = None
        g.trial_started_at = None
        g.note = f"cooldown: {reason}"
        log.warning("shared group -> cooldown (%s) for %ss", reason, COOLDOWN_SECONDS)

    def _pick_trial(self) -> Service | None:
        """在启用的组内服务中选一个试启动；有备选时避开上次试过的。"""
        names = sorted(
            n for n, s in self.services.items()
            if s.group == GROUP_SHARED and s.enabled
        )
        if not names:
            return None
        last = self.group.last_trial_service
        if last in names and len(names) > 1:
            names.remove(last)
        return self.services[names[0]]

    async def _start_svc(self, svc: Service, now: float) -> None:
        svc.next_start_at = now + RESTART_DELAY  # 防止启动失败时空转
        token = uuid.uuid4().hex
        self._clean_control(svc)
        env = dict(os.environ)
        # 测试钩子：允许按服务注入慢退出时长（SLOW_STOP_COLLECTOR_A_SECONDS 等），
        # 映射为子进程读取的 SLOW_STOP_SECONDS；缺省 0（立即优雅退出）。
        slow_key = f"SLOW_STOP_{svc.name.upper().replace('-', '_')}_SECONDS"
        slow_stop = os.getenv(slow_key, os.getenv("SLOW_STOP_SECONDS", "0"))
        env.update({
            "SERVICE_NAME": svc.name,
            "READY_TOKEN": token,
            "SUPERVISOR_URL": SUPERVISOR_SELF_URL,
            "DEPENDENCY_URL": DEPENDENCY_URL,
            "CONTROL_DIR": CONTROL_DIR,
            "USE_SHARED_DEP": "1" if svc.group == GROUP_SHARED else "0",
            "SLOW_STOP_SECONDS": str(slow_stop),
        })
        lf = open(os.path.join(LOG_DIR, f"{svc.name}.log"), "ab", buffering=0)
        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-I", COLLECTOR_PATH,
                env=env, stdout=lf, stderr=asyncio.subprocess.STDOUT,
                cwd=LOG_DIR,
            )
        except Exception:
            lf.close()
            log.exception("failed to spawn %s", svc.name)
            return
        svc.proc = proc
        svc.token = token
        svc.ready = False
        svc.stop_requested = False
        svc.reaping = False
        svc.reap_reason = ""
        svc.reaped_event = None
        svc.started_at = now
        svc.starts += 1
        svc.logfile = lf
        log.warning("%s started pid=%s (start #%d)", svc.name, proc.pid, svc.starts)

    async def _initiate_stop(self, svc: Service, reason: str) -> None:
        """发起一次停止回收（非阻塞）。

        顺序很关键：先用*当前*令牌写令牌寻址的停止文件（子进程按自己启动时
        的令牌轮询该路径），然后立即作废内存令牌——此后任何携带旧令牌的就绪
        回报都被拒绝。真正的退出等待/ SIGKILL 升级放在独立看守任务里，
        reconcile 与 API 锁都不会被慢退出占用。
        """
        proc = svc.proc
        if proc is None:
            svc.reaping = False
            return
        if proc.returncode is not None:
            return  # 已退出，由 reconcile 步骤 1 收割
        if svc.reaping:
            return  # 回收已在进行，不重复发起
        svc.stop_requested = True
        svc.reaping = True
        svc.reap_reason = reason
        svc.ready = False
        token = svc.token
        log.warning("stopping %s (%s)", svc.name, reason)
        if token:
            self._write_control(svc, "stop", token)
        svc.token = None
        # 双通道停止：控制文件（协作式，始终可用）+ SIGTERM/SIGKILL
        try:
            proc.terminate()
        except (PermissionError, ProcessLookupError) as exc:
            log.info("terminate %s unavailable (%s); stop file will do", svc.name, exc)
        svc.reaped_event = asyncio.Event()
        svc.reap_task = asyncio.create_task(self._reap_watch(svc, proc, reason))

    async def _reap_watch(self, svc: Service, proc: asyncio.subprocess.Process,
                          reason: str) -> None:
        """回收看守：宽限内等退出；超时升级 SIGKILL；再等一个短宽限。

        本任务只负责信号升级，不修改 Service 状态——退出的状态迁移统一由
        reconcile 的 ``_on_exit`` 完成，保证所有状态变更路径一致。
        """
        try:
            try:
                await asyncio.wait_for(proc.wait(), timeout=STOP_GRACE)
                return  # 进程已退出，reconcile 很快收割
            except asyncio.TimeoutError:
                pass
            if proc.returncode is not None:
                return
            log.warning(
                "stop grace %.0fs elapsed for %s pid=%s (%s); sending SIGKILL",
                STOP_GRACE, svc.name, proc.pid, reason,
            )
            try:
                proc.kill()
            except (PermissionError, ProcessLookupError) as exc:
                log.info(
                    "SIGKILL %s unavailable (%s); control-file/cooperative path remains",
                    svc.name, exc,
                )
            try:
                await asyncio.wait_for(proc.wait(), timeout=KILL_GRACE)
            except asyncio.TimeoutError:
                log.error(
                    "exit unconfirmed for %s pid=%s after escalation; "
                    "reconcile keeps polling (reason=%s)",
                    svc.name, proc.pid, reason,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("reap watch error for %s", svc.name)

    def _write_control(self, svc: Service, kind: str, token: str | None = None) -> None:
        if token is None:
            token = svc.token
        if not token:
            return
        try:
            path = os.path.join(CONTROL_DIR, f"{svc.name}.{kind}.{token}")
            with open(path, "w") as f:
                f.write(str(time.time()))
        except OSError:
            log.exception("cannot write control file for %s", svc.name)

    def _clean_control(self, svc: Service) -> None:
        for kind in ("stop", "die"):
            for path in glob.glob(os.path.join(CONTROL_DIR, f"{svc.name}.{kind}.*")):
                try:
                    os.unlink(path)
                except OSError:
                    pass

    # ---------- 对外操作（API 调用，均持锁） ----------
    async def report_ready(self, name: str, token: str) -> tuple[int, dict]:
        async with self.lock:
            svc = self.services.get(name)
            if svc is None:
                return 404, {"detail": "unknown service"}
            # 令牌校验：旧实例/回收中实例/迟到就绪一律拒绝
            if svc.proc is None or svc.token is None or svc.token != token:
                log.warning("STALE ready from %s ignored", name)
                return 409, {"detail": "stale or unknown token", "group_released": False}
            svc.ready = True
            released = False
            g = self.group
            if svc.group == GROUP_SHARED:
                if g.mode == "trial" and g.trial_service == name and g.trial_token == token:
                    # 试启动服务真正就绪 → 放行同组
                    g.mode = "normal"
                    g.consecutive_failures = 0
                    g.trial_service = None
                    g.trial_token = None
                    g.trial_started_at = None
                    g.note = f"released by {name}"
                    released = True
                    log.warning("trial ready from %s -> group released", name)
                elif g.mode == "normal":
                    g.consecutive_failures = 0
                # cooldown 中收到的就绪（残余进程）不影响组状态
            return 200, {"detail": "ok", "group_released": released}

    async def set_enabled(
        self, name: str, enabled: bool, wait_reap: bool = False
    ) -> dict:
        """更新启停指令。

        - 立即把最新指令写入 ``svc.enabled``；
        - 停用且进程在跑时立即发起非阻塞回收，并把服务置为 reaping；
        - 启用时若旧实例仍在回收：默认"先受理"，响应带 ``reaping=true``，
          新实例只会在旧进程退出确认后由 reconcile 按最新指令拉起；
          ``wait_reap=True`` 时在锁外等待回收确认（有超时），再答复。
        """
        async with self.lock:
            svc = self.services.get(name)
            if svc is None:
                raise KeyError(name)
            svc.enabled = enabled
            aborted = False
            g = self.group
            if (
                not enabled
                and svc.group == GROUP_SHARED
                and g.mode == "trial"
                and g.trial_service == name
            ):
                # 试启动途中被停用：按既有规则作废本次试启动、重新冷却；
                # _initiate_stop 会先送达令牌寻址的回收文件再作废旧令牌，
                # 迟到就绪无效；last_trial_service 已记录，下次改选另一服务。
                self._enter_cooldown(time.monotonic(), f"trial-aborted:{name}-disabled")
                aborted = True
            if (
                not enabled
                and svc.proc is not None
                and svc.proc.returncode is None
                and not svc.reaping
            ):
                await self._initiate_stop(
                    svc, "trial-abort-disabled" if aborted else "disable"
                )
            wait_event = None
            if enabled and wait_reap and svc.reaping and svc.reaped_event is not None:
                wait_event = svc.reaped_event
            response = {
                "service": name,
                "enabled": enabled,
                "trial_aborted": aborted,
                "reaping": svc.reaping,
                "wait_reap": wait_reap,
                "reap_confirmed": None,
            }
        if wait_event is not None:
            # 等待期间不持锁：/status、/kill 等接口与 reconcile 照常推进
            try:
                await asyncio.wait_for(wait_event.wait(), timeout=REAP_CONFIRM_TIMEOUT)
                response["reap_confirmed"] = True
                response["reaping"] = False
            except asyncio.TimeoutError:
                response["reap_confirmed"] = False
                response["reaping"] = True
                response["note"] = (
                    "old instance exit not confirmed within timeout; instruction "
                    "accepted; a new instance starts only after reaping is confirmed"
                )
        return response

    async def set_slow_stop(self, name: str, seconds: float) -> dict:
        """测试辅助：设置/清除某服务的慢退出标记。

        子进程每 0.25s 轮询控制目录，发现 ``<name>.slowstop`` 后，在停止
        （控制文件或 SIGTERM）时按标记中的秒数延迟退出，用于复现
        "进程迟迟不退出"。标记为 0 或删除即恢复即时退出。
        """
        async with self.lock:
            svc = self.services.get(name)
            if svc is None:
                raise KeyError(name)
            os.makedirs(CONTROL_DIR, exist_ok=True)
            path = os.path.join(CONTROL_DIR, f"{name}.slowstop")
            seconds = max(0.0, float(seconds))
            if seconds > 0:
                with open(path, "w") as f:
                    f.write(f"{seconds:g}\n")
            else:
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
                except OSError:
                    log.exception("cannot remove slow-stop marker for %s", name)
            log.warning("slow-stop hook for %s -> %ss (%s)", name, seconds, path)
            return {"service": name, "slow_stop_seconds": seconds, "marker": path}

    async def kill(self, name: str) -> bool:
        """测试辅助：模拟进程崩溃（SIGKILL；信号受限时由 die 控制文件实现）。"""
        async with self.lock:
            svc = self.services.get(name)
            if svc is None:
                raise KeyError(name)
            if svc.proc is None or svc.proc.returncode is not None:
                return False
            self._write_control(svc, "die")
            try:
                svc.proc.kill()
            except (PermissionError, ProcessLookupError):
                pass
            return True

    def snapshot(self) -> dict:
        now_m = time.monotonic()
        g = self.group
        svcs = {}
        for name, svc in self.services.items():
            alive = svc.proc is not None and svc.proc.returncode is None
            if svc.reaping:
                state = "reaping"       # 旧实例停止指令已送达，退出未确认
            elif alive:
                state = "running"
            else:
                state = "stopped"
            svcs[name] = {
                "group": svc.group or "independent",
                "enabled": svc.enabled,
                "state": state,
                "running": alive,
                "reaping": svc.reaping,
                "reap_reason": svc.reap_reason or None,
                "stopping": alive and svc.stop_requested,
                "pid": svc.proc.pid if alive else None,
                "ready": svc.ready,
                "starts": svc.starts,
                "last_exit_code": svc.last_exit_code,
                "last_exit_at": svc.last_exit_at,
                "uptime_seconds": (
                    round(now_m - svc.started_at, 1) if alive and svc.started_at else None
                ),
                # 演示/测试用途（验证迟到就绪），生产环境不应暴露令牌
                "token": svc.token,
            }
        return {
            "now": time.time(),
            "params": {
                "cooldown_seconds": COOLDOWN_SECONDS,
                "trial_timeout_seconds": TRIAL_TIMEOUT,
                "restart_delay_seconds": RESTART_DELAY,
                "fail_threshold": FAIL_THRESHOLD,
                "stop_grace_seconds": STOP_GRACE,
                "kill_grace_seconds": KILL_GRACE,
                "reap_confirm_timeout_seconds": REAP_CONFIRM_TIMEOUT,
            },
            "group": {
                "name": GROUP_SHARED,
                "members": list(GROUP_MEMBERS),
                "mode": g.mode,
                "consecutive_not_ready_exits": g.consecutive_failures,
                "fail_threshold": FAIL_THRESHOLD,
                "cooldown": {
                    "active": g.mode == "cooldown",
                    "remaining_seconds": (
                        round(max(0.0, g.cooldown_until - now_m), 1)
                        if g.mode == "cooldown" else 0.0
                    ),
                    "count": g.cooldown_count,
                    "reason": g.cooldown_reason,
                },
                "trial": {
                    "active": g.mode == "trial",
                    "service": g.trial_service if g.mode == "trial" else None,
                    "elapsed_seconds": (
                        round(now_m - g.trial_started_at, 1)
                        if g.mode == "trial" and g.trial_started_at else None
                    ),
                    "token": g.trial_token if g.mode == "trial" else None,
                },
                "note": g.note,
            },
            "services": svcs,
        }
