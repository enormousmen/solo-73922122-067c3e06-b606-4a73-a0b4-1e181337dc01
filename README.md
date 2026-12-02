# collector-supervisor：共享依赖故障下的采集进程监管

用 FastAPI 监管三个本地 Python 子进程。`collector-a` / `collector-b` 组成
**shared 组**，共用同一个可模拟故障的依赖；`collector-c` 是独立服务。
依赖故障导致组内进程反复重启时，监管器会暂停该组的自动重启（冷却），
冷却后用"试启动"方式探测恢复，避免重启风暴拖慢恢复。

## 目录结构

```
├── docker-compose.yml                  # 一键启动（dependency + supervisor）
├── docker-compose.slow-test.yml        # 慢退出复现叠加层（collector-a 延迟 12s 退出）
├── supervisor/                 # 监管器（FastAPI）
│   ├── app/main.py             #   HTTP 接口
│   ├── app/supervisor.py       #   进程监管核心（状态机 + 非阻塞回收）
│   ├── requirements.txt
│   └── Dockerfile
├── dependency/                 # 共享依赖模拟服务（可切换健康/故障）
│   ├── app.py
│   ├── requirements.txt
│   └── Dockerfile
├── services/
│   └── collector.py            # 采集进程（三个实例共用，纯标准库；含慢退出钩子）
└── scripts/
    ├── smoke_test.py           # 端到端冒烟测试（故障恢复 + 中途停用，18 项断言）
    └── slow_exit_test.py       # 慢退出回归（回收并发 + 重新启用，27 项断言）
```

## 实现说明

### 角色

- **监管器**（`supervisor`，端口 8000）：asyncio  reconcile 循环（0.5s
  一拍）负责拉起/停止子进程、收割退出、推进组状态机；所有状态变更都
  在同一把异步锁内完成，接口请求与 reconcile 不会互相踩状态。**停止
  流程只"发起"回收（写控制文件 + 发信号 + 启动非阻塞看守任务），不在
  锁内等待进程退出**，因此单个慢退出实例不会阻塞其他服务的收割/重启
  或任何 API。
- **采集进程**（`services/collector.py`）：启动时初始化 ~1.5s，然后检查
  共享依赖，依赖不可用就"未就绪退出"（exit 1）；可用则携带本次启动的
  **就绪令牌**回调 `/internal/ready`。运行期每 2s 复查依赖，失联即退出
  （模拟依赖故障拖垮采集进程）。`collector-c` 不依赖共享依赖。
- **依赖模拟服务**（`dependency`，端口 9000）：`/health` 按开关返回
  200/503，`/admin/fail`、`/admin/recover` 拨动开关。

### 组状态机（shared 组）

```
                 合计连续3次"未就绪就退出"
   normal  ───────────────────────────────►  cooldown
     ▲                                        │ 冷却到期（15s）
     │ 试启动服务真正就绪（令牌匹配）            ▼
     └──────────────────────────────────   trial（只试启动一个启用的服务）
       放行同组其他服务                         │ 试启动失败/超时/被停用
                    ◄─────────────────────────┘
                          重新冷却
```

- **计数**：组内两服务**合计**连续"未就绪就退出"达到 3 次（
  `FAIL_THRESHOLD`）即进入冷却，冷却期间全组停止、不再自动重启。
  已就绪进程之后的崩溃不计入；任何就绪事件清零计数。
- **试启动**：冷却到期后只拉起组内**一个启用的**服务。它真正上报就绪
  才放行同组其余服务；失败（退出/超时 20s）则重新冷却。
- **中途停用**：值班员在试启动途中停用该服务时，监管器立即作废本次
  就绪令牌、回收进程并重新冷却。**迟到的就绪信号**（旧令牌）会被
  `/internal/ready` 以 409 拒绝，不能放行同组。下次试启动自动改选
  另一个服务（`last_trial_service` 回避机制）。
- **就绪令牌**：每次启动签发新 UUID 令牌，随环境变量传给子进程；回调
  必须携带当前令牌才有效。发起停止回收时令牌即作废（控制文件已先按旧
  令牌落盘），进程退出或试启动被中止时同样作废。
- **独立服务**：`collector-c` 不参与组逻辑，崩溃后照常延迟 1s 重启，
  组冷却期间也不受影响；慢退出的 `collector-a` 回收期间同样不受影响
  （回收不再占用全局锁）。

### 慢退出与回收并发（修复点）

旧实现里，reconcile 在全局锁内直接 `await proc.wait(timeout=STOP_GRACE)`
等待被停进程退出（宽限 3s + SIGKILL 后再等 1s）。当 `collector-a`
"迟迟不退出"时，锁被连续占用数个 4s 周期：`POST /services/collector-c/kill`
排队、reconcile 不能收割 c 的崩溃也不能重启它；且旧实例令牌在退出收割
前一直有效、`ready` 仍为 `true`，迟到就绪可能被接受。

修复后的回收模型：

1. **发起即返回**：停用（API 或 reconcile）调用 `_initiate_stop()`——
   先按当前令牌写 `<name>.stop.<token>` 控制文件，**随即作废内存令牌**
   （控制文件已按旧令牌落盘，子进程凭自身令牌仍能命中），再发
   SIGTERM，并创建 `_reap_watch` 看守任务负责宽限后 SIGKILL 升级。
   全程不等待退出、不持有锁等待。
2. **统一收割**：reconcile 每拍非阻塞轮询所有 `proc.returncode`，
   退出确认后由唯一入口 `_on_exit()` 做状态迁移（计数/冷却/试启动规则
   不变），并把服务 `reaping` 置回 `false`、唤醒回收确认事件。
3. **退出未确认的对外契约**：`/status` 中该服务
   `"state": "reaping"`、`"reaping": true`、`"running": true`（旧进程
   还在）、`"ready": false`、`"token": null`、`"reap_reason": "disable"`
   ；用旧令牌补发 `/internal/ready` 一律 **409**。
4. **重新启用的两种答复方式**：
   - 默认 `POST /services/{name}/enable`：立即受理，响应带
     `"reaping": true`（先受理，状态看 `/status`）；
   - `POST /services/{name}/enable?wait_reap=true`：接口在**锁外**等待
     旧实例退出确认（上限 `REAP_CONFIRM_TIMEOUT_SECONDS`，默认 30s），
     成功返回 `"reap_confirmed": true`；超时则返回 `reap_confirmed=false`
     并提示仍在回收。
5. **最新指令优先**：`svc.enabled` 每拍按最新值参与 `_desired()`，而
   拉起新实例的前提是 `svc.proc is None`（旧进程退出已确认）。因此
   回收窗口内 disable→enable→disable 后，旧进程退出不会拉起任何新实例；
   反过来 disable→enable 后，新实例也只会在旧进程确认退出 + 重启退避后
   启动，并签发新令牌。

慢退出的两种复现手段：

- API 钩子（默认 `docker compose up --build` 即可用，回归脚本会自动做）：
  `curl -X POST localhost:8000/services/collector-a/test/slow-stop -d '{"seconds":12}'`
  （写 `<CONTROL_DIR>/collector-a.slowstop` 标记，collector 停止时读取；
  `{"seconds":0}` 清除）。基础 compose 已把 `STOP_GRACE_SECONDS` 调到
  15s，保证信号可用的 Docker 环境里 12s 慢窗口不会被 3s 默认宽限后的
  SIGKILL 提前截断；本沙箱 kill 系统调用被 seccomp 拦截，走控制文件
  路径，窗口同样完整。
- 叠加层（不依赖运行期钩子、改用环境变量注入）：
  `docker compose -f docker-compose.yml -f docker-compose.slow-test.yml up --build`
  （`SLOW_STOP_COLLECTOR_A_SECONDS=12` 仅作用于 collector-a，
  `STOP_GRACE_SECONDS=20` 进一步放宽）。

### 停止/崩溃的双通道

正常环境用 SIGTERM（3s 宽限后 SIGKILL）停止子进程；同时为每个运行
实例写一份按令牌寻址的**控制文件**（`<name>.stop.<token>` /
`<name>.die.<token>`），子进程每 0.25s 轮询、发现即自行退出。这样在
信号受限的环境（seccomp 拦截 kill 的沙箱、容器内 UID 不一致）也能
可靠回收；`/services/{name}/kill` 的崩溃模拟同理（die 文件 → exit 1）。
令牌寻址保证旧文件不会影响下一次启动（启动前清理本服务旧文件）。

### 主要参数（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `COOLDOWN_SECONDS` | 15 | 冷却时长 |
| `FAIL_THRESHOLD` | 3 | 触发冷却的合计连续未就绪退出次数 |
| `TRIAL_TIMEOUT_SECONDS` | 20 | 试启动就绪超时 |
| `RESTART_DELAY_SECONDS` | 1 | 重启退避 |
| `STOP_GRACE_SECONDS` | 3 | SIGTERM 后等待退出的宽限，超时升级 SIGKILL |
| `KILL_GRACE_SECONDS` | 2 | SIGKILL 后再等待收割的时间 |
| `REAP_CONFIRM_TIMEOUT_SECONDS` | 30 | `enable?wait_reap=true` 等待旧实例退出确认的上限 |
| `SLOW_STOP_COLLECTOR_A_SECONDS` | 0 | 测试钩子：仅让 collector-a 慢退出 N 秒（也支持 `SLOW_STOP_COLLECTOR_B_SECONDS`/`SLOW_STOP_SECONDS`） |
| `DEPENDENCY_URL` | `http://dependency:9000` | 共享依赖地址 |

## 快速开始

```bash
docker compose up --build
```

- 监管器 API：http://localhost:8000 （交互文档 `/docs`）
- 子进程日志：容器内 `/app/logs/<服务名>.log`（已挂载到 `./logs`）

无 Docker 的本地跑法（需 Python≥3.11 与 fastapi/uvicorn/httpx）：

```bash
cd dependency && uvicorn app:app --port 9000 &
cd supervisor && DEPENDENCY_URL=http://127.0.0.1:9000 \
  SUPERVISOR_SELF_URL=http://127.0.0.1:8000 \
  COLLECTOR_PATH=$PWD/../services/collector.py LOG_DIR=/tmp/suplogs \
  uvicorn app.main:app --port 8000 &
```

启动后另开终端跑两套回归（脚本仅用标准库，系统 Python 即可）：

```bash
python3 scripts/smoke_test.py        # 组状态机端到端：18 项断言，默认时序约 71s
python3 scripts/slow_exit_test.py    # 慢退出/并发回收/重新启用：27 项断言，约 23s
```

## API 示例

```bash
# 总览：进程状态 + 冷却/试启动情况 + 依赖健康
curl -s localhost:8000/status | jq

# 模拟共享依赖故障 / 恢复
curl -s -X POST localhost:8000/dependency/fail
curl -s -X POST localhost:8000/dependency/recover

# 值班员停用 / 启用某个服务
curl -s -X POST localhost:8000/services/collector-b/disable
curl -s -X POST localhost:8000/services/collector-b/enable
# 启用时也可阻塞等待旧实例回收确认（默认立即受理）
curl -s -X POST 'localhost:8000/services/collector-a/enable?wait_reap=true'

# 模拟进程崩溃（测试辅助）
curl -s -X POST localhost:8000/services/collector-c/kill

# 慢退出复现：让 collector-a 停止后 12s 才退出，然后跑回归脚本
curl -s -X POST localhost:8000/services/collector-a/test/slow-stop \
  -H 'Content-Type: application/json' -d '{"seconds": 12}'
curl -s -X POST localhost:8000/services/collector-a/disable
python3 scripts/slow_exit_test.py            # 27 项断言：并发回收 + 重新启用
curl -s -X POST localhost:8000/services/collector-a/test/slow-stop \
  -H 'Content-Type: application/json' -d '{"seconds": 0}'   # 清除钩子
```

慢退出窗口内 `/status` 的实测节选（旧实例仍在回收、未就绪、令牌已作废）：

```json
"collector-a": {
  "group": "shared", "enabled": false,
  "state": "reaping", "running": true, "reaping": true,
  "reap_reason": "disable", "stopping": true,
  "ready": false, "token": null
}
```

此时用停用前的旧令牌补发就绪：

```bash
curl -s -w '\nHTTP %{http_code}\n' -X POST localhost:8000/internal/ready \
  -H 'Content-Type: application/json' \
  -d '{"service":"collector-a","token":"<停用前 /status 里的 token>"}'
# {"detail":"stale or unknown token","group_released":false}
# HTTP 409
```

冷却期间 `/status` 节选（实测）：

```json
"group": {
  "mode": "cooldown",
  "consecutive_not_ready_exits": 3,
  "cooldown": {"active": true, "remaining_seconds": 14.6, "reason": "threshold-reached"},
  "trial": {"active": false, "service": null}
},
"services": {
  "collector-a": {"running": false, "ready": false, "last_exit_code": 1},
  "collector-b": {"running": false, "ready": false, "last_exit_code": 1},
  "collector-c": {"running": true,  "ready": true}
}
```

试启动期间：

```json
"trial": {"active": true, "service": "collector-b", "elapsed_seconds": 1}
```

恢复后：`"group": {"mode": "normal", "note": "released by collector-b"}`。

## 实测结果

### 本轮（慢退出回收并发修复）

本环境无 Docker 守护进程、系统 Python 无 pip/venv，故用独立 uv 虚拟环境
（Python 3.11 + fastapi/uvicorn/httpx）以与容器相同的启动命令跑真实拓扑：
`dependency`（9000）+ `supervisor`（8000）+ 三个真实 collector 子进程。
该沙箱的 seccomp 对 `kill(2)` 一律返回 EPERM（SIGTERM/SIGKILL 都发不出去），
恰好完整走"控制文件兜底"回收路径；慢退出由新增的
`POST /services/collector-a/test/slow-stop` 标记（12s）注入。

**修复前（基线代码 + 同样的慢退出探针，端口 8010）**——`/tmp/probe_slow.py`
按同一流程（停用 a → 1.5s 后 kill c → 轮询 c 就绪）实测：

```
[t= 0.0] disable collector-a -> 200 (2ms)
[t= 1.6] a: running=True stopping=True ready=True reaping=<字段不存在> token=<仍有效>
[t= 4.5] kill collector-c -> 200 (2897ms)        # 请求在全局锁外排队 ~2.9s
[t=14.5] collector-c recovered in 12.9s after kill
           a at c-ready: running=False ...        # c 的重启被 a 的慢回收串行拖到窗口结束
METRIC kill_api_latency_ms=2897 c_recover_s=12.9 slow_window_s=12
```

基线监管器日志佐证锁被阻塞停止连续占用：

```
21:29:01 stopping collector-a (state-change)
21:29:05 ERROR cannot reap collector-a pid=294        # 3s 宽限 + 1s kill 等待，锁内阻塞 ~4s
          POST /services/collector-c/kill 200        # 此刻才拿到锁、写出 die 文件
21:29:06 collector-c exited rc=1
21:29:06 stopping collector-a (state-change)          # 第二轮阻塞
21:29:10 ERROR cannot reap collector-a pid=294
21:29:10 stopping collector-a (state-change)          # 第三轮
21:29:14 collector-a exited rc=0 was_ready=True intentional=True
```

**修复后（同一探针口径，新回归脚本 `scripts/slow_exit_test.py`，默认
`SLOW_TEST_SECONDS=12`）连续三轮全部通过（首次完整跑、冒烟回归后复跑、
冷启动最终代码复跑），每轮 27 项断言、总耗时约 23s：**

```
[  0.2s] 停用 collector-a 后 0.09s 内 /status 显示 state=reaping, reaping=true, ready=false
[  0.2s] reaping 期间旧进程仍存活（running=true）；停用响应即带 reaping=true
[  0.2s] 旧令牌迟到就绪 -> 409；status 中 token=null；组仍 normal、故障计数=0
[  1.3s] 慢回收占用期间 POST /collector-c/kill -> 200，接口延迟 0.00s（修复前 2897ms）
[  4.5s] collector-c 崩溃→重启→就绪仅 3.2s（第二轮 3.5s；修复前 12.9s）
[  4.5s] c 恢复瞬间 collector-a 仍为 reaping（并行完成，不再等 a 的 12s 窗口）
[ 12.6s] 并发的 enable?wait_reap=true 在旧实例退出确认后返回 reap_confirmed=true
[ 15.5s] collector-a 以新令牌（token 变化、starts+1）拉起并就绪，计数仍为 0
[ 15.6s] 第二周期（4s 慢退出）：默认 enable 立即返回 reaping=true（先受理路径）
[ 15.8s] 第二周期旧令牌迟到就绪同样 409
[ 22.7s] 新 a 就绪；终态三进程全部 ready、无 reaping 残留、依赖健康
SLOW-EXIT RESULT: PASS (全部断言通过, 总耗时 23s)   # 三次复跑关键指标一致
```

curl 手工复现 `wait_reap` 的耗时与慢窗口吻合（8s 钩子 → enable 调用
等待 8.3s 返回 `reap_confirmed:true`）。

**最新指令优先级补充验证**（`/tmp/probe_toggle.py`，10 项断言全过）：
6s 慢回收窗口内依次 disable → enable（先受理，`reaping:true`）→ 再
disable；旧 a 退出（rc=0）确认后观察 4s，`starts` 不增加、a 保持
`state=stopped`——最新指令"停用"生效；期间旧令牌就绪仍 409、组 normal
且计数 0、b/c 始终就绪；最后重新 enable，a 恢复 ready。

**原冒烟测试在修复后的代码上以默认参数重跑**（`scripts/smoke_test.py`，
依赖冷却 15s/阈值 3/试启动超时 20s）：**18 项断言全部通过，总耗时 71s**
（脚本共 18 个 `check`，含 `kill collector-c` 接口 200 这一项；修复前
基线轮为 72s；试启动途中停用的回收仅 0.3s），关键时间线：

```
[  0.2s] 依赖故障注入
[ 15.1s] 组进入冷却：合计未就绪退出=3，组内两服务停止
[ 18.2s] 冷却期间组内零新增启动
[ 20.8s] collector-c 被 kill 后照常重启（不受组冷却影响）
[ 29.9s] 冷却到期 → 第一次试启动 collector-a
[ 36.0s] 依赖仍故障 → 试启动失败 → 重新冷却（trial-exit）
[ 50.9s] 第二次试启动 collector-b → 立即停用 → trial_aborted=true
[ 51.2s] 0.3s 内回收完毕，组回到冷却；旧令牌迟到就绪 → 409
[ 66.3s] 第三次试启动自动改选 collector-a（未选已停用的 b）
[ 68.3s] 恢复依赖 → 试启动就绪 → 组放行，故障计数清零
[ 70.7s] 重新启用 collector-b → 拉起就绪；终态三进程全部 ready
SMOKE RESULT: PASS (总耗时 71s)
```

修复后监管器日志中的关键交错（慢退出 12s 窗口内 c 完成崩溃重启）：

```
21:27:09.389 stopping collector-a (disable)
21:27:09.482 STALE ready from collector-a ignored          # 旧令牌 409
21:27:10.877 collector-c exited rc=1 intentional=False     # c 的 die 崩溃被独立收割
21:27:11.885 collector-c started pid=265 (start #2)        # 1s 退避后重启
21:27:12.394 stop grace 3s elapsed for collector-a; SIGKILL -> EPERM（沙箱拦截）
21:27:14.395 exit unconfirmed for collector-a; reconcile keeps polling   # 看守任务非阻塞
21:27:21.921 collector-a exited rc=0 intentional=True      # 12s 慢钩子自然退出，不计故障
21:27:21.921 POST /services/collector-a/enable?wait_reap=true 200       # 等待型启用答复
21:27:22.929 collector-a started pid=267 (start #2)        # 确认退出 + 1s 退避后才拉起
```

> 注：本交付环境仍无 Docker 守护进程（也无 root 安装），Dockerfile 与
> compose 未实际构建；已做 YAML 解析校验、全部 Python 文件编译/导入校验，
> 并用与 Dockerfile `CMD` 相同的 `uvicorn app.main:app`（`--app-dir`
> 指向对应目录）完成上述真实进程级验证。compose 内的拓扑（dependency 与
> supervisor 同网络、collector 为 supervisor 容器内子进程、控制目录在
> `/app/logs/control` 卷内）与本地验证拓扑一致。

### 更早的基线轮记录

本仓库最初交付前的两轮端到端实测（`scripts/smoke_test.py`）曾发现并修复
过一个真实缺陷：试启动途中停用时，令牌先于停止指令被作废，导致按令牌
寻址的停止文件写不出去，进程只能靠自身依赖检查超时退出（信号受限环境下
回收延迟 ~5s）。修复（先送达回收指令再作废令牌）后全部断言通过
（脚本共 18 个 `check`）、总耗时 72s。本轮修复在保留该顺序的基础上，
把"作废令牌"提前到发起回收
之时（控制文件已先落盘），并把阻塞式等待移出全局锁。

## 余项 / 限制

- 冷却时长固定，未做指数退避；冷却/试启动历史只保留最近一次原因。
- 状态全在内存，监管器重启后重新计数；未接外部监控指标（可再加
  Prometheus 端点）。
- 就绪为一次性上报，无运行期心跳/健康检查（进程退出靠 reap 发现）。
- 就绪令牌出现在 `/status` 输出中（便于演示"迟到就绪"），生产应隐藏；
  接口未做认证鉴权，仅适合内网/演示。
- 三个服务定义目前硬编码在 `supervisor.py`，可改为配置文件声明。
- `POST /services/{name}/test/slow-stop` 与 `/services/{name}/kill` 都是
  测试辅助后门，默认随服务暴露；生产部署应通过环境开关或网络策略关闭。
- `enable?wait_reap=true` 的等待有 `REAP_CONFIRM_TIMEOUT_SECONDS` 上限；
  超时返回"已受理、仍在回收"，调用方需继续轮询 `/status`。
- Docker 镜像与 compose 未在本环境实际构建（无 Docker 守护进程、无
  root）；已通过 YAML 解析、Python 编译/导入校验，并以等价 uvicorn
  命令完成真实进程级验证。建议在有 Docker 的环境执行
  `docker compose up --build` 后运行 `python3 scripts/smoke_test.py`
  与 `python3 scripts/slow_exit_test.py` 做最终确认。
