# 成对本地 Zarr v2 图幅移交服务（Pair Handoff）

在仓库已有的 `raster_service`（Redis 在线切换那一套）之外，本目录新增了一个
**成对管理两份已有本地二维 int32 Zarr v2 数组**的服务，实现题目要求的全部能力：

- 两份数组固定角色：`source`＝**待交接图幅**（`pending.zarr`），
  `target`＝**正式图幅**（`official.zarr`），二者使用同一个填充值；
- 一笔**带单号**的矩形移交：只移动矩形内的非填充值，按相对位置落到正式图幅的
  目标矩形（由“起始坐标 + 源矩形尺寸”确定），原位置恢复为共享填充值；
- 两个矩形都必须在各自图幅范围内；任一“本次确实要写入”的目标坐标已有高程
  （非填充）→ **整单冲突**，不产生任何写入与修订；来源空位跳过，目标对应位置
  保持原值；源矩形全空 → 报告 `no_transferable_points`（无可移交测点）；
- 整单成功取得**成对共享的单调修订号**（第一单＝1，基态＝0）；同单号同参数
  重送返回原修订号（`idempotent=true`）；同单号换参数返回 409
  `order_id_param_mismatch`；
- 复核员领取**同时覆盖两图幅的只读快照**（随机 token 凭据），用同一凭据分别
  查询两张图的任意坐标；快照固定在领取时的已确认修订，之后的移交不影响它；
  多份未释放快照并存，可释放；快照记录持久化，重启后仍可用；
- 两组制图员通过运维的**整理（organize / publish）**获得普通 Zarr v2 成果：
  每次整理把“本次开始时最新已确认修订”完整物化并**原子替换到该图幅原目录**，
  返回所交付修订号；整理完成到下次整理前，任何人用标准 Zarr v2 读法
  （`zarr.open(原目录)`）读到的都是该修订的全部高程；两图整理相互独立；
- 整理在后台构建、不持有移交串行锁，整理开始后发出的无冲突移交可以在该次整理
  完成前确认，而本次交付仍钉在开始时的修订；
- 崩溃恢复：SQLite（WAL + synchronous=FULL）持久化单号/计划/修订/增量/快照/
  整理作业；移交计划先落盘再幂等应用到两份工作数组，重开后重放未完成计划并
  只产生一个成功修订；整理的两次目录 rename 有完整状态机与标记文件，重开后
  把中断的交付补齐或回滚，每幅图都能查到最新“已完整交付”的修订号并在原目录
  读到对应版本；恢复后继续支持移交、复核与整理。

纯 Python 标准库 HTTP + `numpy` + 仓库自带 Zarr v2 2.18 源码 + `numcodecs`，
**不需要 Redis、不需要网络**，离线可用。

## 目录与存储拓扑（为什么这样设计）

```
<workdir>/
  pending.zarr/          # 待交接图幅“原目录”：制图员的普通 Zarr v2 成果目录
  official.zarr/         # 正式图幅“原目录”：同上
  pair-config.json       # 服务配置（setup_pair.py 生成）
  pair-state/            # 服务私有持久状态（state_dir）
    pair.sqlite3(-wal/-shm)   # 单号、计划、修订、坐标增量、快照、整理作业
    base/source/  base/target/  # 登记时对两份原数组的不可变字节拷贝（修订 0 基态）
    live/source/  live/target/  # 服务实际办理移交的工作 Zarr 数组（所有变更经服务）
```

关键解耦：

- **移交只写 `state/live/*`**（经 Zarr 的块读—改—写，块文件临时文件 +
  `os.replace` 原子替换）。因此已交付到原目录的修订不会被之后的移交悄悄改动，
  “整理完成到下次整理前原目录恒定为所交付修订”才有保证。
- **整理只在 `state/base` + SQLite 增量上物化出钉住修订 R 的完整数组**，写入与
  原目录同文件系统的暂存目录（`<原父目录>/. <原名>.stage-<job>`），再用
  两次原子 `rename`（原目录→备份、暂存→原目录）交付，最后在 SQLite 登记
  `publishes`。移交与整理操作的是不同目录树，互不阻塞。
- 原目录在登记时就是题目给的“已有数组”（修订 0）；第一次整理（即便 R=0）会
  用等价的完整 Zarr 树原子刷新它并写入 `raster-publish.json` 标记
  （Zarr 会忽略该额外文件）。

## 快速开始

依赖（本机已按 `requirements-raster.txt` 安装到用户 site；评测环境按该文件安装
即可）：`numpy==2.2.4`、`numcodecs==0.15.1`、`asciitree==0.3.3`、
`fasteners==0.19`，以及仓库自带 `/workspace/zarr`（其 `zarr/version.py` 是
setuptools-scm 生成的构建产物、被 `.gitignore` 忽略；本工作区已补一个
`version="2.18.3"` 的文件使源码树可直接导入）。

另外把上述运行时依赖（含 `redis` 客户端，仅为让包根 `import raster_service`
的旧引擎导入链完整）安装到了工作区本地 `/workspace/.pydeps` 作为兜底：
根 `conftest.py` 会把它追加到 `sys.path` 末尾，`scripts/run_pair_service.sh`
与测试/E2E 的子进程 `PYTHONPATH` 也会在该目录存在时带上它；正常 site-packages
优先，因此不影响已有环境。

一条命令跑完整验收（自动造数、起子进程服务、35 项 HTTP/崩溃检查）：

```bash
cd /workspace
python3 scripts/run_pair_e2e.py
# 末尾打印: CHECKS: 35 passed, 0 failed
```

完整套件（20 个测试，含 8 个真实 SIGKILL/重启用例，约 10 秒）：

```bash
python3 -m pytest raster_service_tests/test_pair_handoff.py -q
# 或仓库惯例的独立运行器:
python3 raster_service_tests/test_pair_handoff.py
```

手工复现：

```bash
# 1) 造两份已有本地数组（32x48、8x12、int32、fill=-9999，含随机高程与缺块）
python3 scripts/setup_pair.py --root /tmp/pair-demo \
  --shape 32 48 --chunks 8 12 --fill -9999 --write-config

# 2) 启动成对服务（二选一）
RASTER_PAIR_CONFIG=/tmp/pair-demo/pair-config.json \
  RASTER_PAIR_PORT=8090 bash scripts/run_pair_service.sh
# 或:
PYTHONPATH=/workspace python3 -m raster_service pair-serve \
  --config /tmp/pair-demo/pair-config.json

# 3) 移交（单号 + 源矩形半开区间 [r0,r1)x[c0,c1) + 目标起始坐标）
curl -sS -X POST http://127.0.0.1:8090/api/v1/pair/handoffs \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"H-0001","source_rect":[2,3,6,9],"target_start":[10,18]}'

# 4) 领取复核快照并用同一凭据查两图
TOKEN=$(curl -sS -X POST http://127.0.0.1:8090/api/v1/pair/snapshots | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')
curl -sS "http://127.0.0.1:8090/api/v1/pair/snapshot/point?sheet=source&row=2&col=3" \
  -H "Authorization: Bearer $TOKEN"
curl -sS "http://127.0.0.1:8090/api/v1/pair/snapshot/point?sheet=target&row=10&col=18" \
  -H "Authorization: Bearer $TOKEN"

# 5) 分别整理两图，然后用普通 Zarr v2 读法验收
curl -sS -X POST http://127.0.0.1:8090/api/v1/pair/sheets/source/organize
curl -sS -X POST http://127.0.0.1:8090/api/v1/pair/sheets/target/organize
python3 - <<'PY'
import zarr
for p in ("/tmp/pair-demo/pending.zarr", "/tmp/pair-demo/official.zarr"):
    a = zarr.open(p, mode="r")
    print(p, a.zarr_format if hasattr(a, "zarr_format") else __import__("json").load(open(p+"/.zarray"))["zarr_format"],
          a.shape, a.dtype, a.fill_value)
PY
```

也可以把 `pair` 段放进既有 `raster_service.json`，用旧入口
`python -m raster_service serve --config <cfg>` 在**同一端口**同时提供旧 Redis
切换 API 与本 pair API（`/health` 会额外返回 `pair` 摘要）。

## 配置文件

```json
{
  "pair_id": "elev-pair",
  "source_dir": "/abs/path/pending.zarr",
  "target_dir": "/abs/path/official.zarr",
  "state_dir": "/abs/path/pair-state",
  "host": "127.0.0.1",
  "port": 8090
}
```

也接受包在 `{"pair": { ... }}` 里的形式（与旧服务同配置文件）。`source_dir`/
`target_dir` 必须是直接包含 `.zarray` 的 Zarr v2 数组目录，dtype 为 int32，
两份 `fill_value` 必须一致（形状/分块可以不同；矩形各自做边界校验）。

## HTTP API 契约

基址默认 `http://127.0.0.1:8090`。所有响应为 JSON；错误体统一为
`{"error": "<message>", "code": "<code>", "details"?}`。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 服务、pair_id、head_revision、两图形状与已交付修订 |
| `GET /api/v1/pair` | 完整状态：形状/分块/dtype/fill、head、各图 published_revision、快照计数、单号计数 |
| `POST /api/v1/pair/handoffs` | 提交移交（也接受 `/api/v1/pair/handoff`、`/api/v1/handoff(s)`、`/api/v1/pair/handover`、`/api/v1/pairs/{id}/handoffs`） |
| `GET /api/v1/pair/orders/{order_id}` | 单号状态：`planned/committed/rejected`、revision、错误码 |
| `POST /api/v1/pair/snapshots` | 领取快照，body 可带 `{"label": "..."}`；返回 `snapshot_id` 与 `token`(=`credential`/`api_key`)、`revision` |
| `GET /api/v1/pair/snapshot/point?sheet=source\|target&row=&col=` | 凭据查询快照坐标；凭据用 `Authorization: Bearer <token>` 或 `X-Snapshot-Token` 或 `?token=` |
| `GET /api/v1/pair/snapshots/{sid}/points/{sheet}/{row}/{col}` | 同上的路径形式（token 走头/查询） |
| `GET /api/v1/pair/snapshots/{sid}/read?sheet=&row=&col=` | 同上的另一种子路径 |
| `POST /api/v1/pair/snapshots/read` | body `{"token","sheet","row","col"}` |
| `GET /api/v1/pair/snapshots` | 列出快照（`?include_released=1`） |
| `GET /api/v1/pair/snapshots/{sid}` | 快照元信息 |
| `DELETE /api/v1/pair/snapshots/{sid}` | 释放（需 token 凭据）；`POST .../{sid}/release` 亦可 |
| `POST /api/v1/pair/sheets/{sheet}/organize` | 整理一图（`sheet=source\|target`，别名 `publish/deliver/整理`；另有 body 形式 `POST /api/v1/pair/organize {"sheet":"source"}` 与 `/api/v1/sheets/{sheet}/organize`） |
| `GET /api/v1/pair/sheets/{sheet}/published` | 该图最新完整交付修订号与原目录 |
| `GET /api/v1/pair/publishes` | 两图交付状态 |
| `GET /api/v1/pair/jobs` | 整理作业历史 |
| `GET /api/v1/pair/sheets/{sheet}/point?row=&col=` | 经服务读**当前活态**值（非快照、非已发布目录） |
| `GET /api/v1/pair/sheets/{sheet}/rectangle?r0=&c0=&r1=&c1=` | 读当前活态矩形二维数组 |

`sheet` 还接受 `pending`（=source/待交接）、`official`（=target/正式）与中文
`待交接`/`正式`（路径会先 URL-decode）。

### 移交请求体

```json
{
  "order_id": "H-20261211-0001",
  "source_rect": [2, 3, 6, 9],
  "target_start": [10, 18]
}
```

- `source_rect` 为半开矩形 `[r0, c0, r1, c1]`（也支持
  `{"row0","col0","row1","col1"}`、`{"top","left","bottom","right"}`、
  `{"row","col","height","width"}`，以及中文键 `源矩形`/`待交接矩形`）；
- `target_start` 为 `[row, col]`（也支持 `{"row","col"}`、`{"r","c"}`）；
  目标矩形＝`[tr, tc, tr+(r1-r0), tc+(c1-c0)]`；
- 单号键还接受 `order`/`order_no`/`order_number`/`ticket_no`/`handoff_id`/`单号`。

成功响应（所有成功请求均为 HTTP 200；新单与幂等重送用 `idempotent` 区分）：

```json
{
  "ok": true,
  "order_id": "H-0001",
  "revision": 1, "rev": 1,
  "idempotent": false,
  "status": "committed",
  "moved_points": 4, "moved": 4,
  "fill_value": -9999,
  "source_rect": [2, 3, 6, 9],
  "target_start": [10, 18],
  "target_rect": [10, 18, 14, 24],
  "moves": [
    {"sr": 2, "sc": 3, "dr": 10, "dc": 18, "value": 101, "old_target": -9999}
  ]
}
```

错误与状态码：

| HTTP | code | 触发 |
| --- | --- | --- |
| 400 | `bad_request` / `bad_json` | 缺字段、坐标非整数、矩形尺寸非正等结构问题 |
| 400 | `rectangle_out_of_bounds` | 源矩形或派生目标矩形越界 |
| 409 | `order_id_param_mismatch` | 同单号不同参数（无论首单是否曾被拒） |
| 409 | `target_conflict` | 待写入目标坐标已有高程；`details.conflicts` 列出全部冲突 |
| 422 | `no_transferable_points` | 源矩形全为填充值 |
| 404 | `snapshot_not_found` / `sheet_not_found` / `order_not_found` | 凭据/图幅/单号不存在 |
| 410 | `snapshot_released` | 快照已释放 |
| 409 | `publish_in_progress` | 同一图已有整理在跑（不同图互不影响） |
| 500 | `internal` / `publish_failed` | 未预期错误（服务不泄漏堆栈到响应） |

Python 客户端（仅标准库）：

```python
from raster_service.pair_client import PairClient, PairClientError
cli = PairClient("http://127.0.0.1:8090", timeout=15)
cli.wait_ready()
rec = cli.handoff("H-1", [2, 3, 6, 9], [10, 18])
snap = cli.claim_snapshot()
assert cli.snapshot_read(snap, "source", 2, 3) == ...
cli.organize("source")
cli.release_snapshot(snap)
```

## Python 内嵌 API（不起 HTTP 也能用）

```python
from raster_service.pair import PairService          # 或 raster_service.handoff.HandoffService
svc = PairService.open(
    pair_id="elev-pair",
    source_dir="/data/pending.zarr",
    target_dir="/data/official.zarr",
    state_dir="/var/lib/raster-pair",
)
rec = svc.handoff({"order_id": "H-1",
                   "source_rect": [r0, c0, r1, c1],
                   "target_start": [tr, tc]})
rec["revision"]
snap = svc.claim_snapshot(label="reviewer")
svc.snapshot_read(snap["token"], "source", r, c)
svc.organize("source")
svc.published_revision("target")
svc.close()
```

异常类型：`PairError`（带 `status_code`/`code`/`details`）、
`BadPairRequest`、`RectangleOutOfBounds`、`OrderParamMismatch`、
`TargetConflict`、`NoTransferablePoints`、`SnapshotNotFound`、
`SnapshotReleased`。别名工厂：`raster_service.open_pair(...)`、
`raster_service.handoff.open_handoff_pair(...)`。

## 并发与崩溃协议要点

- 进程内一把可重入锁串行化所有移交的“计划→落计划→应用→提交”；HTTP 用
  `ThreadingHTTPServer`，快照读、当前点读、两图整理可并发。
- 移交提交顺序（每一步都可在任意点被 SIGKILL，重开可收敛）：
  1. 读源矩形、按共享填充值筛非空位；读目标矩形做冲突检查；生成**完整计划**
     （每个移动的源/目标坐标与值）；全空或冲突直接落 `rejected` 记录并报错；
  2. 一个 SQLite 事务把单号与 `plan_json` 置为 `planned`（意图持久化）；
  3. 幂等应用：目标矩形整块 RMW（只把计划位置改成移入值，其余保持读回值），
     再把源矩形计划位置写回填充；
  4. 一个 SQLite 事务把单号置 `committed`、分配 `revision=head+1`、写
     `revisions` 与每坐标 `deltas`、推进 `head_revision`（这是修订可见点）。
  重开时所有 `planned` 单按序重放计划并提交——计划含全部数值，重复应用结果
  相同，因此“未收到回应”的单要么早已完整生效（`committed`，重送返回原修订），
  要么由恢复/重送补成唯一修订。
- 快照点读＝取该坐标 `revision<=R` 的最新 delta 的 `new_value`，无 delta 则读
  不可变 `base`（修订 0）。因此快照不需要复制数组，且天然抗后续移交与整理换目录。
- 整理：先读 `head_revision=R` 并建作业行；从 `base/<sheet>` 拷贝出同元数据
  暂存树，套用 `deltas where revision<=R` 全量物化，写标记；然后
  `rename(orig→backup)`、`rename(staging→orig)`、fsync、删备份；最后事务写
  `publishes`。启动恢复按现场状态机处理四种情况（已在原位／卡在两次 rename
  之间／标记不符需回滚／构建期中断丢弃暂存保留旧交付），并在恢复**之前**执行，
  避免“原路径暂时缺失导致校验失败”。
- 测试可用环境变量 `RASTER_PAIR_FAULT=<point>` 注入突发退出点：
  `after_plan`、`after_target_apply`、`after_source_apply`、`after_commit`、
  `publish_built`、`publish_after_first_rename`、`publish_after_second_rename`、
  `publish_after_swap`（命中即 `SIGKILL`）。测试套件的 8 个崩溃用例即据此做
  真实子进程 kill -9 + 重启验证。

## 验收实测（2026-12-11，本容器）

- `python3 -m pytest raster_service_tests/test_pair_handoff.py` →
  **20 passed**（9.6 s）；独立运行器 `python3 raster_service_tests/test_pair_handoff.py`
  → **20/20 pair suites passed**。
- `python3 scripts/run_pair_e2e.py` → **CHECKS: 35 passed, 0 failed**
  （含 HTTP 全语义、快照钉版、两图独立整理、普通 zarr 全量比对、
  `after_source_apply` 真实 SIGKILL→重启→幂等重送→继续移交/整理）。
- 崩溃矩阵另由 pytest 覆盖 `after_plan/after_target_apply/after_source_apply/
  after_commit` 四个移交点与 `publish_built/publish_after_first_rename/
  publish_after_second_rename/publish_after_swap` 四个整理点，重启后
  head_revision 恰为 1、单号唯一、快照存活、原目录版本正确。
- 旧套件 `raster_service_tests/test_switch.py` 仍可收集（3 项）；其运行依赖
  `redis-server` 二进制（本任务不涉及 Redis，pair 服务零 Redis 依赖）。

## 新增/修改文件

```
raster_service/pair.py            # 核心：PairService、SQLite 日志、计划/修订/快照/整理/恢复
raster_service/pair_server.py     # stdlib HTTP 路由 mixin + 独立/合并服务器
raster_service/pair_client.py     # stdlib HTTP 客户端 PairClient
raster_service/handoff.py         # 域名别名入口（HandoffService/open_handoff_pair）
raster_service/__init__.py        # 导出 pair API（版本 1.1.0）
raster_service/__main__.py        # 新增 pair-serve 子命令；serve 支持 config 内 pair 段
raster_service/server.py          # 旧 serve 可挂载 pair 路由（同一端口），/health 合并 pair
raster_service_tests/test_pair_handoff.py  # 20 项验收套件（pytest + 独立运行）
raster_service_tests/pytest.ini   # 增加 pythonpath=..
conftest.py                       # 仓库根导入引导
scripts/setup_pair.py             # 生成两份已有本地 Zarr v2 数组 + 配置
scripts/run_pair_service.sh       # shell 启动包装
scripts/run_pair_e2e.py           # 35 项端到端验收
deploy/pair-service-config.example.json
zarr/version.py                   # 补的构建产物（gitignored），使自带 Zarr 源码可导入
README_PAIR_HANDOFF.md            # 本文档
```
