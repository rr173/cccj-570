# 高程栅格服务：Redis Zarr 在线切换与重分块

本目录在仓库自带的 Zarr v2（`/workspace/zarr`，2.18 系列源码）之上提供了一个
**栅格服务** `raster_service`，实现题目要求的能力：

- 两个独立 Redis（源库 / 目标库）之间的**一次性单向在线切换**；
- 切换同时把二维 int32 高程数组的分块从 `32×128`（高、窄列读取前的旧布局）
  重排为 `128×32`（更高、更窄、适合按列读取长测线的新布局）；
- 切换与配置重载期间，客户端始终使用**同一个服务地址和同一个数组标识**；
- 两个采集端持续并发写入，合法请求一次完成、零非预期失败，单请求时延 < 5 s；
- 目标 Redis 在准备阶段连续不可达 10 s 时，切换在目标恢复后**同一次任务**完成，
  中断期间已确认的写入全部进入目标数组；
- 目标库是普通 Zarr v2 数组：任意标准 Zarr v2 读法（`zarr.open(RedisStore(...))`）
  均可打开，分块为新尺寸，形状、填充值、全部有效高程完整保留；
- 严格按**坐标**复制与回放，因此“两个库内相同块号覆盖不同坐标”以及
  “源数组中分属两个块、目标数组中落到同一块”的并发修改都不会丢失或错位；
- 切换成功后可撤掉旧 Redis；服务从持久化配置重启后仍指向新库。

## 目录结构

```
raster_service/             # 服务包（纯 Python，HTTP 仅用标准库 + zarr/redis/numpy）
  __main__.py               # python -m raster_service serve / version
  config.py                 # JSON 配置与原子持久化、热重载
  redisutil.py              # redis:// URL -> zarr RedisStore（带超时）
  engine.py                 # 核心：点读点写、写日志、切换状态机、切换/切割协议
  server.py                 # ThreadingHTTPServer + JSON API
  client.py                 # 标准库 HTTP 客户端（采集端/测试用）
  scenario.py               # 题目代表负载规格、确定性高程、Redis/服务进程助手
scripts/
  setup_source.py           # 按 4097×4099、32×128、含未填块 创建源数组
  run_e2e.py                # 端到端验收脚本（完整复现题目场景并逐项断言）
  start_redis_pair.sh       # 本机起两个独立 redis-server（模拟两个 Redis 容器）
  stop_redis_pair.sh
  run_service.sh            # 启动栅格服务
raster_service_tests/
  test_switch.py            # 快速正确性套件（小数组 + 故障注入 + 同块并发 + HTTP）
requirements-raster.txt
deploy/
  docker-compose.yml         # 两个 Redis 容器 + 栅格服务的部署拓扑示例
  Dockerfile.raster-service
```

## 快速开始（本机完整复现题目场景）

依赖（本机无 root 时可用 `pip install --user -r requirements-raster.txt`；
Redis 可用系统包或源码编译，脚本会自动寻找 `redis-server`，也可用
`RASTER_REDIS_SERVER=/path/to/redis-server` 指定）。

一条命令完成全部验收（自动起两个 Redis 进程、起服务、造数、跑并发采集、
注入 10 s 目标中断、切换、全量比对、撤旧库、重启服务）：

```bash
cd /workspace
python3 scripts/run_e2e.py
# 可选：--workdir /tmp/xxx --outage-seconds 10 --keep-processes
```

脚本结束时打印 `CHECKS: N passed, 0 failed`，并保留日志与数据目录
（默认 `/tmp/raster-e2e-<pid>/`，内含 `logs/raster-service.log`）。

快速套件（小数组，约 1 分钟）：

```bash
python3 raster_service_tests/test_switch.py
```

手工分步操作：

```bash
# 1) 两个独立 Redis（端口 16379=旧, 16380=新）
scripts/start_redis_pair.sh 16379 16380 /tmp/raster-redis

# 2) 在旧库创建题目代表源数组
python3 scripts/setup_source.py --redis-url redis://127.0.0.1:16379/0 --prefix elev

# 3) 启动服务（配置里登记旧库；也可以不写配置，启动后用 PUT API 登记）
cat > /workspace/raster_service.json <<'JSON'
{
  "server": {"host": "0.0.0.0", "port": 8080},
  "arrays": [
    {"id": "elev", "redis_url": "redis://127.0.0.1:16379/0", "prefix": "elev"}
  ]
}
JSON
scripts/run_service.sh

# 4) 运维指定新库与新分块，发起在线切换（客户端地址/数组标识不变）
curl -sS -X POST http://127.0.0.1:8080/api/v1/arrays/elev/switch \
  -H 'Content-Type: application/json' \
  -d '{"target_redis_url":"redis://127.0.0.1:16380/0",
       "target_prefix":"elev","target_chunks":[128,32]}'

# 5) 轮询直到 state=done
curl -sS http://127.0.0.1:8080/api/v1/arrays/elev/switch
```

采集端只需要两个请求：

```bash
# 读单个 int32
curl -sS 'http://127.0.0.1:8080/api/v1/arrays/elev/point?row=100&col=200'
# 写单个 int32（坐标越界/非 int32 返回 400）
curl -sS -X PUT http://127.0.0.1:8080/api/v1/arrays/elev/point/100/200 \
  -H 'Content-Type: application/json' -d '{"value":12345}'
```

## HTTP API

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 服务与各数组状态 |
| `PUT /api/v1/arrays/{id}` | 登记并打开已存在的 Zarr v2 数组；body `{"redis_url","prefix"?}`；`"create":true` 时按 `shape/chunks/dtype/fill_value` 建数组 |
| `GET /api/v1/arrays/{id}` | 形状、分块、dtype、填充值、当前后端与切换任务状态 |
| `GET /api/v1/arrays/{id}/point?row=&col=` | 读一个 int32 |
| `GET /api/v1/arrays/{id}/point/{row}/{col}` | 同上（路径形式） |
| `PUT /api/v1/arrays/{id}/point/{row}/{col}` | 写一个 int32，body `{"value":N}` |
| `POST /api/v1/arrays/{id}/point` | 写，body `{"row","col","value"}` |
| `POST /api/v1/arrays/{id}/switch` | 发起/复用切换，body `{"target_redis_url","target_chunks":[行,列],"target_prefix"?}`，返回 `202` 与 job |
| `GET /api/v1/arrays/{id}/switch` | 切换进度：`connecting/copying/draining/cutting_over/verifying/done/failed`、块进度、回放条数、全量比对结果 |
| `POST /admin/reload` | 重载配置文件并登记新数组；切换成功后配置已原子持久化为新库地址 |
| `GET /admin/config` | 当前生效配置 |

错误一律 JSON：`{"error": ..., "code": ...}`，状态码 400/404/409/502/500。
切换期间请求路径**只访问当前活动库（旧库）**；目标库的连接与复制全部在
后台切换线程中进行，因此目标库不可达不会拖慢或阻断任何读写。

Python 采集端可用 `raster_service.client.RasterClient`（仅用标准库）：

```python
from raster_service.client import RasterClient
cli = RasterClient("http://raster-service:8080", timeout=10)
cli.write_point("elev", r, c, value)
assert cli.read_point("elev", r, c) == value
```

## 切换正确性协议（为什么不会丢写入、不会错坐标）

每个数组有一把 `RLock`。所有受管点写在锁内完成两步：

1. 对**活动 Zarr 数组**做 `arr[r, c] = np.int32(v)`（Zarr 的点写是所在块的
   读—改—写；锁保证同一进程内两个采集端并发写同一块时不发生 RMW 丢更新）；
2. 向追加式写日志写入 `WriteRec(seq,row,col,value)`。

切换工作线程与请求线程并发，状态机为：

1. **connecting**：以短超时（connect 1.5s / read 2s）反复 ping 目标库，
   直到恢复。10 s 中断只影响这个后台阶段；同一次 job 永不放弃。
2. **copying**：在目标库以新分块 `[128,32]`、相同 shape/dtype/`fill_value`/
   压缩器/过滤器创建普通 Zarr v2 数组。复制按**目标块的坐标窗口**
   `src[rs:re, cs:ce] -> tgt[rs:re, cs:ce]` 进行（不是按 Redis key 搬运），
   所以源/目标相同块号对应不同坐标范围也不会串位；只写与“物理存在的源块”
   相交的目标窗口，完全未填的块在目标中继续缺键、按填充值读出。
3. **draining**：把切换开始后的日志按 seq 顺序多轮回放进目标。批量复制与
   并发写之间的任何竞态都由日志修复；重复回放同一值在顺序语义下幂等。
4. **cutting_over**：在与所有请求写相同的锁内回放最后的日志尾，然后原子地
   把活动句柄从旧数组换成新数组。任何在切换前被确认的写都已在日志中并被
   回放；切换后新写直接落新库。
5. **verifying/done**：对新旧全数组做 `np.array_equal` 比对并写入 job 状态；
   同时把新端点/新分块原子写入配置文件。

读路径在锁内取当前活动句柄；切割瞬间在旧句柄上完成的读也能读到已确认值
（旧库在切割后不再被写，且切割前最后一笔旧写已在锁内完成）。

端到端脚本最后用“种子栅格 + 按服务 seq 排序的全部确认写入”构造参考网格，
与目标库 `tgt[:]` 逐元素比较（16,793,603 个元素），并单独断言：

- `cross_chunk_pairs()` 中 3 对坐标：源块不同、目标块相同，且两个采集端的
  修改各自保留；
- 中断窗口内每个采集端 ≥10 笔写入、全部调用 <5 s、零失败；
- 旧库停机后 20 笔边缘/同块写入回读正确；
- 用持久化配置重启服务后，经原地址读写新库成功，且普通 `zarr.open` 可见。

## 部署到两个 Redis 容器

`deploy/docker-compose.yml` 给出 `redis-old`、`redis-new` 两个独立容器与
`raster-service` 的拓扑示例。服务本身无状态（状态都在 Redis 与配置文件中），
可多副本前置同一地址（注意：本实现的串行化锁在单进程内；题目要求“所有受管
读写均经栅格服务”且为单数组、两点写负载，单服务进程 + 多采集容器即满足；
如需多副本，可在前置负载均衡上对该数组固定亲和，或后续把锁下沉为 Redis
分布式锁——Zarr 本身也支持 `RedisSynchronizer`）。

验收时把 `scripts/run_e2e.py` 的 Redis/服务地址换成容器地址，或直接在
compose 网络内运行该脚本的等价流程即可；API 与负载参数完全一致。

## 与题目开头“直接复制再改连客户端”反模式的区别

朴素流程是：复制数组 → 新库打开同名数组 → 复制完成后又从**旧数组句柄**写了
一个值 → 旧库有新值、新库停在复制时点；客户端直接改连新库就漏掉这笔写。
本服务中客户端从不直接持有 Redis/Zarr 句柄，切换由服务在**持续受理读写**的
情况下完成：切换期间写仍落旧库并记入日志，切割时日志尾回放保证这笔
“复制完成后”的写入进入新库，随后活动句柄才切到新库——因此不存在该窗口。

## 本机实测验收结果（2026-12 复现）

在无 root 的容器内：用源码编译 Redis 7.4.2（`scripts/...` 会自动发现
`PATH` 中的 `redis-server` 或 `RASTER_REDIS_SERVER`），Python 3.11 +
numpy 2.2.4 + numcodecs 0.15.1 + redis-py 6.4 + 仓库自带 Zarr 2.18 源码。

- `python3 scripts/run_e2e.py` —— **41 项检查全部 PASS，退出码 0，约 34 s**：
  - 源数组 4097×4099、32×128、int32、fill=-9999；写入 4071 个源块、
    186 个块物理缺键（未填块），共 4073 个 Redis key；
  - 目标库切换准备阶段连续不可达 10 s（同一次 job 重试 11 次后恢复）；
    中断窗口内两个采集端分别成功 **270 / 271** 笔写入（要求 ≥10），
    窗口内 1082 个请求全部 <5 s、零失败；全程 2596 个调用最大时延 **0.138 s**；
  - 同一 job 在目标恢复后完成：目标 33×129=**4257/4257** 个新块
    （128×32）复制约 12 s，日志回放 1105 条，切割点坐标抽检 `verified=True`；
  - 目标用普通 Zarr v2 打开：`.zarray` 为 zarr_format=2、chunks=[128,32]、
    shape=[4097,4099]、dtype=int32、fill=-9999；
  - 以“种子栅格 + 全部确认写入（按服务 seq 排序）”为参考，对目标
    **16,793,603 个元素逐元素比较，mismatch=0**（撤旧库后的二次全量比较
    同样 mismatch=0）；
  - 3 对“源块不同、目标块相同”的跨块坐标（如 `(260,100)` 源块 `(8,0)` 与
    `(300,120)` 源块 `(9,0)` 同落目标块 `(2,3)`）两个采集端的修改均保留；
  - 旧 Redis 停机后 20 笔边缘/同块写入+回读全部成功（最大 0.006 s）；
    用持久化到新库的配置重启服务后，原地址读写与普通 zarr 直读均正确。
- `python3 raster_service_tests/test_switch.py` —— **3/3 套件通过**
  （引擎直连的重分块+并发同块 RMW 防丢更新、3 s 目标中断同 job 恢复、
  HTTP API 冒烟）；`python3 -m pytest raster_service_tests/` —— **3 passed**。
- 按上文“快速开始”的 shell + curl 手工流程（`start_redis_pair.sh` →
  `setup_source.py` → `run_service.sh` → curl 切换）亦实测通过，切换后
  `raster_service.json` 被原子更新为新库地址，`POST /admin/reload` 正常。

复现入口：`python3 scripts/run_e2e.py`（可用 `--workdir`、
`--outage-seconds` 调整；日志与数据保留在打印的 workdir 下）。
