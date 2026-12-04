# 网关路由指标台（Flask + Prometheus）

面向网关告警场景的最小可用服务：**全站请求数 / 5xx 数**作为告警主指标长期累计；
**路由明细名单（最多 20 条路径）**只在排障时临时维护。Flask 同时提供：

- `GET /metrics`：Prometheus 文本格式指标出口（每次抓取一份时点一致的快照）；
- 网页仪表盘：批量上报路径+状态码、整份换名单、**按批次号作废压测误报**、
  发起/暂停一次**真实的** `/metrics` 抓取；
- **误报作废**：每批上报的回执带批次号，值班员可按一组编号整组作废；
  原有 counter 继续记录接收量，有效量（接收 − 已作废）以 gauge 发布，供事故复盘；
- JSON API：供脚本 / 压测 / 外部系统调用；
- `docker compose up --build` 一键启动。

## 1. 核心语义（与需求逐条对应）

1. **全站总计**：每笔上报事件都使 `gateway_site_requests_total` +1；状态码在 `500..599`
   时 `gateway_site_5xx_total` +1。全站指标与名单无关、永不重置。
2. **每批按同一份名单入账**：一批事件在一次加锁内应用，应用时读取当前名单一次，
   因此整批事件使用同一份名单代次。API 响应会回显该批使用的 `roster_generation`
   以及每个桶的增量归因。
3. **明细归属**：事件路径在当前名单中 → 计入该路径的序列；不在名单中 → 计入永久的
   `route="__other__",route_seq="0"` 桶。
4. **换名单的累加规则**（`POST /api/roster` 整份替换）：
   - 仍在名单内的路径**复用原 `route_seq`**，计数接着累加；
   - 新加入的路径分配**单调递增的新 `route_seq`**，计数从 0 开始；
   - 路径移出后再加入，同样分配**可区分的新序列**（旧序列保留在 `/api/state`
     的 `ledger.series` 历史中，`/metrics` 只导出当前名单 + `__other__`）；
   - 全站总计与 `__other__` 不受换表影响。
5. **超限 / 非法整份拒绝**：名单超过 20 条、含重复路径、空串或非字符串时返回
   `400 {"rejected":true,...,"current":{...原名单...}}`，旧名单与所有计数不变。
   上报批次同样先全量校验再入账，非法批次不会部分写入。
6. **抓取时点一致性**：`/metrics` 处理时在锁内复制出一个 `Snapshot`（名单顺序、
   各序列计数、全站/其他计数、**作废扣减**、时间戳），整份文档只由该快照渲染；
   响应头带 `X-Snapshot-Id` / `X-Roster-Generation` / `X-Snapshot-Time`。网页发起的
   抓取是后端用 `urllib` 对本服务 `/metrics` 的**真实 HTTP GET**，并只解析这一份
   响应体，不与第二次 API 读拼接。抓取循环运行期间上报、换名单、作废均正常；
   每份抓取各自是一个一致快照。后台抓取可**发起 / 暂停 / 继续**，也可"立即抓取一次"。
7. **批次号与误报作废**（`POST /api/void`）：
   - 每个成功批次的回执带单调递增 `batch_id`，网页回执与批次台账都会显示；
   - 值班员提交**一组批次号**作废：整组在一次加锁内校验并生效，**整组扣减同时
     生效**（并发的 `/metrics` 快照要么看到整组扣减、要么完全看不到）；
   - 本进程只保留**最近 1000 个成功批次**的作废明细（`BATCH_RETENTION` 可调）；
     组内遇到**过期或未知编号 → 整组拒绝**，一个都不扣；
   - **重复作废只扣一次**：已作废的批次再次提交是幂等空操作（响应列入
     `already_voided`）；同一组内重复编号自动去重；
   - **扣减沿用当初入账的明细归属**：按批次记录的原归因逐桶扣（全站 / 具体
     `(path, seq)` 序列 / `__other__`）。路径移出再加入后，旧批次的作废只扣
     **旧序列**，不影响新序列；
   - **批次过期后，已扣减的量继续生效**：扣减累计在独立的 void 累加器里，
     批次明细被逐出窗口后不回滚。
8. **接收量与有效量分离**：`/metrics` 原有 `*_total` counter 永远记录接收量
   （作废不扣 counter）；另发 4 个 gauge 供事故复盘：
   `gateway_site_requests_effective` / `gateway_site_5xx_effective`（全站有效）、
   `gateway_route_requests_effective` / `gateway_route_5xx_effective`
   （当前名单各序列 + `__other__` 的有效量）。有效量 = 接收量 − 已作废扣减。

## 2. 目录结构

```
.
├── app.py              # Flask 应用与全部 HTTP 路由（gunicorn 目标 app:app）
├── store.py            # 线程安全账本：批次入账、批次号/作废、名单换表、序列分配、快照
├── metrics_render.py   # 由单个 Snapshot 渲染 Prometheus 文本（counter + effective gauge）
├── scrape.py           # 真实 /metrics 抓取控制器：一次性 / 后台循环 / 暂停 / 解析
├── templates/index.html
├── static/style.css    # 仪表盘样式（无外部 CDN 依赖）
├── static/app.js       # 仪表盘交互（原生 JS）
├── tests/selfcheck.py  # 167 项断言的端到端自测（真实 HTTP，标准库为主）
├── requirements.txt    # Flask / prometheus-client（抓取解析用）/ gunicorn
├── Dockerfile
├── docker-compose.yml
└── .dockerignore
```

## 3. 用 Docker Compose 启动

```bash
docker compose up --build
# 服务：http://localhost:8000
# 仪表盘：http://localhost:8000/
# 指标：  http://localhost:8000/metrics
# 健康：  http://localhost:8000/api/health
```

容器内以 **gunicorn 单 worker + gthread 8 线程**运行（`Dockerfile` 的 CMD）。
单 worker 是刻意的：账本与抓取线程都在进程内存中，多 worker 会各自持有一份账本。
`SCRAPE_BASE_URL` 在 compose 中设为 `http://127.0.0.1:8000`（**基础地址**，服务会
自动补上 `/metrics`），容器内抓取走回环。`BATCH_RETENTION`（默认 `1000`）控制
本进程保留多少个最近成功批次的作废明细。

> 本开发沙箱没有 docker CLI / daemon，且禁止 unprivileged user namespace，
> 因此未能在此环境实际执行 `docker compose up`；等价的生产启动命令
> （`gunicorn --workers 1 --worker-class gthread --threads 8 app:app`）已在本机
> 用 requirements.txt 中锁定的同版本依赖实测通过，详见第 7 节。

## 4. 本地直接运行（不用 Docker）

```bash
python3 -m pip install -r requirements.txt
PORT=8000 python3 app.py          # Flask 开发服务器，threaded=True
```

## 5. HTTP API

所有写接口接收 `Content-Type: application/json`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 网页仪表盘 |
| GET | `/metrics` | Prometheus 指标出口（快照一致，响应含 `X-Snapshot-*` 头） |
| GET | `/api/health` | 健康检查 |
| GET | `/api/state` | 完整状态：全站、`__other__`、当前名单（含 seq/计数/有效量）、全部历史序列、作废台账汇总与最近 50 条批次记录 |
| POST | `/api/report` | 批量上报。body：`{"events":[{"path":"/a","status":200}, ...]}`，也接受裸数组或单对象；单批最多 10000 笔。**回执含 `batch_id`** |
| POST | `/api/void` | 按一组批次号作废误报。body：`{"batch_ids":[12,13]}` 或裸数组；过期/未知编号**整组 400 拒绝**；重复作废幂等只扣一次 |
| POST | `/api/roster` | 整份换名单。body：`{"paths":["/a","/b"]}` 或裸数组；最多 20 条，重复/非法整份 400 拒绝 |
| GET | `/api/scrape/status` | 抓取状态（idle/running/paused）、间隔、最新快照、最近 30 份摘要 |
| POST | `/api/scrape/start` | 发起后台循环抓取，可带 `{"interval": 0.5}`（0.2–300 秒）；paused 时调用即继续 |
| POST | `/api/scrape/pause` | 暂停后台抓取（最近一份快照保留） |
| POST | `/api/scrape/resume` | 继续（等价于不带 interval 的 start） |
| POST | `/api/scrape/once` | 同步执行一次真实 `/metrics` 抓取并返回解析结果与原始文本 |
| GET | `/api/scrape/results` | 最近抓取摘要列表 |
| GET | `/api/scrape/results/<id>` | 某份抓取的完整记录（含原始指标文本） |

### 示例

```bash
# 1) 换一份两条路径的名单
curl -sS -X POST http://localhost:8000/api/roster \
  -H 'Content-Type: application/json' \
  -d '{"paths":["/api/orders","/api/pay"]}'

# 2) 批量上报（同一批共用 gen 1 的名单）
curl -sS -X POST http://localhost:8000/api/report \
  -H 'Content-Type: application/json' \
  -d '{"events":[
    {"path":"/api/orders","status":200},
    {"path":"/api/orders","status":500},
    {"path":"/api/pay","status":503},
    {"path":"/api/unknown","status":404}
  ]}'

# 3) 超限换表（21 条）-> 400，原名单不变
python3 - <<'PY'
import json, urllib.request
body = json.dumps({"paths":[f"/p{i}" for i in range(21)]}).encode()
req = urllib.request.Request("http://localhost:8000/api/roster", data=body,
                             headers={"Content-Type":"application/json"}, method="POST")
try:
    urllib.request.urlopen(req)
except urllib.error.HTTPError as e:
    print(e.code, json.loads(e.read())["error"])
PY

# 4) 发起 / 暂停真实抓取
curl -sS -X POST http://localhost:8000/api/scrape/start -H 'Content-Type: application/json' -d '{"interval":1}'
curl -sS -X POST http://localhost:8000/api/scrape/pause
curl -sS -X POST http://localhost:8000/api/scrape/once

# 5) 压测误报作废：按回执里的一组批次号整组作废
curl -sS -X POST http://localhost:8000/api/void \
  -H 'Content-Type: application/json' \
  -d '{"batch_ids":[2,3]}'
# -> {"ok":true,"voided":[2,3],"already_voided":[],"deducted":{"requests":8,"5xx":4}, ...}

# 6) 重复作废只扣一次（幂等）
curl -sS -X POST http://localhost:8000/api/void -H 'Content-Type: application/json' -d '{"batch_ids":[2]}'
# -> {"ok":true,"voided":[],"already_voided":[2],"deducted":{"requests":0,"5xx":0}, ...}

# 7) 过期 / 未知编号 -> 整组 400 拒绝，一个都不扣
curl -sS -X POST http://localhost:8000/api/void -H 'Content-Type: application/json' -d '{"batch_ids":[1,999]}'
# -> HTTP 400 {"ok":false,"rejected":true,"error":"批次号 [999] 未知（…）。整组拒绝：本组未扣减任何计数"}
```

### 网页演示动线（对应仪表盘 ①~④）

1. **② 维护名单**：填入 `/api/orders`、`/api/pay` 提交（整份生效，gen +1）。
2. **① 批量上报**：用「填入示例批次」连报几批，回执里显示**批次号 #N**；
   下方「③ 批次台账」表格同步列出每批的编号、入账 gen、归属明细、状态。
3. **③ 作废**：点台账行的「选入」把误报批次号填入输入框（可多个），
   点「作废这组批次」；顶部「全站有效请求 / 有效 5xx」卡片与名单表的
   「有效」列立即下降，而接收量卡片（counter）不变。重复作废同一编号
   只扣一次；输入不存在的编号会看到"整组拒绝"。
4. **④ 抓取**：「立即抓取一次」或「发起抓取」，快照面板同时显示
   接收量与有效量，且与同一时点的 counter/gauge 一致。

## 6. Prometheus 指标与告警

```text
# 以下为真实演示输出：名单 ["/api/orders","/api/pay"]，压测混入 3 批
# （每批 4 笔：orders 200/500、pay 503、unknown 404），随后作废批次 #2 #3。
# counter 仍是接收量 12；gauge 是有效量 4（12 - 作废的 8）。
gateway_site_requests_total 12
gateway_site_5xx_total 6
gateway_site_requests_effective 4
gateway_site_5xx_effective 2
gateway_route_requests_total{route="/api/orders",route_seq="1"} 6
gateway_route_requests_total{route="/api/pay",route_seq="2"} 3
gateway_route_requests_total{route="__other__",route_seq="0"} 3
gateway_route_5xx_total{route="/api/orders",route_seq="1"} 3
gateway_route_5xx_total{route="/api/pay",route_seq="2"} 3
gateway_route_5xx_total{route="__other__",route_seq="0"} 0
gateway_route_requests_effective{route="/api/orders",route_seq="1"} 2
gateway_route_requests_effective{route="/api/pay",route_seq="2"} 1
gateway_route_requests_effective{route="__other__",route_seq="0"} 1
gateway_route_5xx_effective{route="/api/orders",route_seq="1"} 1
gateway_route_5xx_effective{route="/api/pay",route_seq="2"} 1
gateway_route_5xx_effective{route="__other__",route_seq="0"} 0
# 辅助 gauge：gateway_roster_size 2 / gateway_roster_generation 1 /
#           gateway_snapshot_timestamp_seconds <unix 秒>
```

- `*_total`（counter）：接收量，只增不减，作废不影响 —— 告警主指标语义不变。
- `*_effective`（gauge）：有效量 = 接收量 − 已作废扣减，供事故复盘；
  扣减按当初入账归属逐桶进行，路径移出再加入后旧批次只影响旧序列
  （旧序列不导出，但其扣减仍计入全站有效量）。

建议告警（与"靠全站请求数和 5xx 数"的定位一致）：

```promql
# 全站请求速率（确认流量在）
sum(rate(gateway_site_requests_total[5m]))

# 全站 5xx 速率
sum(rate(gateway_site_5xx_total[5m]))

# 5xx 错误率 > 5% 持续 5 分钟
sum(rate(gateway_site_5xx_total[5m]))
  / sum(rate(gateway_site_requests_total[5m])) > 0.05
```

复盘时用 gauge 看剔除压测误报后的真实水位：

```promql
gateway_site_requests_effective
gateway_site_5xx_effective
  / clamp_min(gateway_site_requests_effective, 1)   # 有效 5xx 占比
sum by (route) (gateway_route_requests_effective)   # 当前名单 + __other__ 有效分布
```

排障时把关注路径提交进名单，即可在 `gateway_route_*` 中按 `route` / `route_seq`
查看明细；若某路径经历过"移出再加入"，用 `route_seq` 区分新旧序列，避免计数器
重置/合并造成的速率抖动。

## 7. 自测与实测结果

自测脚本 `tests/selfcheck.py` 对**正在运行的真实服务**发 HTTP 请求（含真实抓取、
并发压测），覆盖：健康与页面、两阶段批次归因、换名单的延续/新序列/旧序列留存、
清空与重新加入的 seq 区分、21 条超限与重复/非法整份拒绝、非法批次原子性、
`/metrics` 文本与标签、快照响应头与正文代次一致、`scrape/once`、后台 start/pause、
以及本轮新增的作废语义——

- 回执批次号递增、`/api/state` 台账与有效量不变式（有效 = 接收 − 已作废）；
- **整组作废**：counter 不变、有效量精确回落、void 台账累加、批次记录置已作废；
- **重复作废只扣一次**（幂等）、组内重复编号去重、数字字符串编号兼容；
- **整组拒绝**：未知编号 / 过期编号 / 空数组 / 非数组 / 布尔 / 0 / 非数字串，
  且混入合法编号时合法编号也不被扣减；
- **换名单交互**：路径移出再加入后，旧批次作废只扣旧序列（`ledger.series` 可见），
  新序列计数与导出完全不受影响，旧序列不再导出；
- **批次过期**：灌入 1010 个批次把目标批次挤出 1000 窗口后，过期编号整组拒绝、
  已扣减的量继续生效（void 累加器不回滚）、gauge 与 state 一致；
- **并发原子性**：4 线程（上报 + 换名单 + 成对作废 + 高频抓 `/metrics`）4 秒，
  零 API 错误；每份文档头/正文代次一致、`0 ≤ 有效 ≤ 接收`、
  `(接收−有效)` 奇偶不变（整组扣减同时生效的直接证据）、5xx 差值恒定。

本次交付前在本沙箱实测：

| 验证项 | 命令 / 方式 | 结果 |
| --- | --- | --- |
| Python 语法 | `python3 -m py_compile app.py store.py metrics_render.py scrape.py tests/selfcheck.py` | 通过 |
| 依赖干净安装（等同 Dockerfile 的 `pip install -r requirements.txt`） | 全新 venv 安装锁定版本 | Flask 3.1.3 / prometheus-client 0.26.0 / gunicorn 23.0.0 安装成功 |
| 端到端 167 项断言（Flask 开发服务器，`python app.py`） | `python3 tests/selfcheck.py` | **167 passed, 0 failed，ALL CHECKS PASSED**（含 prometheus 解析器校验；新-server 与复用-server 各跑一遍均通过） |
| 端到端 167 项断言（Dockerfile 等价生产命令：gunicorn 23.0.0 `--workers 1 --worker-class gthread --threads 8`，且带 `SCRAPE_BASE_URL` 环境变量） | 同脚本打 `http://127.0.0.1:8001` | **167 passed, 0 failed**（验证嵌套自抓取在 gthread 下无死锁、基础地址自动补 `/metrics`） |
| 前端交互（jsdom 24 真实加载 `index.html` + `app.js`，桥接 fetch 打活服务） | `node /tmp/jscheck/dom_smoke.mjs` | **20/20 通过，0 页面脚本错误**：回执显批次号、台账行选入、作废后有效卡片降 3 而接收不变、未知编号整组拒绝提示、抓取面板显有效量 |
| 前端语法 | `node --check static/app.js` | 通过；JS 引用的 47 个元素 ID 与 HTML 全部对得上 |
| 网页动线手工验证（curl 模拟 ①~④） | 换名单 → 报 3 批 → 作废 #2 #3 → 重复作废 → 未知编号 → `/metrics` | 回执批次号 #1/#2/#3；作废扣 8/4；重复作废扣 0；`[1,999]` 整组 400；counter 12 不变、effective 4/2 |
| Compose YAML | PyYAML 解析 `docker-compose.yml` | 合法，服务/端口/健康检查/`BATCH_RETENTION` 结构正确 |
| 服务日志 | 自测期间扫描 gunicorn / Flask 日志 | 无 traceback、无 500（预期的 400 拒绝均为测试断言） |

复现：

```bash
# 终端 A
docker compose up --build        # 或：pip install -r requirements.txt && python3 app.py
# 终端 B
python3 tests/selfcheck.py --base-url http://127.0.0.1:8000
```

## 8. 已知限制 / 未完成项

- **未在本机执行 Docker Compose**：沙箱无 docker/podman/containerd 二进制与
  daemon，且 `unshare -Urn` 被拒（无法 rootless 容器）。Dockerfile 与
  compose 文件已按规范编写并做 YAML/命令等价验证，镜像构建与 `compose up`
  需在有 Docker 的环境（或评审环境）中执行；应用本身已用与镜像内相同的
  Python 3.11、锁定依赖和 gunicorn 启动参数实测通过。
- 状态为**进程内存态**：容器重启 / 多 worker 会丢失或分裂账本（已用单 worker
  规避）。作废明细本就是"本进程最近 1000 个成功批次"，重启后批次号从 1 重新
  计数、旧编号全部视为未知。任务未要求持久化；如需跨重启保留，可后续加
  SQLite/Redis 快照。
- 作废**不可撤销**：没有"恢复批次"接口（误作废只能重新上报对冲）；作废操作
  无审计日志与鉴权，定位为内网排障小工具，生产使用应放到反向代理之后并加认证。
- 过期批次（超出最近 1000 个成功批次）不能再作废，只能凭全站/其他的有效量
  与 void 台账做人工复盘；窗口大小可用 `BATCH_RETENTION` 调整。
- 无鉴权与 TLS：compose 直接暴露 8000 端口。
- 明细导出只含**当前名单（≤20）+ `__other__`**；历史序列（含已移出路径的旧 seq
  及其作废扣减）可通过 `GET /api/state` 的 `ledger.series` 查看，抓取记录保留
  最近 30 份，`/api/state` 内嵌最近 50 条批次记录。
- 后台抓取间隔下限 0.2s、记录保留 30 份、单批上限 10000 笔、单次作废编号上限
  10000 个、请求体上限 8 MiB，均为演示量级的保护值。
