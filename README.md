# Gateway Log Compactor — FastAPI 单进程在线 SQLite 压实 API

历史日志被 `DELETE` 后，SQLite 文件不会自动缩小：删掉的页进入 freelist，
所以“库没变小”。本服务在**不停机、不阻止追加**的前提下，用
`VACUUM INTO` 做一份紧凑整库，再通过一个**毫秒级的短暂停写窗口**追平增量并
原子换库；同时提供按编号区间的 NDJSON 流式读取、旧库快照租约/延迟回收、
manifest 重启定位，以及带大量空闲页的样库。

---

## 1. 需求对照

| 要求 | 实现 | 实测/自测 |
| --- | --- | --- |
| FastAPI 单进程在线压实 API | `app/main.py` + 单个 uvicorn 进程（compose 不显式开 worker） | uvicorn 实进程自测 |
| 带一份有空闲页的样库 | `sample/gateway.sample.db`（12 万行写入、删 10.8 万行、不 VACUUM）；`app/seed.py` 可再生成；首启自动复制 | `file=33,546,240 B`，`freelist=7,335` 页（约 30 MB 空闲） |
| 日志只经该服务追加 | 运行期唯一写入口 `POST /logs`；刻意不提供 update/delete API | — |
| 按编号区间流式读取 | `GET /logs/stream?from_id=&to_id=&chunk_size=`，输出 NDJSON，响应头带 `X-Db-Generation`/快照水位 | 区间断言通过 |
| 历史日志按时间节奏回放 | `GET/POST /logs/replay?from_id=&to_id=&speed=1..10`，按 `(ts,id)` 排序的 NDJSON，相邻间隔 `ts差/speed` 且从上一条发完起算；卡住不补发；不持读事务/租约、内存定界；快照水位保证不混新日志，keyset 翻页保证换库不漏行 | 新增 `scripts/replay_selftest.py` **27 项断言全部通过**；样库实测间隔误差约 1 ms |
| 压实期间照常追加 | 整库复制 `VACUUM INTO` 在写闸门之外进行；WAL 允许复制时并发写；另有 `live_delay_ms` 演示窗口 | 14 条“压实中”追加全部 201，且 `delta_rows=14` |
| 换库后所有已确认写入可查 | 写闸门 + “水位之后按 id 补增量” + 顺序保证 | 每个确认 id 换库/重启后均可读，流区间 id 连续 |
| 交接可短暂停写，整库复制不占这段时间 | 阶段 `copy`（整库 `VACUUM INTO`，写照常）→ 阶段 `handoff`（仅暂停写、补增量、量字节、写 manifest、换指针） | 实测整库 copy 与 `handoff_pause_seconds` 分别在回执中；典型停写 20–70 ms |
| 主库文件确实变小才换库 | 严格 `candidate_bytes < before_bytes`（可再加 `min_savings_bytes`）；等大/变大一律不换 | 首次压实 `33,546,240 → 3,354,624` 才换；已紧凑库二次压实得到等大文件，状态 `skipped/candidate_not_smaller` |
| 回执给换库前后字节数 | `GET /admin/compactions/{id}` 给出 `size_before_bytes`、`size_after_bytes`、`compacted_copy_bytes` 等 | 见下方真实回执 |
| 已开始查询从原快照读完 | 每个流持有一个 `ReaderLease` + 一个 `BEGIN` 读事务，钉住所在 generation 的 WAL 快照 | 慢流跨二次换库仍读满 14 行原区间 |
| 旧库标“待回收”，最后旧查询结束后释放占用 | generation 状态 `active → pending_reclamation → reclaimed`；引用计数归零即关连接，默认同时 unlink 旧库文件（设 `RECLAIM_DELETE_FILES=false` 可只释放句柄、保留文件） | `/proc/<pid>/fd` 实证：pending 时旧库 fd 在，读完变 reclaimed 后 fd 消失且文件已删；断连也会释放 |
| 换库前失败，原库继续服务，新日志照旧 | 任何换指针前异常 → 回执 `failed`、删候选、写闸门恢复；manifest/指针未动 | 注入 `before_switch` 故障：原 G3 仍 active，故障窗口及之后追加均可读 |
| 重启只打开最后启用的库 | `data/manifest.json` 原子写（tmp+fsync+rename+目录 fsync），启动只打开其中 `active_db` | 杀进程重启后 generation id 一致；fd 扫描无其它 generation；启动日志有 `STARTUP_OPEN source=manifest` |
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`（含 healthcheck、数据卷、可选 demo profile） | YAML 解析/entrypoint 语法已验；**本沙箱无 docker daemon，未能实跑 `compose up`**（见“未完成项”） |
| 附演示压实中追加的请求 | `scripts/demo_requests.sh`（curl+jq）、`scripts/demo_requests.py`（标准库，compose demo profile）、`demo/requests.http` | 已对真实服务跑通并贴出输出 |

---

## 2. 快速开始

### 2.1 Docker Compose（目标运行方式）

```bash
docker compose up --build
# 服务在 http://127.0.0.1:8000 ，首次启动自动把带空闲页的样库复制到 ./data/gateway.db
```

另开终端跑“压实中追加日志”的演示：

```bash
BASE=http://127.0.0.1:8000 bash scripts/demo_requests.sh
```

或用 compose 的一次性 demo 服务（自动等 healthcheck，跑同一个流程）：

```bash
docker compose --profile demo up --build demo
```

常用环境变量（在 `docker-compose.yml` 里改）：

- `RECLAIM_DELETE_FILES=false`：保留被替换下来的 generation 文件便于审计；默认 `true`——最后一个旧查询结束后关闭句柄并 `unlink` 旧库文件，真正回收磁盘。无论何值，锁/句柄都会释放。
- `ENABLE_FAULT_INJECTION=true`：打开 `force_swap` / `fault` 测试钩子（默认关）。

### 2.2 不用 Docker 的本地运行

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt   # 自测需要 httpx
# 首次启动若 ./data/gateway.db 不存在，会优先复制 sample/gateway.sample.db；
# 样库文件已随仓库提供，也可用下面命令重新生成：
.venv/bin/python -m app.seed --rows 120000 --keep 12000
DATA_DIR=./data .venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

跑端到端自测（会自己建临时样库、起真实 uvicorn 子进程、杀/重启）：

```bash
.venv/bin/python scripts/selftest.py
```

---

## 3. HTTP API

| 方法/路径 | 说明 |
| --- | --- |
| `POST /logs` | 追加一条日志，JSON：`message`（必填）、`level/gateway/method/path/status/client_ip/latency_ms/request_id/extra` |
| `GET /logs/{id}` | 按主键查一条（响应附 `_generation`） |
| `GET /logs/stream?from_id=1&to_id=100&chunk_size=500&chunk_delay_ms=0` | 编号区间 NDJSON 流；`to_id` 缺省为快照内 `MAX(id)`；响应头给出钉住的 generation 与快照水位 |
| `GET/POST /logs/replay?from_id=&to_id=&speed=1..10[&batch_size=]` | **按日志时间节奏回放**：按 `(ts,id)` 排序输出 NDJSON；相邻两条等待 `ts差/speed` 秒、从上一条发完起算，发送卡住后不补发；受理时定水位，不混受理后的新日志；翻页短租约，等待/发送不占读事务或代租约，换库不漏行。兼容别名 `/replay`、`/api/replay`、`/api/logs/replay` 与参数 `start_id/end_id/rate` |
| `POST /admin/compact` | 启动压实任务，默认返回 `202 {compaction_id, receipt_url}`；加 `?wait=true` 则阻塞到完成并直接返回完整回执 |
| `POST /compact` | 等价于 `/admin/compact?wait=true` 的便捷别名，同步返回最终回执 |
| `GET /admin/compactions` / `/{id}` | 压实列表 / 完整回执 |
| `GET /admin/generations` | 各代库的 `status/readers/file_bytes/db_path` |
| `GET /admin/stats` | 当前库行数、id 区间、`freelist_pages`、主文件/WAL 字节数等 |
| `GET /healthz` | 健康与当前 generation |

`POST /admin/compact` 可选 JSON 字段：

- `live_delay_ms`（0–30000）：整库复制完成后额外等待，期间追加完全开放——这是让“压实中追加”可稳定复现的演示钩子。
- `min_savings_bytes`：除“严格变小”外，再要求至少节省的字节数。
- `force_swap`（仅 `ENABLE_FAULT_INJECTION=1` 时生效）：绕过变小门槛，用于在已经紧凑的库上测试跨换库的慢查询回收。
- `fault`（同上开关）：如 `"before_switch"`，在写 manifest/换指针前注入失败。

最快的一组手工请求：

```bash
curl -s localhost:8000/admin/stats | jq '{main_file_bytes,freelist_pages}'
curl -s -X POST localhost:8000/admin/compact -H 'Content-Type: application/json' \
     -d '{"live_delay_ms":5000}' | jq .
# 立刻、反复地：
curl -s -X POST localhost:8000/logs -H 'Content-Type: application/json' \
     -d '{"message":"mid compaction"}' | jq .
# 取回执：
curl -s localhost:8000/admin/compactions/<cid> | jq .
# 按编号区间流式核对：
curl -N 'localhost:8000/logs/stream?from_id=120001&to_id=120020'
```

慢查询钉住旧库的手工演示（需要以 `ENABLE_FAULT_INJECTION=true` 启动）：

```bash
# 终端 A：慢慢读，记下响应头 x-db-generation
curl -i -N 'localhost:8000/logs/stream?from_id=1&chunk_size=1&chunk_delay_ms=2000'
# 终端 B：
curl -X POST localhost:8000/admin/compact -H 'Content-Type: application/json' -d '{"force_swap":true}'
watch -n .5 'curl -s localhost:8000/admin/generations | jq ".generations[]|{id:.generation_id,status,readers}"'
# 旧代先 pending_reclamation/readers>=1，A 读完后变 reclaimed/readers=0
```

#### 回放 API：按原来的报错节奏试跑告警规则

```bash
# 样库保留行 108001..120000，相邻 ts 约差 7s；10 倍速下约每 0.7s 到一条
curl -sN 'localhost:8000/logs/replay?from_id=108001&to_id=108006&speed=10'

# 给每行打到货墙钟，直接看发送间隔（无需 jq）：
curl -sN 'localhost:8000/logs/replay?from_id=108001&to_id=108006&speed=10' \
  | while IFS= read -r l; do printf '%s %s\n' "$(date +%H:%M:%S.%3N)" "$l"; done

# 带间隔/期望值对照的演示脚本（curl+jq）：
BASE=http://127.0.0.1:8000 bash scripts/demo_replay.sh
# 纯标准库版本（compose replay-demo profile 用的就是它）：
BASE=http://127.0.0.1:8000 SPEED=10 N=5 python3 scripts/demo_replay.py

# POST JSON 与别名参数（start_id/end_id/rate）等价：
curl -N -X POST localhost:8000/logs/replay -H 'Content-Type: application/json' \
     -d '{"start_id":108001,"end_id":108006,"rate":10}'
```

Docker Compose 下看间隔示例：

```bash
docker compose up --build                                   # 终端 1
docker compose --profile replay-demo up --build replay-demo # 终端 2
```

参数与输出约定：

- `from_id`（默认 1）、`to_id`（默认=受理时已提交的 `MAX(id)`）；编号倒置返回 400，
  `speed` 超出 `[1,10]` 或不可解析返回 422。
- `speed` 可取 1～10 的数（含小数，如 `2.5`）；`batch_size`（别名
  `chunk_size/page_size`，默认 200、上限 10000）是 keyset 翻页大小。
- 响应是 `application/x-ndjson`，每行一个日志对象（与 `/logs/stream` 同构），
  按 `ts ASC, id ASC` 排序；响应头带 `X-Replay-Snapshot-Max-Id`、
  `X-Replay-Effective-To-Id`、`X-Replay-Total-Rows`、
  `X-Replay-Accepted-Generation`。
- 第一条立即发；之后第 i 条的等待为 `(ts[i]-ts[i-1])/speed` 秒，计时起点是
  **上一条 `send` 实际完成、生成器被恢复的时刻**。发送卡住多久，整条节奏就
  整体后移多久，服务端不维护“绝对时刻表”，因此恢复后不会把欠的条数瞬间补发。

回放期间的并发/资源保证（实现见 `app/replay.py`，设计见 4.4）：

- **不混新日志**：受理瞬间读一次已提交高水位 W，查询固定 `id <= min(to_id,W)`；
  受理后追加的行 id 更大，天然被排除。
- **换库不漏行**：按 `(ts,id)` keyset 有限翻页，每页重新取当前 active 代的短租约；
  压实的水位增量保证新库含全部 `id <= W`，keyset 不跳不重。
- **不占读事务/代租约等待和发送**：租约与 `BEGIN` 只活在单次取页函数内，取完即
  关闭；sleep 与 `yield/send` 期间 `/admin/generations` 里 `readers=0`，旧代可在
  回放进行中被立即回收/删文件。
- **内存不随总行数增长**：同一时刻只驻留一页（≤ `batch_size` 行）+ 当前一行 JSON。

---

## 4. 压实与一致性设计

### 4.1 组件（`app/db.py`、`app/jobs.py`、`app/runtime.py`）

- **`Generation`**：一代 SQLite 文件（初始 `data/gateway.db`，之后
  `data/generations/<compaction-id>.db`），带状态与读者计数。
- **`WriteGate`**：条件变量实现的写闸门。追加 `enter() → 读 current →
  INSERT/提交 → leave()`；交接时 `with gate.pause()` 置暂停并等待在飞追加
  全部结束。暂停后到达的追加阻塞等待，换库后在**新库**上执行，不会失败。
- **`ReaderLease` / `Registry`**：每个区间流（以及 `{id}`、`stats` 短查询）
  先在当前 generation 上计数 +1，拿独立连接执行 `BEGIN`，在同一读事务里读完
  整个快照。换库时旧代置 `pending_reclamation`；最后一个 lease 关闭时关闭连接、
  置 `reclaimed`；默认随后 unlink 旧代的 db/wal/shm（可用
  `RECLAIM_DELETE_FILES=false` 改为保留文件）。
- **`manifest.json`**：`{active_db, generation_id, enabled_at, ...}`，
  `tmp + fsync + os.replace + 目录 fsync` 原子落盘，是重启时唯一的开库依据。

### 4.2 压实阶段（回执中的 `phase`）

1. `copy`（写照常）：在旧库连接上执行 `VACUUM INTO 'generations/<id>.db'`。
   它直接产出**已压实的紧凑整库**和一致性快照；WAL 模式下并发追加不被阻止
   （已用并发实验验证：复制期间 63 次追加无错误）。随后
   `integrity_check`、读候选库 `MAX(id)` 得到快照水位 W。
2. `live_delay`（仅演示/测试）：仍然完全可写。
3. `handoff`（短暂停写）：
   - `WriteGate.pause()`，等所有在飞追加提交完；
   - 对旧主文件做一次 best-effort `wal_checkpoint(PASSIVE)`，量
     `size_before_bytes`；
   - `ATTACH` 候选库，`INSERT INTO cand.access_logs SELECT * FROM
     main.access_logs WHERE id > W`（单事务），并同步
     `sqlite_sequence`；
   - 候选库 `wal_checkpoint(TRUNCATE)` + `integrity_check`，量
     `size_after_bytes`；
   - **字节门槛**：`size_after < size_before`（且满足可选最小节省）才继续，
     否则状态 `skipped`、删候选、放写，仍服务旧库；
   - 原子写 manifest → `Registry.activate()` 换当前代指针、旧代置
     `pending_reclamation`/立即回收无读者的旧代；
   - 退出暂停上下文，等待中的追加自动在新库继续。

整库复制的耗时记在 `copy_seconds`，停写窗口单独记在
`handoff_pause_seconds`，二者不重叠。

### 4.3 失败/崩溃矩阵

| 时机 | 行为 |
| --- | --- |
| `VACUUM INTO`/校验失败 | 回执 `failed`，候选删除；从未动闸门暂停/manifest/指针，旧库继续 |
| 演示窗口后、暂停前注入失败 | 同上，写从未暂停 |
| 暂停内增量/校验失败（含自测的 `before_switch`） | 上下文管理器保证恢复 `paused=False` 并唤醒追加；候选删除；manifest/指针未变 |
| manifest 写/rename 失败 | 未换内存指针；旧 manifest 仍指向旧库；旧库继续 |
| manifest rename 后、内存换指针前进程崩溃 | 重启按新 manifest 打开候选库；增量事务在写 manifest 之前已提交，不丢确认写 |
| 换指针之后 | 新追加进新库；旧库按读者租约延迟回收 |

> 说明：本服务是单进程协作式设计，没有做 `kill -9`/断电级注入；上述顺序
> 保证来自“先提交增量 → 再持久化 manifest → 最后改内存指针”。

### 4.4 回放 API 的一致性与节奏设计（`app/replay.py`）

`/logs/replay` 与 `/logs/stream` 的租约策略**刻意不同**：回放可能持续几分钟，
不能在整个 sleep/慢发送期间钉住一个 WAL 快照和代租约。

1. **受理水位**：端点先在线程池里用一个短租约 + `BEGIN` 读
   `MAX(id)`/`COUNT(*)`，随后立即 `lease.close()`。SQLite 单写者 +
   AUTOINCREMENT 保证该水位以下是完整的已提交前缀。
2. **定界集合**：整个回放只查 `id BETWEEN from_id AND effective_to`，
   `effective_to=min(to_id, W)`（不传 `to_id` 时就是 W）。受理后的追加 id 都
   大于 W，因此不会混入。
3. **`(ts,id)` keyset 翻页**：
   `… AND (ts > ? OR (ts = ? AND id > ?)) ORDER BY ts,id LIMIT ?`，
   首页无游标。总序 `(ts,id)` 唯一确定，跨代重建后数据逐行一致，不跳不重。
   本服务写出的 `ts` 全部是定宽 UTC ISO-8601（微秒、`+00:00`），文本序即时间序。
4. **每页短租约**：`fetch_replay_page()` 内部 `acquire_reader() → BEGIN →
   SELECT … LIMIT → row_to_obj → finally lease.close()`。若取页途中发生换库，
   旧代进入 `pending_reclamation/readers≥1`，页结束释放时由
   `release_reader()` 顺带完成回收；若换库时本就没有回放读者（sleep/发送阶段），
   旧代在换库瞬间直接 `reclaimed`。
5. **节奏与反补发**：异步生成器在 `yield` 恢复后（Starlette `await send()`
   完成后才会再次调用 `__anext__`）采样 `prev_sent_done_at`，下一条等待
   `gap - (now - prev_sent_done_at)`（跨页取页耗时被补偿，正常为亚毫秒）。
   发送卡住的时间发生在锚点采样**之前**，不形成“欠账”，所以恢复后第一条仍只等
   一个完整 scaled gap，之后每条同理，绝不连补发。
6. **断连**：等待按 ≤250 ms 切片并轮询 `Request.is_disconnected()`；断连/取消时
   生成器退出，没有任何租约需要响应层兜底释放。

---

## 5. 样库

`sample/gateway.sample.db` 由 `app/seed.py` 确定性生成（固定随机种子）：

- 建 `access_logs`（AUTOINCREMENT 主键 + ts/level/status/gateway 索引）；
- 插入 120,000 行仿真网关日志；
- 删除较早的 108,000 行（保留 12,000 行），**不执行 VACUUM**。

实测：

```
file_bytes=33,546,240  page_count=8190  freelist_count=7335
free_bytes_estimate=30,044,160  rows_remaining=12000
```

需要其它尺寸：`python -m app.seed --rows 200000 --keep 20000 --force`。

---

## 6. 实测结果（2026-11-26，本工作区）

### 6.1 端到端自测 `scripts/selftest.py`

自测在 `/tmp/gc-selftest-*` 建 3 万行/留 5 千行的小库，起真实 uvicorn
子进程，共 **51 项断言全部通过**：

```
=== 3. compaction with appends during live copy window ===
  PASS  job status swapped
  PASS  receipt says swapped=true
  PASS  new file strictly smaller            [8249344 -> 1380352]
  PASS  handoff pause was brief (<2s)        [0.0665s]
  PASS  all live-window appends caught as delta [delta=14 expected=14]
  PASS  every acknowledged during-compaction id is readable
  PASS  post-swap stream has contiguous appended ids
  PASS  manifest file persisted with G2

=== 4. slow query pinned to old snapshot + reclamation ===
  PASS  old G2 pending_reclamation while query runs [readers=1]
  PASS  old G2 file still held open (occupancy)
        [fds=['.../generations/cmp-....db', '...-shm', '...-wal']]
  PASS  old query reads full original range to the end [got 14 rows]
  PASS  G2 reclaimed after last old query ended
  PASS  G2 old db files unlinked by reclamation
  PASS  G2 file descriptor released after reclamation [fds=[]]

=== 4b. client disconnect releases the reader lease ===
  PASS  reader count drops to 0 after client disconnect [readers=0]

=== 5. failure before swap keeps old DB serving ===
  PASS  faulted job marked failed
        [RuntimeError: injected failure immediately before manifest/switch]
  PASS  active generation unchanged after failure
  PASS  failed candidate file removed
  PASS  log 30019/30020/30021 readable on original DB

=== 6. shrink-gate rejection does not swap ===
  PASS  oversized threshold -> skipped [savings_below_min_savings_bytes]
  PASS  G3 still active after skip

=== 7. restart opens only the last enabled database ===
  PASS  active generation id restored from manifest
  PASS  all acknowledged writes survive restart
  PASS  full stream row count matches stats [stream=5023 stats=5023]
  PASS  no other generation DB is opened after restart [others=[]]
  PASS  startup log records manifest-only open

RESULT: ALL 51 CHECKS PASSED
```

注意：第 4 节的“第二次压实”使用了 `force_swap` 测试钩子——因为第一次压实后
库已经紧凑，自然二次压实的候选文件与现库**等大**，严格变小门槛会正确地
拒绝换库（实测回执 `status=skipped, reason=candidate_not_smaller,
1380352 == 1380352`），所以需要钩子人为制造一次换库来测回收生命周期。

### 6.2 curl 演示真实回执（正式样库）

`bash scripts/demo_requests.sh`（10 条压实中追加）的关键输出：

```
before: row_count=12000 max_id=120000 freelist_pages=7335
        main_file_bytes=33546240
  appended id=120002 ... id=120011   # 全部发生在 phase=live_delay
receipt:
  status=swapped, swapped=true
  size_before_bytes=33546240
  compacted_copy_bytes=3342336
  size_after_bytes=3354624
  snapshot_watermark_id=120001
  delta_rows=10, final_rows=12011
  copy_seconds=0.0684
  handoff_pause_seconds=0.0501
✔ swapped: main DB 33546240 -> 3354624 bytes
✔ all 10 acknowledged writes streamed back
after: freelist_pages=0 main_file_bytes=3354624
```

回收删文件（现已设为默认）也单独实测过：无读者的旧代在换库瞬间输出
`generation gen-base-... files unlinked`，`data/gateway.db{,-wal,-shm}`
被删除；慢查询场景则在最后一个旧流结束后删除（自测有断言）。数据目录只剩
manifest、receipts 与 `generations/` 中的当前库。

### 6.3 回放 API 自测与实测（2026-11-27）

新增 `scripts/replay_selftest.py`：自建带**受控时间戳**（ts 序与 id 序故意不
一致、含同一时刻并列）的临时库，起真实 uvicorn 子进程，并在进程内直接驱动
异步生成器/ASGI 响应，共 **27 项断言全部通过**：

```
=== A. keyset pages bounded, complete and correctly ordered ===
  PASS  snapshot watermark equals seeded row count
  PASS  every page <= batch size                      [sizes=[3,3,...,3]]
  PASS  keyset covers every id exactly once in (ts,id) order

=== B. stalled send does not cause burst catch-up (generator level) ===
  PASS  first gap after an 0.8s send stall is still the full scaled gap (~0.1s)
        [wait_after_stall=0.100s ...; an absolute schedule would emit immediately]
  PASS  following gap also stays full (no burst补发)  [next_gap=0.100s]

=== C. real StreamingResponse with a blocking ASGI send never burst-resends ===
  PASS  ASGI send completed 4 bodies [gaps=[0.901, 0.100, 0.100]]
  PASS  post-block send gaps are both the full scaled gap
        (0.901s 的第一个间隔含 0.8s 被卡住的 send；卡后两条仍是完整 0.1s)

=== D. HTTP ordering, headers, validation and aliases ===
  PASS  HTTP replay order is exactly (ts,id)
  PASS  speed=0 / 10.1 / abc -> 422 ; to<from -> 400
  PASS  alias path + start_id/end_id/rate works
  PASS  POST JSON replay works

=== E. real-HTTP inter-arrival intervals track ts_delta/speed ===
  PASS  all inter-arrival gaps match ts_delta/speed within tolerance
        [0.000/exp 0.000; 0.100/exp 0.100; 0.100/exp 0.100; ...]

=== F. no lease during waits; swap + appends keep range exact ===
  PASS  all generations show readers=0 while replay paces
  PASS  force compaction swapped during replay
  PASS  old generation reclaimed WHILE replay still running
  PASS  replay delivered the full acceptance range in order across swap [n=24]
  PASS  rows appended after acceptance are NOT mixed into replay [appended=25,26]
  PASS  both post-acceptance appends are durable/readable

RESULT: ALL 27 REPLAY CHECKS PASSED
```

服务端日志可直接看到换库插在 5.76 s 的回放中间、旧代以 `readers=0` 回收：

```
INFO compactor.replay: replay accepted: ids 1..24 (watermark=24, rows=24) speed=2x batch=3
INFO compactor.db: SWAP old=gen-base-... -> new=gen-0f84584b28; old status=reclaimed readers=0
INFO compactor.replay: replay finished: emitted=24 rows in 5.763s ...
```

对随附样库（真实 7 s 间隔）跑 `scripts/demo_replay.py` 的结果：

```
+0.003s id=108001 ... first record sent immediately
+0.743s id=108002 ... actual gap 0.740s | expected 0.739s
+1.463s id=108003 ... actual gap 0.720s | expected 0.720s
+2.076s id=108004 ... actual gap 0.613s | expected 0.612s
+2.858s id=108005 ... actual gap 0.782s | expected 0.781s
rows=5 paced span actual=2.855s expected=2.852s mean_abs_interval_error=0.001s
```

原有 `scripts/selftest.py` 在加入回放功能后复跑仍为
**ALL 51 CHECKS PASSED**，无回归。

---

## 7. 配置

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `<repo>/data` | SQLite、manifest、receipts、generations 的根目录 |
| `DB_FILENAME` | `gateway.db` | 无 manifest 时的初始库文件名 |
| `RECLAIM_DELETE_FILES` | `true` | 最后一个读者结束后是否 unlink 旧代 db/wal/shm；`false` 则只释放句柄、保留文件 |
| `ENABLE_FAULT_INJECTION` | `false` | 是否接受 `force_swap`/`fault` |
| `MAX_DELAY_MS` | `30000` | 演示延迟参数上限 |
| `SAMPLE_ROWS` / `SAMPLE_KEEP` | `200000` / `20000` | 首启自动生成样库时的规模（优先复制随附样库） |

---

## 8. 目录结构

```
app/
  config.py      # 环境变量/路径
  db.py          # schema、连接、WriteGate、Generation/Registry/ReaderLease、manifest
  jobs.py        # 压实状态机与回执
  replay.py      # 回放：受理水位、(ts,id) keyset 短租约翻页、节奏/反补发异步生成器
  schemas.py     # pydantic 模型
  seed.py        # 空闲页样库生成器（python -m app.seed）
  main.py        # FastAPI 路由与 lifespan（含 /logs/replay）
scripts/
  selftest.py        # 51 项压实/生命周期端到端断言（真实 uvicorn 子进程）
  replay_selftest.py # 25 项回放断言：排序/节奏/反补发/不持租约/换库不丢不混
  demo_requests.sh   # curl+jq 演示：压实中追加
  demo_requests.py   # 纯标准库同名演示（compose demo profile）
  demo_replay.sh     # curl 演示：每行盖到货墙钟，直接看回放间隔
  demo_replay.py     # 纯标准库间隔对照演示（compose replay-demo profile）
demo/requests.http   # 可逐条发送的 HTTP 请求集合（含 2c–2f 回放示例）
docker/entrypoint.sh # 空数据卷首启复制样库
sample/gateway.sample.db # 随附的带空闲页样库（约 32 MB）
Dockerfile / docker-compose.yml / requirements*.txt
```

---

## 9. 未完成项 / 已知限制（如实说明）

1. **本沙箱没有 docker / docker daemon**（`which docker podman nerdctl`
   均为空、无 `/var/run/docker.sock`、无 sudo），因此
   **`docker compose up --build` 与
   `docker compose --profile replay-demo up replay-demo` 未在本环境实际执行**。
   已完成的替代验证：`docker-compose.yml` 通过 YAML 解析（含新增
   `replay-demo` 服务）、`docker/entrypoint.sh` 通过 `sh -n`，镜像实际启动命令
   （单进程 `uvicorn app.main:app --host 0.0.0.0 --port 8000`）已用等价 Python
   环境反复实跑：原 51 项自测、新增 25 项回放自测全部通过，并用真实样库跑出
   毫秒级间隔对照。仍建议在有 Docker 的机器上补一次
   `docker compose up --build` 与两个 profile 的冒烟。
2. **无鉴权 / TLS**：`/admin/*` 是运维接口，默认按可信内网设计；上线应加
   网关鉴权或网络隔离。
3. **刻意单进程**：写闸门、generation 引用计数和压实任务都是进程内原语，
   不能开多个 uvicorn worker 或多副本共享同一数据卷；SQLite 本身也是单写者。
4. **旧库删除策略可配**：默认 `RECLAIM_DELETE_FILES=true`，在最后一个旧读者
   结束后 unlink 旧代文件；若运维上希望保留上一代文件用于回滚/取证，设为
   `false`，此时 `pending → reclaimed` 仍保证连接/句柄与锁释放，只是不删文件。
   本实现没有提供“一键回滚到上一代”的 API。
5. **未做断电 / `kill -9` 级故障注入**，只做了 API 层异常注入和普通
   SIGTERM 重启；崩溃一致性依赖第 4.3 节的落盘顺序与 SQLite WAL 恢复。
6. `data/compaction_receipts.jsonl` 只追加、无轮转/清理策略。
7. 长流会一直占用一个 WAL 读快照（SQLite 标准行为），极端情况下会阻止 WAL
   回收；旧代文件也因此保留到该流结束。
8. 按“日志只经服务追加”的要求，没有提供日志修改/删除 API；若以后要做删除
   并再次压实，流程不变（删除产生 freelist → 再 compact）。
9. **回放排序依赖 `ts` 的规范文本格式**：本服务写出的时间戳都是定宽 UTC
   ISO-8601（微秒、`+00:00`），`ORDER BY ts,id` 的文本序即时间序，keyset 翻页
   也建立在这之上。若绕过服务直接写入格式/时区偏移不一致的 `ts`，文本序可能
   与真实时刻序不一致（间隔计算仍用解析后的 datetime）。正常 API/样库数据不
   存在此问题。
10. 回放节奏是“尽力精确”：实测本机 uvicorn/TestClient 间隔误差约 1 ms，但在
    高负载或容器 CPU 受限时会有调度抖动；服务端不做绝对时刻追补，抖动只会让
    间隔略变长，不会引发连发。回放总时长可能很长（1x 且日志时间跨度大时），
    客户端可随时断开，等待切片会在 ≤250 ms 内退出且不残留租约。
