# Edge Tile Index —— 边缘瓦片摘要索引服务

按 `z/x/y` 查询瓦片文件摘要的边缘服务。FastAPI 实现，索引落盘、追加式分段，
支持值班员两阶段合并相邻段。为小内存节点设计：**段正文不常驻内存**。

## 核心语义

- **追加式段**：每次发布（`POST /tiles/publish`）或撤下（`POST /tiles/unpublish`）
  一批瓦片，都会追加一个新的索引段文件 `segments/seg-NNNNNN.jsonl`，随后原子改写
  `manifest.json`（临时文件 + `os.replace` + fsync）。
- **惰性启动**：已有 `manifest.json` 的数据卷**直接启动，不读任何段正文**；内存里
  只常驻段元数据（段号、文件名、记录/put/del 计数）。发布新段或合并换段后同样只
  常驻元数据。（manifest 丢失的卷才会在启动时扫描段文件重建清单。）
- **流式点查**：查询对快照中的段逐个**流式扫描**（逐行解析，文件按 z/x/y 有序，
  扫过目标坐标即提前停）。单次点查的额外内存只有一行缓冲，**不随单段记录数增长**。
- **最后一次操作为准**：一次点查在开始时快照完整的在用段清单，摘要、段号、404
  都按这同一份清单从新到旧判定；换段后新发起的查询使用新清单。
- **读写不互斥**：点查只在快照清单时短暂持锁，**读盘过程不持锁**；点查还在读盘时，
  发布、撤下、合并换段都能完成（扫描循环会周期性让出 GIL，写操作不会被
  CPU 密集的扫描饿死）。
- **读盘故障即错误**：段文件读不了或数据损坏时返回 500，**绝不当成缺图（404）**。
- **延迟回收**：合并换段后被替换的段文件，等**在飞点查全部结束**才删除
  （读者计数 + 待删集合；查询失败同样会在 `finally` 里释放计数）；重启时清理
  manifest 未引用的孤儿文件兜底。
- **两阶段合并**：`prepare` 把一段**相邻**段压成一个合并文件（每坐标只留这些段里
  的最后一笔），`commit` 原子换段并回收被替换的文件。
- **撤下标记（tombstone）规则**：合并范围内某坐标最后一笔是撤下时，**仅当更早的
  未合并在用段仍含该坐标**才保留撤下标记；否则该坐标在合并段中彻底消失。
- **暂停合并**：`pause_before_swap=true` 时合并停在换段前（状态 `PREPARED`），期间
  照常追加新段；`commit` 后这些新段排在合并段之后，**仍然优先**。
- **失败安全**：合并文件写盘失败、源段读盘失败或 manifest 换段失败时，合并标记为
  `FAILED`，查询继续走原段，磁盘上不少任何一个原段文件。

## 数据目录布局

```
data/
  manifest.json            # 权威段清单（有序 = 优先级），原子替换
  segments/
    seg-000001.jsonl       # 每行一条记录，首行为 header
    seg-000002.jsonl
    ...
```

段文件首行：`{"type":"header","segment_id":1,"kind":"batch|merged","created_at":...,"merged_from":[...]}`，
之后每行：`{"z":..,"x":..,"y":..,"op":"put","summary":{...},"ts":...}` 或
`{"z":..,"x":..,"y":..,"op":"del","ts":...}`。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 健康检查 |
| POST | `/tiles/publish` | 发布一批瓦片 → 追加一个段（201） |
| POST | `/tiles/unpublish` | 撤下一批瓦片 → 追加一个段（201） |
| GET | `/tiles/{z}/{x}/{y}` | 查摘要；未发布/已撤下 404；段文件读盘故障 500 |
| GET | `/segments` | 在用段列表（按优先级排序，只含元数据） |
| POST | `/merges` | 合并相邻段；`pause_before_swap` 控制是否暂停 |
| GET | `/merges` / `/merges/{id}` | 合并状态查询 |
| POST | `/merges/{id}/commit` | 提交暂停中的合并（换段 + 回收） |

坐标合法性：`0 <= z <= 30` 且 `0 <= x,y < 2^z`，否则 422。

## 启动

### Docker Compose（推荐）

```bash
docker compose up --build -d
curl localhost:8000/health
```

数据持久化在命名卷 `tile-data`（容器内 `/data`）。单 worker 单写者设计，
不要水平扩容副本共用一个卷。

### 本地开发

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
TILE_INDEX_DATA_DIR=./data .venv/bin/uvicorn app.main:app --port 8000
```

## 调用示例

### 发布 / 查询 / 撤下

```bash
# 发布一批（追加段 1）
curl -X POST localhost:8000/tiles/publish -H 'content-type: application/json' -d '{
  "tiles": [
    {"z":3,"x":1,"y":1,"summary":{"file":"3-1-1.pbf","bytes":14230,"sha256":"aaa"}},
    {"z":3,"x":2,"y":2,"summary":{"file":"3-2-2.pbf","bytes":9812,"sha256":"bbb"}}
  ]}'

# 再发一批更新 3/1/1（追加段 2），查询以最后一次操作为准
curl -X POST localhost:8000/tiles/publish -H 'content-type: application/json' -d '{
  "tiles": [{"z":3,"x":1,"y":1,"summary":{"file":"3-1-1.pbf","bytes":15001,"sha256":"ccc"}}]}'
curl localhost:8000/tiles/3/1/1        # -> sha256=ccc, segment_id=2

# 撤下 3/2/2（追加段 3）
curl -X POST localhost:8000/tiles/unpublish -H 'content-type: application/json' -d '{
  "tiles": [{"z":3,"x":2,"y":2}], "reason":"stale source"}'
```

### 核对撤下瓦片

```bash
curl -w '\nHTTP %{http_code}\n' localhost:8000/tiles/3/2/2
# {"detail":"tile is unpublished"}
# HTTP 404
```

### 合并期间发布（暂停 → 追加 → 提交）

```bash
# 暂停在换段前：合并段 2..3（3/2/2 的撤下标记被保留，因为段 1 仍有该瓦片）
curl -X POST localhost:8000/merges -H 'content-type: application/json' -d '{
  "first_segment_id":2, "last_segment_id":3, "pause_before_swap":true}'
# -> {"id":"<MERGE_ID>","state":"PREPARED","tombstones_kept":1,...}

# 暂停期间照常发布（新段 5；合并段 4 的 id 已在 prepare 时分配）
curl -X POST localhost:8000/tiles/publish -H 'content-type: application/json' -d '{
  "tiles": [{"z":3,"x":1,"y":1,"summary":{"file":"3-1-1.pbf","bytes":16600,"sha256":"ddd"}}]}'

# 提交换段
curl -X POST localhost:8000/merges/<MERGE_ID>/commit     # -> state=COMMITTED

# 暂停期间追加的段仍优先
curl localhost:8000/tiles/3/1/1        # -> sha256=ddd, segment_id=5
curl localhost:8000/segments           # -> [1, 4(merged from 2,3), 5]
```

一键演示（服务运行时执行）：`./scripts/demo.sh http://localhost:8000`

### 重启旧卷点查 + 读盘期间换段（小内存行为演示）

```bash
docker compose up -d --build          # 或直接跑脚本，它会自己拉起并重启容器
./scripts/demo_restart_swap.sh        # 无 docker 时：先本地起服务，再
                                      #   USE_COMPOSE=0 SEGMENTS_DIR=./data/segments \
                                      #   ./scripts/demo_restart_swap.sh
```

脚本分两部分，全部通过公开 API 复现：

- **Part A**：在已有数据卷（含一个 15 万条记录的大段）上重启服务，健康检查
  立刻通过（启动不读段正文），随后对旧卷做点查：摘要、段号、两种 404 均按
  同一份清单判定。
- **Part B**：对一个 15 万条记录的段发起一次需要扫全段的点查（后台），读盘
  期间连续完成发布、撤下、合并换段；在飞查询仍按换段前的清单返回旧段号和
  摘要；被替换的段文件在查询结束后才被回收；换段后新查询使用新清单。

## 测试

```bash
.venv/bin/pip install pytest httpx
.venv/bin/python -m pytest tests/ -q
```

覆盖：最后一笔生效、撤下 404、坐标校验、合并只留最后一笔、tombstone 保留/丢弃
两条规则、暂停期间发布优先级、合并写盘/manifest 失败回退、换段冲突 409、
文件回收、重启恢复；以及本次改造的：启动不读段正文、点查不整段装载、
点查内存与段记录数无关（tracemalloc 验证）、读盘期间发布/撤下/换段可完成、
在飞查询按旧清单作答且结束后才回收旧文件、查询失败同样释放读者计数、
段文件丢失/损坏返回 500 而非 404、合并源段不可读时安全失败。

## 待办（已知限制）

- 点查耗时随被扫段的大小线性增长（流式扫描，无索引）。段很大时单查可达秒级；
  应靠定期合并控制段大小，或后续加稀疏偏移 sidecar 索引（不改段格式）。
- 合并状态（`PREPARED` 等）只在内存中；进程重启后暂停中的合并丢失，其合并文件
  作为孤儿被启动清理删除（安全但需重做合并）。可加 merge journal 持久化。
- 合并 `prepare` 在持锁状态下读取源段正文，大段合并期间新查询的快照获取会短暂
  排队；如需可改为快照后锁外读取 + 提交前复核。
- 回收被替换文件是 best-effort；删除失败仅记日志，依赖重启清理兜底。
- 单写者：多副本部署需要外部锁或主从方案。
- 撤下接口目前对从未发布过的坐标也会记录 tombstone（无害，合并时会按规则清掉）。
