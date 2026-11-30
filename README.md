# columns：本地列式分段库

`columns.py` 提供 `ColumnStore`：按行组（每组 1–64 行、最多 4,096 个位置、最多 8 列）
写入与等值查询的本地 SQLite 列式存储，支持分组游标、退役与组配额。

## 列式归档：一处介质故障仍可按需查询

分组库可以把当时可见的行组封存到三个独立故障域，之后原库即可下线：

- `ColumnStore.export_archive(columns, put)`：在单个 SQLite 读视图中列出全部可见
  行组的位置 `(segment_id, group_index)`、顺序与行数，连同库的列合同和本次保留的列
  写入清单（`bytes`，可转交独立进程）。每个列值按行条带化到三个故障域
  （前半、后半、异或校验块），`put(shard, column, data)` 把一段非空、不超过 8 KiB
  的字节追加到本次调用中该故障域、该列的字节流。任何一路丢失都可用另外两路重建。
- `ColumnArchive(manifest, fetch)`：离线读取。构造和 `positions()` 不取列流；
  `read_group(position, projection, *, where=None)` 的投影顺序、组内行序、等值谓词
  与 `None` 匹配沿用原 `scan`。`fetch(shard, column, offset, length)` 每次最多取
  4 KiB；交付内容一律按清单内的摘要校验，与当前清单绑定。

### 最小可运行例子（`python3 demo_archive.py`）

```python
from columns import ColumnArchive, ColumnStore

store = ColumnStore("demo.db", {"key": int, "payload": str}, group_rows=4, group_limit=8)
store.append([{"key": i, "payload": f"row-{i}"} for i in range(8)])

streams = {}
def put(shard, column, data):                      # 三个故障域 = 三个本地字节流
    streams.setdefault((shard, column), bytearray()).extend(data)
manifest = store.export_archive(["key", "payload"], put)

def fetch(shard, column, offset, length):
    if shard == 1:
        raise OSError("故障域 1 离线")              # 少一路仍可查询
    return bytes(streams[(shard, column)][offset:offset + length])

archive = ColumnArchive(manifest, fetch)
position = archive.positions()[0]
archive.read_group(position, ["payload"], where=("key", 3))   # (('row-3',),)
```

### 调用方如何处理读写失败

- **写入（`put` 抛错）**：异常原样传给调用方，本次清单不会返回。丢弃这次未发布的
  半成品流，换一组新流重新调用 `export_archive` 即可；原库不受影响，仍按原接口服务。
- **读取（`fetch` 抛 `OSError`、短读或交回他档字节）**：单个故障域完全失效或交回
  错误字节时查询照常交付；错误字节通不过清单摘要，不会被交付。若某列未随本次清单
  归档，或所需片段在两路及以上介质都取不到、无法验证，`read_group` 抛
  `ArchiveUnavailable`（含 `position`、`column`，`reason` 为 `not_archived` 或
  `unreadable`），一次调用只交付完整结果或报错。谓词无命中时直接返回 `()`，
  不会请求投影列的正文。

## 更正单：从旧归档拟单、以现场原值整单写回

校对人员只有上次封存的 `ColumnArchive`，现场库可能已有别人写入的更正。流程分两步：

- `ColumnArchive.plan_corrections(key_column, edits) -> bytes`：离线拟单。
  `edits` 是 1–256 个 `(key, replacement)`，`replacement` 是非空字典
  「拟改列 → 目标值」，不能含 `key_column`。每个申请键必须在归档全部行组中恰好出现
  一次（`None` 键不参与匹配）；键找不到抛 `CorrectionConflict(reason="missing_key")`，
  跨组重复抛 `duplicate_key`（多个键同时冲突按 `edits` 顺序报第一个）。键列必须
  完整读完才能证明唯一，因此无键命中也要先读键列。目标行只读取拟改列的原值；某列
  未归档或两块介质都取不到时抛 `ArchiveUnavailable(position, column, reason)`。
  返回的 `bytes` 自包含（键列、每个申请键、每个拟改列的已核验原值与目标值），可交给
  独立进程，最大 32 MiB。
- `ColumnStore.apply_corrections(plan) -> int`：现场写回，单个 SQLite 写事务。
  先从当前可见行（退役行不参与）定位全部键并整批判唯一，再逐格核对当前值是否等于
  更正单原值（即使当前已等于目标值也要核对），最后整批生效。任何冲突都回滚全部
  更正：找不到键报 `missing_key`、重复报 `duplicate_key`、原值不符报
  `value_changed`（`column` 为变化的拟改列）。必须读取的现场列损坏沿用
  `CorruptColumn`。成功返回实际改变的行数（整单同值返回 `0`）。更正不追加批次、
  不移动行、不改变行组额度。

`value_changed` 表示归档原值已过时（别人先改了）。此时**重新核对**：用含当前值的
新归档重新拟单，再写回——旧归档仍保留原值，不能直接复用旧单。

### 可运行例子（`python3 demo_corrections.py`）

```python
from columns import ColumnArchive, ColumnStore, CorrectionConflict

store = ColumnStore("site.db", {"sample_id": int, "region": str, "payload": str},
                    group_rows=4, group_limit=8)
store.append([{"sample_id": i, "region": "north", "payload": f"p{i}"} for i in range(8)])

streams = {}
manifest = store.export_archive(["sample_id", "region", "payload"],
                                lambda s, c, d: streams.setdefault((s, c), bytearray()).extend(d))
archive = ColumnArchive(manifest,
                        lambda s, c, o, n: bytes(streams[(s, c)][o:o + n]))

plan = archive.plan_corrections("sample_id", [(3, {"region": "west"})])
print(store.apply_corrections(plan))                  # 1：整单写回，返回改动行数

# 别人已先改了 key=5；旧单原值不再相符 -> 冲突且不写入任何行。
store.apply_corrections(archive.plan_corrections("sample_id", [(5, {"payload": "mine"})]))
try:
    store.apply_corrections(archive.plan_corrections("sample_id", [(5, {"payload": "older"})]))
except CorrectionConflict as error:
    print(error.reason, error.column)                 # value_changed payload
    # 重新核对：用当前值重新封存并拟单。
    fresh = {}
    fresh_manifest = store.export_archive(
        ["sample_id", "region", "payload"],
        lambda s, c, d: fresh.setdefault((s, c), bytearray()).extend(d))
    fresh_archive = ColumnArchive(fresh_manifest,
                                  lambda s, c, o, n: bytes(fresh[(s, c)][o:o + n]))
    store.apply_corrections(fresh_archive.plan_corrections("sample_id", [(5, {"payload": "again"})]))
```

### 更正后的游标与封存

一次成功写回会在同一行组内改变筛选命中：新 `scan`、新开游标和随后开始的
`export_archive` 按更正后的值查询或封存；**已打开**的游标和**已开始**的封存仍用
各自打开/开始时的版本判断命中并交付投影。已交付未确认的位置重读仍是原结果；两次
更正之间打开的游标看到中间那版。库关闭重开后这些承诺仍有效。更正与版本数据随该
SQLite 库保存；除现值外，同一格最多保留 4 个旧值，对应最多 4 个打开的游标。
退役批次后额度与空结果/`CorruptColumn` 的确认判断仍按各游标自己的版本进行。

## 测试

```
python3 -m unittest test_columns test_grouped test_archive test_corrections \
    test_rss_acceptance test_archive_acceptance
```

其中 `test_archive_acceptance` 在干净子进程中用 1,152 个 64 行组、每行 1,024 字节
文本验证流式封存：从打开库到取得清单，峰值 RSS 增量不超过 48 MiB。
`test_corrections` 覆盖离线拟单的故障域容错与 12 KiB/键预算、跨组重复键、
`value_changed` 整单回滚、游标版本快照，以及 256 行更正后 WAL 增长不超过 4 MiB。
