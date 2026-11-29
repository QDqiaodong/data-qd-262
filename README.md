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

## 测试

```
python3 -m unittest test_columns test_grouped test_archive test_rss_acceptance test_archive_acceptance
```

其中 `test_archive_acceptance` 在干净子进程中用 1,152 个 64 行组、每行 1,024 字节
文本验证流式封存：从打开库到取得清单，峰值 RSS 增量不超过 48 MiB。
