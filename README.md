# Column Segment Store

本地列式读取组件。`append(rows)` 将一批等长列作为一个 SQLite 事务发布，每列单独编码，同行以位置对齐。`scan(projection, where=(column, value))` 先解码等值筛选列，只对存在命中的批次解码投影列。结果按写入批次及批内行顺序返回。必要列损坏时抛出 `CorruptColumn`。无需读取的列可以独立于本次扫描。

库内只支持一种固定 schema，有 `int`、`str` 两种列类型和显式空值。空值可以通过与 `None` 等值筛选。每次扫描从 SQLite 的同一读事务取列。当前编码为 JSON，无列统计、编码演进或页级读取。

Python 3.9+ 标准库，无需安装依赖，也不需要额外部署进程。

## 分组模式、退役与额度

在构造时同时给出 `group_rows`（1–64）和 `group_limit`（1–4096）即可启用分组模式，设置保存在库内，重开时可省略，显式传入必须与库内一致。旧库启用时每个历史批次按一个行组接入，保留原批次 ID；启用失败（批次超限、行组超限、列 JSON 超过 384 KiB 等）抛 `ValueError`，旧库仍可按原接口打开。未启用分组的库完全沿用原行为。

- `append(rows)` 接受单遍迭代器，按 `group_rows` 行流式切成连续行组，最后一组可较短；批次 ID 递增且不重用。字符串不超过 1024 个 UTF-8 字节、整数为有符号 64 位。额度不足时抛 `columns.CapacityExceeded`，带 `required_groups` 与 `limit`，本次读取到的内容不会部分发布。
- `open_scan(projection, *, where=None)` 固定当时可见的 `(segment_id, group_index)` 顺序并返回不透明 `scan_id`；同库最多 4 个打开的查询，单个查询最多 4096 个位置。游标状态全部在 SQLite 中，进程退出、库重开或换一个实例后同一个 `scan_id` 仍可继续，读游标不会长期持有 SQLite 读事务。
- `read_group(scan_id)` 每次交付一个行组 `(position, rows)`；没有匹配也交付该位置和空元组，全部确认后返回 `None`。重复读取在确认前返回同一结果。`confirm_group(scan_id, position)` 只推进当前已成功交付的位置；`close_scan(scan_id)` 放弃剩余交付义务。
- `retire(segment_id)` 让批次对原 `scan` 和之后打开的查询立即不可见；已经打开的查询仍按打开时的承诺交付。`used_groups()` = 当前可见行组 + 仍欠非空结果或 `CorruptColumn` 的退役行组；同一行组被多个游标需要只占一个额度，只欠空结果的位置不占额度。确认或关闭释放最后一份义务后，额度立即可供其他实例的 `append` 使用。

### 最小例子：退役后继续交付旧查询，额度不足时再重试

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from columns import CapacityExceeded, ColumnStore

schema = {"name": str, "value": int, "region": str}
with TemporaryDirectory() as directory:
    path = Path(directory) / "samples.db"
    store = ColumnStore(path, schema, group_rows=2, group_limit=4)

    segment = store.append([
        {"name": "e0", "value": 0, "region": "east"},
        {"name": "w0", "value": 1, "region": "west"},
        {"name": "e1", "value": 2, "region": "east"},
        {"name": "w1", "value": 3, "region": "west"},
        {"name": "n0", "value": 4, "region": "north"},
        {"name": "n1", "value": 5, "region": "north"},
    ])
    scan_id = store.open_scan(["name"], where=("region", "east"))
    position, rows = store.read_group(scan_id)  # ((segment, 0), (("e0",),))
    store.confirm_group(scan_id, position)
    store.read_group(scan_id)                  # group 1 delivered, not yet confirmed

    store.retire(segment)          # 新查询立刻看不到该批次
    assert store.scan(["name"]) == ()
    assert store.used_groups() == 1  # 旧游标仍欠行组 1 的非空结果；行组 2 只欠空结果，不计费

    try:
        # 八个行需要四个新行组：1（仍占用）+ 4 > 额度 4
        store.append([{"name": "x", "value": 9, "region": "north"}] * 8)
    except CapacityExceeded as error:
        print(error.required_groups, error.limit)  # 5 4：等旧查询释放额度后重试

    position, rows = store.read_group(scan_id)     # 退役后仍交付承诺的行组 1
    store.confirm_group(scan_id, position)
    position, rows = store.read_group(scan_id)     # 行组 2 的空结果也按位交付
    store.confirm_group(scan_id, position)
    assert store.read_group(scan_id) is None
    assert store.used_groups() == 0                # 义务结束，额度全部归还
    store.append([{"name": "x", "value": 9, "region": "north"}] * 4)  # 现在可以写入
```

注意重试 `append` 的时机：`CapacityExceeded` 是在写入事务内判定的，调用方不需要做任何清理；等持有退役行组义务的游标执行 `confirm_group` 或 `close_scan` 后（可在另一个进程里发生），用同样的迭代器重新调用 `append` 即可。

## 运行

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

`test_rss_acceptance.py` 会在干净的 `-I` 子进程里追加 61,440 行（960 个行组）并在另一个干净子进程中退役、读取，断言两个进程从导入库到操作结束的峰值 RSS 增量各不超过 40 MiB。

```text
跨两段投影并过滤 east → (('api', 12), ('cache', None))
错误类型拒绝，扫描结果保持原两行
分组模式：退役后旧游标仍交付 (('e1',),)，额度 2 → 1 → 0，重试追加成功
```
