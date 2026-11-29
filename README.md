# Column Segment Store

本地列式读取组件。`append(rows)` 将一批等长列作为一个 SQLite 事务发布，每列单独编码，同行以位置对齐。`scan(projection, where=(column, value))` 先解码等值筛选列，只对存在命中的批次解码投影列。结果按写入批次及批内行顺序返回。必要列损坏时抛出 `CorruptColumn`。无需读取的列可以独立于本次扫描。

库内只支持一种固定 schema，有 `int`、`str` 两种列类型和显式空值。空值可以通过与 `None` 等值筛选。每次扫描从 SQLite 的同一读事务取列，批次必须能放入内存。当前编码为 JSON，无列统计、编码演进或页级读取。

Python 3.9+ 标准库，无需安装依赖。演示使用自制行和临时数据库。

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
跨两段投影并过滤 east → (('api', 12), ('cache', None))
错误类型拒绝，扫描结果保持原两行
```
