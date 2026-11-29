from pathlib import Path
from tempfile import TemporaryDirectory

from columns import CapacityExceeded, ColumnStore


def legacy_demo(path):
    schema = {"service": str, "region": str, "latency": int}
    store = ColumnStore(path, schema)
    store.append([{"service": "api", "region": "east", "latency": 12},
                  {"service": "db", "region": "west", "latency": 50}])
    store.append([{"service": "cache", "region": "east", "latency": None}])
    reopened = ColumnStore(path, schema)
    actual = reopened.scan(("service", "latency"), where=("region", "east"))
    assert actual == (("api", 12), ("cache", None))
    print(f"跨两段投影并过滤 east → {actual}")
    try:
        reopened.append([{"service": "api", "region": "east", "latency": "slow"}])
    except ValueError:
        assert reopened.scan(("service", "latency"), where=("region", "east")) == actual
        print("错误类型拒绝，扫描结果保持原两行")
    else:
        raise AssertionError("invalid batch was accepted")


def grouped_demo(path):
    schema = {"name": str, "value": int, "region": str}
    store = ColumnStore(path, schema, group_rows=2, group_limit=4)
    segment = store.append([
        {"name": "e0", "value": 0, "region": "east"},
        {"name": "w0", "value": 1, "region": "west"},
        {"name": "e1", "value": 2, "region": "east"},
        {"name": "w1", "value": 3, "region": "west"},
    ])
    scan_id = store.open_scan(["name"], where=("region", "east"))
    first_position, _ = store.read_group(scan_id)
    store.confirm_group(scan_id, first_position)
    store.read_group(scan_id)  # group 1 delivered but not confirmed yet

    store.retire(segment)
    quota_after_retire = store.used_groups()
    # Eight rows need four new groups on top of the one retained group: 1 + 4 > limit 4.
    try:
        store.append([{"name": f"n{i}", "value": i, "region": "north"} for i in range(8)])
    except CapacityExceeded as error:
        blocked = (error.required_groups, error.limit)
    else:
        raise AssertionError("over-quota append should fail")

    # Reopen in a fresh instance: the old cursor id still works across processes.
    reopened = ColumnStore(path, schema)
    position, rows = reopened.read_group(scan_id)  # repeatable delivery of group 1
    assert reopened.read_group(scan_id) == (position, rows)
    reopened.confirm_group(scan_id, position)
    quota_after_confirm = reopened.used_groups()
    assert reopened.read_group(scan_id) is None  # all promised positions are done
    final_quota = reopened.used_groups()
    assert blocked == (5, 4)
    assert rows == (("e1",),)
    reopened.append([{"name": "retry", "value": 7, "region": "north"}] * 2)
    print(f"分组模式：退役后旧游标仍交付 {rows}，额度 {quota_after_retire} → "
          f"{quota_after_confirm} → {final_quota}，超额 {blocked} 后重试追加成功")


def main():
    with TemporaryDirectory() as directory:
        legacy_demo(Path(directory) / "legacy.db")
        grouped_demo(Path(directory) / "grouped.db")


if __name__ == "__main__":
    main()
