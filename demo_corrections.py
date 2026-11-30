"""最小可运行例子：从旧归档拟更正单，再以现场原值为条件整单写回。

对应 README「更正单」一节，可直接运行：python3 demo_corrections.py
"""

import tempfile
from pathlib import Path

from columns import ArchiveUnavailable, ColumnArchive, ColumnStore, CorrectionConflict


def main():
    directory = Path(tempfile.mkdtemp())
    db = directory / "site.db"
    schema = {"sample_id": int, "region": str, "payload": str}

    # 现场库：两次批次，行位置与稍后封存的归档并不相同。
    site = ColumnStore(db, schema, group_rows=4, group_limit=8)
    site.append([{"sample_id": i, "region": "north", "payload": f"p{i}"} for i in range(8)])

    # 上次封存的归档（离线副本，可放在校对人员手里）。
    streams = {}

    def put(shard, column, data):
        streams.setdefault((shard, column), bytearray()).extend(data)

    manifest = site.export_archive(["sample_id", "region", "payload"], put)

    def fetch(shard, column, offset, length):
        if shard == 1:
            raise OSError("故障域 1 离线")  # 少一路仍可核对原值
        return bytes(streams[(shard, column)][offset:offset + length])

    archive = ColumnArchive(manifest, fetch)

    # 离线拟单：把 sample_id=3 的 region 改成 west、payload 改成新版。
    plan = archive.plan_corrections("sample_id", [(3, {"region": "west",
                                                       "payload": "corrected"})])
    print(f"拟单完成：{len(plan)} 字节（独立进程可用，经可信通道传递）")

    # 现场写回：以现场原值为条件整单生效。
    changed = site.apply_corrections(plan)
    print(f"写回成功：改动 {changed} 行，当前值 {site.scan(['region', 'payload'], where=('sample_id', 3))}")

    # 原值冲突：别人已先写入更正，旧归档原值不再相符，改不动。
    site.apply_corrections(archive.plan_corrections("sample_id", [(5, {"payload": "mine"})]))
    stale = archive.plan_corrections("sample_id", [(5, {"payload": "older-plan"})])
    try:
        site.apply_corrections(stale)
    except CorrectionConflict as error:
        print(f"原值冲突：{error.reason} / {error.column}（键 {error.key}），本次未写入任何行")

    # 重新核对：用含当前值的归档重新拟单，再写回。
    fresh = {}
    fresh_manifest = site.export_archive(
        ["sample_id", "region", "payload"],
        lambda shard, column, data: fresh.setdefault((shard, column), bytearray()).extend(data))
    fresh_archive = ColumnArchive(
        fresh_manifest,
        lambda shard, column, offset, length: bytes(fresh[(shard, column)][offset:offset + length]))
    retry = fresh_archive.plan_corrections("sample_id", [(5, {"payload": "current-plan"})])
    print(f"重新核对后写回：改动 {site.apply_corrections(retry)} 行，"
          f"当前值 {site.scan(['payload'], where=('sample_id', 5))}")

    # 介质不足时明确报错位置、列及原因。
    def blind(shard, column, offset, length):
        raise OSError("全部介质离线")

    try:
        ColumnArchive(manifest, blind).plan_corrections("sample_id", [(3, {"payload": "x"})])
    except ArchiveUnavailable as error:
        print(f"无法核对原值：position={error.position} column={error.column} reason={error.reason}")


if __name__ == "__main__":
    main()
