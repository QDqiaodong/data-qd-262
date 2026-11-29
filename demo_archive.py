"""最小可运行例子：三个本地流封存，少一路仍可查询。

对应 README「列式归档」一节，可直接运行：python3 demo_archive.py
"""

import tempfile
from pathlib import Path

from columns import ArchiveUnavailable, ColumnArchive, ColumnStore


def main():
    directory = Path(tempfile.mkdtemp())
    store = ColumnStore(directory / "demo.db", {"key": int, "payload": str},
                        group_rows=4, group_limit=8)
    store.append([{"key": i, "payload": f"row-{i}"} for i in range(8)])

    # 封存：三个故障域就是三个本地字节流（实际部署时换成三处独立介质）。
    streams = {}

    def put(shard, column, data):
        streams.setdefault((shard, column), bytearray()).extend(data)

    manifest = store.export_archive(["key", "payload"], put)
    print(f"封存完成：清单 {len(manifest)} 字节，"
          f"每域 {sorted(len(v) for v in streams.values())} 字节")

    # 查询：故障域 1 完全离线，仍由另外两路交付。
    def fetch(shard, column, offset, length):
        if shard == 1:
            raise OSError("故障域 1 离线")
        return bytes(streams[(shard, column)][offset:offset + length])

    archive = ColumnArchive(manifest, fetch)
    position = archive.positions()[0]
    print("位置:", archive.positions())
    print("少一路查询:", archive.read_group(position, ["payload"], where=("key", 3)))

    # 读取失败：两路都拿不到某列时抛 ArchiveUnavailable，一次调用只交付完整结果。
    def blind_fetch(shard, column, offset, length):
        raise OSError("全部介质离线")

    try:
        ColumnArchive(manifest, blind_fetch).read_group(position, ["payload"], where=("key", 3))
    except ArchiveUnavailable as error:
        print(f"介质不足，拒绝交付: position={error.position} "
              f"column={error.column} reason={error.reason}")

    # 写入失败：put 抛错时本次清单不会返回；丢弃半成品流，换新流重试即可。
    def flaky_put(shard, column, data):
        raise OSError("磁盘已满")

    try:
        store.export_archive(["key"], flaky_put)
    except OSError as error:
        print(f"封存中途失败（{error}），调用方收不到清单，丢弃半成品流")
    retry = {}
    manifest2 = store.export_archive(
        ["key"], lambda shard, column, data: retry.setdefault((shard, column), bytearray()).extend(data))
    print("换新流重试成功，位置:", ColumnArchive(manifest2, lambda *args: b"").positions())


if __name__ == "__main__":
    main()
