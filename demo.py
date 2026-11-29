from pathlib import Path
from tempfile import TemporaryDirectory

from columns import ColumnStore


def main():
    schema = {"service": str, "region": str, "latency": int}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "samples.db"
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


if __name__ == "__main__":
    main()
