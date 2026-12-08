"""実習が書き込んだ Parquet 表を端末に表示する。"""
import argparse
from pathlib import Path

import pyarrow.parquet as pq


def inspect(work, table=None):
    print("出力表を確認")
    for folder in sorted((work / "spark-warehouse").iterdir()):
        if table and folder.name != table:
            continue
        files = sorted(folder.glob("part-*.parquet"))
        if files:
            rows = pq.read_table(files).to_pylist()
            print(f"[{folder.name}]")
            for row in sorted(tuple(row.values()) for row in rows):
                print("  " + "  ".join(f"{k}={v}" for k, v in zip(rows[0], row)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("table", nargs="?")
    args = parser.parse_args()
    inspect(args.work, args.table)
