"""第4部の各章を独立したローカルの Spark プロジェクトとして実行する。"""
import argparse
import csv
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import yaml

from pipeline_tables import inspect

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "course/pipelines"


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def prepare(work, chapter, practice):
    with (ROOT / "data/orders.csv").open() as f:
        rows = list(csv.DictReader(f))
    if chapter == 38:
        rows.append(dict(rows[-1], id="107", qty="0"))
    write_csv(work / "orders.csv", rows)
    inbox = work / "inbox"
    if chapter == 36:
        write_csv(inbox / "first.csv", rows[:3])
    if chapter == 37:
        for shop in ("Kanda", "Ueno"):
            write_csv(inbox / shop / "batch.csv", [r for r in rows if r["shop"] == shop])
    definitions = work / "definitions"
    definitions.mkdir()
    shutil.copy(SOURCES / "orders.py", definitions)
    source = SOURCES / f"ch{chapter}"
    shutil.copy(next(source.glob("lesson.*")), definitions)
    if practice:
        shutil.copy(source / "answer.sql", definitions)
    spec = {
        "name": f"bookshop_{chapter}",
        "storage": (work / "checkpoints").as_uri(),
        "libraries": [{"glob": {"include": "definitions/**"}}],
        "configuration": {
            "book.orders": str(work / "orders.csv"), "book.inbox": str(inbox),
            "spark.sql.shuffle.partitions": "2",
        },
    }
    (work / "spark-pipeline.yml").write_text(yaml.safe_dump(spec, sort_keys=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chapter", type=int, choices=range(31, 41))
    parser.add_argument("--practice", action="store_true")
    parser.add_argument("--step", action="store_true")
    args = parser.parse_args()
    root = ROOT / ".lab"
    root.mkdir(exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=f"sdp{args.chapter}_", dir=root))
    prepare(work, args.chapter, args.practice)
    print("作業場所", work, flush=True)
    if args.step:
        files = [work / "spark-pipeline.yml", *sorted((work / "definitions").iterdir())]
        for file in files:
            print(f"\n--- {file.relative_to(work)} ---")
            print(file.read_text().rstrip())
    commands = [["run"]]
    if args.chapter == 31:
        commands.insert(0, ["dry-run"])
    if args.chapter == 39:
        commands = [["run", "--refresh", "stock,answer" if args.practice else "stock"]]
    cli = shutil.which("spark-pipelines")
    if not cli:
        sys.exit("仮想環境を有効にして pyspark[pipelines]==4.3.0 を導入してください。")
    for i, command in enumerate(commands, 1):
        cmd = [cli, *command, "--remote", "local[2]"]
        print("$ spark-pipelines", *cmd[1:], flush=True)
        if args.step:
            input("定義と設定を確認したら Enter で実行します ")
        log = work / f"cli-{i}.log"
        with log.open("w") as f:
            result = subprocess.run(cmd, cwd=work, stdout=f, stderr=subprocess.STDOUT,
                                    env={**os.environ, "SPARK_LOCAL_IP": "127.0.0.1"})
        if result.returncode:
            sys.exit(log.read_text()[-6000:])
        for line in log.read_text().splitlines():
            if "has COMPLETED" in line or "dry run" in line.lower():
                print(line.strip())
        print("終了コード", result.returncode)
    inspect(work)


if __name__ == "__main__":
    main()
