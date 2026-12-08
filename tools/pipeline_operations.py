"""第5部。章ごとのローカルサーバーで CLI を繰り返し、各回の結果を SQL で確認する。"""
import argparse
import csv
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

import yaml
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "course/pipelines"
CATALOG = "bookshop.BookCatalog"


def orders():
    with (ROOT / "data/orders.csv").open() as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        for key in ("id", "qty", "price"):
            row[key] = int(row[key])
        row.update(rev=1, op="SALE", line=1, tick=1)
    return rows


def batch(work, folder, filename, rows):
    path = work / "inbox" / folder / filename
    with path.open("x") as f:
        for row in rows:
            print(json.dumps(row), file=f)


def prepare(work, chapter, rows):
    for folder in ("Kanda", "Ueno", "changes"):
        (work / "inbox" / folder).mkdir(parents=True)
    if chapter in (41, 42, 50):
        for shop in ("Kanda", "Ueno"):
            if chapter == 42 and shop == "Ueno":
                continue
            folder = "changes" if chapter == 50 else shop
            batch(work, folder, shop + ".json", [r for r in rows if r["shop"] == shop])
    elif chapter == 46:
        first = rows[0]
        batch(work, "changes", "first.json", [
            first, dict(first, line=2, book="B", price=800, qty=1),
            dict(first, rev=2, tick=2, qty=4), dict(first, rev=2, tick=1, qty=3),
        ])
    else:
        count = {43: 2, 44: 3, 45: 2, 49: 2}.get(chapter, 6)
        batch(work, "changes", "first.json", rows[:count])
    definitions = work / "definitions"
    definitions.mkdir()
    shutil.copy(SOURCES / "change_feed.py", definitions)
    shutil.copy(next((SOURCES / f"ch{chapter}").glob("lesson.*")), definitions)


def stages(chapter):
    if chapter in (42, 43, 44):
        return [[], []]
    if chapter == 45:
        return [[], [], []]
    if chapter == 49:
        return [[], [], ["--full-refresh", "billed"]]
    if chapter == 50:
        return [[], ["--full-refresh-all"]]
    return [[]]


def next_input(work, chapter, number, rows):
    if number == 1:
        return
    if chapter == 42:
        batch(work, "Ueno", "late.json", [r for r in rows if r["shop"] == "Ueno"] + [rows[1]])
    elif chapter == 43:
        batch(work, "changes", "amended.json", [dict(rows[1], rev=2, qty=2)])
    elif chapter == 44:
        batch(work, "changes", "void.json", [dict(rows[0], rev=2, op="VOID")])
    elif chapter == 45:
        events = ([dict(rows[0], rev=3, qty=4), dict(rows[1], rev=2, op="VOID")]
                  if number == 2 else [rows[0], rows[1], dict(rows[0], rev=3, qty=4)])
        batch(work, "changes", f"update{number}.json", events)
    elif chapter == 50:
        (work / "inbox/changes/Ueno.json").rename(work / "archived-Ueno.json")


def start_server(work, token, *, hive=False, connector_jars=(), catalog_conf=None):
    builder = (SparkSession.builder.master("local[2]").appName("Bookshop SDP")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.plugins", "org.apache.spark.sql.connect.SparkConnectPlugin")
            .config("spark.connect.grpc.binding.address", "127.0.0.1")
            .config("spark.connect.grpc.binding.port", "0")
            .config("spark.connect.authenticate.token", token)
            .config("spark.sql.warehouse.dir", (work / "warehouse").as_uri())
            .config("spark.sql.shuffle.partitions", "2"))
    if hive:
        url = f"jdbc:derby:{work / 'metastore_db'};create=true"
        builder = builder.config("spark.hadoop.javax.jdo.option.ConnectionURL", url).enableHiveSupport()
    elif connector_jars:
        builder = builder.config("spark.jars", ",".join(map(str, connector_jars)))
    else:
        jars = [ROOT / ".lab/catalog" / name for name in
                ("spark-catalyst_2.13-4.3.0-tests.jar", "bookshop.jar")]
        if not all(p.is_file() for p in jars):
            raise SystemExit("先に bash tools/catalog/setup.sh を実行してください。")
        builder = builder.config("spark.sql.catalog.shop", CATALOG).config("spark.jars", ",".join(map(str, jars)))
    if catalog_conf:
        builder = builder.config(map=catalog_conf)
    return builder.getOrCreate()


def observe(spark, sql_file, dest, heading):
    query = sql_file.read_text().strip()
    lines = [heading]
    for row in spark.sql(query).collect():
        lines.append("  " + "  ".join(f"{key}={value}" for key, value in row.asDict().items()))
    result = "\n".join(lines)
    dest.write_text(result + "\n")
    print(result, flush=True)


def run(args, work):
    source = SOURCES / f"ch{args.chapter}"
    rows = orders()
    prepare(work, args.chapter, rows)
    token = secrets.token_hex(32)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = start_server(work, token)
    try:
        service = getattr(getattr(spark._jvm.org.apache.spark.sql.connect.service,
                                  "SparkConnectService$"), "MODULE$")
        remote = f"sc://localhost:{service.localPort()}"
        spark.sql("USE shop.default")
        spec = {
            "name": f"orders_{args.chapter}", "catalog": "shop", "database": "default",
            "storage": (work / "checkpoints").as_uri(),
            "libraries": [{"glob": {"include": "definitions/**"}}],
            "configuration": {"book.inbox": str(work / "inbox"),
                              "book.outbox": str(work / "outbox"), "book.fee": "0"},
        }
        if args.chapter == 41:
            spec["configuration"]["spark.sql.pipelines.execution.maxConcurrentFlows"] = "1"
        if args.step:
            print(next(source.glob("lesson.*")).read_text())
        for number, flags in enumerate(stages(args.chapter), 1):
            next_input(work, args.chapter, number, rows)
            if args.chapter == 49 and number > 1:
                spec["configuration"]["book.fee"] = "100"
            (work / "spark-pipeline.yml").write_text(yaml.safe_dump(spec, sort_keys=False))
            cmd = ["spark-pipelines", "run", *flags, "--remote", remote]
            print(f"第{number}回", *cmd, flush=True)
            if args.step:
                print("入力と設定を確認したら Enter ", end="", flush=True)
                input()
            log = work / f"cli-{number}.log"
            with log.open("w") as f:
                result = subprocess.run(cmd, cwd=work, stdout=f, stderr=subprocess.STDOUT,
                                        env={**os.environ, "SPARK_CONNECT_AUTHENTICATE_TOKEN": token})
            if result.returncode:
                raise SystemExit(log.read_text()[-5000:])
            if args.chapter in (47, 48, 50):
                fmt = "text" if args.chapter == 48 else "json"
                spark.read.format(fmt).load(str(work / "outbox")).createOrReplaceTempView("delivery")
            observe(spark, source / "inspect.sql", work / f"result-{number}.txt", f"第{number}回の照合")
        if args.practice:
            if args.step:
                print("本文を確認したら Enter で練習を実行します ", end="", flush=True)
                input()
            print((source / "practice.sql").read_text().strip(), flush=True)
            observe(spark, source / "practice.sql", work / "practice.txt", "練習の照合")
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chapter", type=int, choices=range(41, 51))
    parser.add_argument("--practice", action="store_true")
    parser.add_argument("--step", action="store_true")
    args = parser.parse_args()
    root = ROOT / ".lab"
    root.mkdir(exist_ok=True)
    work = Path(tempfile.mkdtemp(dir=root, prefix=f"ops{args.chapter}_"))
    print("作業場所", work, flush=True)
    run(args, work)


if __name__ == "__main__":
    main()
