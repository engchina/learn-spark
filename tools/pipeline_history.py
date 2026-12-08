"""第6部の履歴、再起動、配信、キー移行を章ごとの入力で実行する。"""
import argparse
from contextlib import nullcontext
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile

import yaml
from kafka_lab import KAFKA_HOME, TOPIC, broker, check_consumer
from pipeline_operations import ROOT, SOURCES, batch, observe, orders, start_server

ROUNDS = {51: 2, 52: 2, 53: 3, 54: 2, 55: 3, 56: 1, 57: 1, 58: 2, 59: 3, 60: 4}
HIVE = (54, 55)
KAFKA = (56, 57, 58)
MIGRATE = (59, 60)


def events(chapter):
    a, b, c, *rest = orders()
    if chapter == 51:
        return [[a, b], [dict(b, qty=2, rev=2)]]
    if chapter == 52:
        return [[a, dict(a, qty=4, rev=3)], [dict(a, qty=3, rev=2)]]
    if chapter == 53:
        return [[b], [dict(b, rev=2, op="VOID")], [dict(b, qty=3, rev=4)]]
    if chapter == 54:
        return [[a, b], [c]]
    if chapter == 55:
        return [[a, b], [], [c]]
    if chapter == 58:
        return [[a, b], [dict(b, qty=2, rev=2)]]
    if chapter == 59:
        return [[a, dict(b, id=a["id"], rev=2)], [dict(a, rev=3, qty=3)], []]
    if chapter == 60:
        return [[a, dict(a, rev=2, line=2, book="B", price=800, qty=1)],
                [dict(a, rev=3, qty=3)], [], [dict(a, line=2, rev=4, book="B", price=800, qty=2)]]
    return [[a, b, c, *rest]]


def pause(message, step):
    if step:
        print(message, end=" ", flush=True)
        input()


def execute_round(args, work, spark, token, number, addr):
    n = args.chapter
    lesson = SOURCES / f"ch{n}"
    evidence = []
    target = "balances" if n == 59 else "history"
    if n in MIGRATE and number == 2:
        shutil.copyfile(lesson / "migrated.sql", work / "definitions/lesson.sql")
    if n == 55 and number == 2:
        (work / "inbox/changes/batch-1.json").rename(work / "archived-batch-1.json")
    new = events(n)[number - 1]
    if new:
        batch(work, "changes", f"batch-{number}.json", new)
    if n in HIVE:
        jvm = spark.sparkContext._jvm
        pid = jvm.java.lang.ProcessHandle.current().pid()
        before = spark.table("receipts").count() if spark.catalog.tableExists("receipts") else 0
        stamp = f"JVM pid={pid}  更新前の保存行数={before}"
        evidence.append(stamp)
        (work / f"server-{number}.txt").write_text(stamp + "\n")
    service = getattr(getattr(spark._jvm.org.apache.spark.sql.connect.service,
                              "SparkConnectService$"), "MODULE$")
    flags = ["--full-refresh", target] if n in MIGRATE and number == 3 else []
    cmd = ["spark-pipelines", "run", *flags, "--remote", f"sc://localhost:{service.localPort()}"]
    print(f"第{number}回", *cmd, flush=True)
    pause("入力と設定を確認したら Enter", args.step)
    log = work / f"cli-{number}.log"
    with log.open("w") as stream:
        proc = subprocess.run(cmd, cwd=work, stdout=stream, stderr=subprocess.STDOUT,
                              env={**os.environ, "SPARK_CONNECT_AUTHENTICATE_TOKEN": token})
    if n in MIGRATE and number == 2:
        code = "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT"
        if not proc.returncode or code not in log.read_text():
            raise RuntimeError(f"キー変更の拒否を確認できません。{log}")
        evidence.append(code)
        (work / "migration.txt").write_text(code + "\n")
    elif proc.returncode:
        raise SystemExit(log.read_text()[-6000:])
    if n in KAFKA:
        (spark.read.format("kafka").option("kafka.bootstrap.servers", addr)
         .option("subscribe", TOPIC).option("startingOffsets", "earliest")
         .option("endingOffsets", "latest").load().createOrReplaceTempView("messages"))
        if number == ROUNDS[n]:
            evidence.append(check_consumer(work, addr, spark))
    if n in HIVE:
        spark.catalog.refreshTable("receipts")
        commits = sorted(int(p.name) for p in (work / "checkpoints").rglob("commits/*") if p.name.isdigit())
        evidence.append("コミット済みバッチ " + ", ".join(map(str, commits)))
    heading = "\n".join([f"第{number}回の照合", *evidence])
    observe(spark, lesson / "inspect.sql", work / f"result-{number}.txt", heading)
    if number == ROUNDS[n] and args.practice:
        pause("本文を確認したら Enter で練習を実行します", args.step)
        print((lesson / "practice.sql").read_text().strip(), flush=True)
        observe(spark, lesson / "practice.sql", work / "practice.txt", "練習の照合")


def serve(args, work, numbers, addr=None):
    token = secrets.token_hex(32)
    jars = sorted((KAFKA_HOME / "connector").glob("*.jar")) if addr else ()
    spark = start_server(work, token, hive=args.chapter in HIVE, connector_jars=jars)
    try:
        if args.chapter not in HIVE + KAFKA:
            spark.sql("USE shop.default")
        for number in numbers:
            execute_round(args, work, spark, token, number, addr)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chapter", type=lambda value: 60 if value == "line-key" else int(value), choices=ROUNDS,
                        metavar="LAB", help="51～59 または line-key（明細キー移行）")
    parser.add_argument("--step", action="store_true")
    parser.add_argument("--practice", action="store_true")
    parser.add_argument("--worker", nargs=2, help=argparse.SUPPRESS)
    args = parser.parse_args()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if args.worker:
        work, number = args.worker
        serve(args, Path(work), [int(number)])
        return
    n = args.chapter
    root = ROOT / ".lab"
    root.mkdir(exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=f"history{n}_", dir=root))
    print("作業場所", work, flush=True)
    defs = work / "definitions"
    defs.mkdir()
    src = next((SOURCES / f"ch{n}").glob("lesson.*"))
    shutil.copy(src, defs)
    if args.step:
        print(src.read_text(), flush=True)
    shutil.copy(SOURCES / "change_feed.py", defs)
    for folder in ("changes", "Ueno", "Kanda"):
        (work / "inbox" / folder).mkdir(parents=True)
    with broker(work) if n in KAFKA else nullcontext() as addr:
        conf = {"book.inbox": str(work / "inbox")}
        if addr:
            conf["book.bootstrap"] = addr
        spec = {"name": f"bookshop_{n}", "storage": (work / "checkpoints").as_uri(),
                "libraries": [{"glob": {"include": "definitions/**"}}],
                "catalog": "spark_catalog" if n in HIVE + KAFKA else "shop",
                "database": "default", "configuration": conf}
        (work / "spark-pipeline.yml").write_text(yaml.safe_dump(spec, sort_keys=False))
        numbers = range(1, ROUNDS[n] + 1)
        if n in HIVE:
            # Python プロセスを終了してから次を起動し、Py4J の JVM も引き継がない。
            for number in numbers:
                cmd = [sys.executable, __file__, str(n), "--worker", str(work), str(number)]
                if args.step:
                    cmd.append("--step")
                if args.practice:
                    cmd.append("--practice")
                subprocess.run(cmd, check=True, cwd=work)
        else:
            serve(args, work, numbers, addr)


if __name__ == "__main__":
    main()
