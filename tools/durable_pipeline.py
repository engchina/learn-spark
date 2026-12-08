"""第7部。各便を別の Spark JVM で処理し、Iceberg の表を同じ名前で開き直す。"""
import argparse
from contextlib import nullcontext
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile

import yaml
from pyspark.sql import functions as F

from kafka_lab import KAFKA_HOME, TOPIC, broker, check_consumer
from pipeline_history import pause
from pipeline_operations import ROOT, SOURCES, batch, observe, orders, start_server

ICEBERG = ROOT / "tools/iceberg/iceberg-spark-runtime-4.2_2.13-1.13.0-20261208.002126-82.jar"
MESSAGE_SCHEMA = "id INT, shop STRING, qty INT, price INT, rev INT, op STRING"


def batches(n):
    all_orders = orders()
    a, b, c, d = all_orders[:4]
    fix = dict(b, qty=2, rev=2)
    cancel = dict(d, op="VOID", rev=2)
    if n == 61:
        return [[a, b], [fix, c]]
    if n == 62:
        return [[a, b], [dict(a, qty=4, rev=3), dict(b, op="VOID", rev=2)],
                [dict(a, qty=3, rev=2), b]]
    if n == 63:
        return [[a, b], [], [a, b]]
    if n in (64, 69):
        late = dict(a, qty=3, rev=2)
        return [[a, dict(a, qty=4, rev=3)], [late] if n == 64 else [late, late]]
    if n == 65:
        return [[b], [dict(b, rev=2, op="VOID")], [b, dict(b, qty=3, rev=4)]]
    if n == 66:
        return [[a, dict(b, id=101)], [dict(fix, id=101)], [dict(a, qty=3, rev=3)]]
    if n == 67:
        return [[a, b], [b]]
    if n == 68:
        return [[a, b], [fix], [fix, b]]
    return [all_orders, [fix, cancel], [fix, cancel, d]]


def spec(work, name, files, catalog, conf):
    folder = work / name
    folder.mkdir()
    for file in files:
        shutil.copy(file, folder)
    settings = {"name": name, "catalog": catalog, "database": "default",
                "storage": (work / f"{name}-state").as_uri(),
                "libraries": [{"glob": {"include": f"{name}/**"}}], "configuration": conf}
    (work / f"{name}.yml").write_text(yaml.safe_dump(settings, sort_keys=False))


def cli(work, name, number, uri, token):
    cmd = ["spark-pipelines", "run", "--spec", f"{name}.yml", "--remote", uri]
    log = work / f"{name}-{number}.log"
    with log.open("w") as output:
        status = subprocess.run(cmd, cwd=work, stdout=output, stderr=subprocess.STDOUT,
                                env={**os.environ, "SPARK_CONNECT_AUTHENTICATE_TOKEN": token})
    if status.returncode:
        raise RuntimeError(f"{log}\n{log.read_text()[-3000:]}")


def metadata(work):
    path = work / "iceberg/default/ledger/metadata"
    hint = path / "version-hint.text"
    if not hint.exists():
        return {}
    doc = json.loads((path / f"v{hint.read_text().strip()}.metadata.json").read_text())
    return {"uuid": doc["table-uuid"], "snapshot": doc.get("current-snapshot-id")}


def received(spark, addr):
    messages = (spark.read.format("kafka").option("kafka.bootstrap.servers", addr)
                .option("subscribe", TOPIC).option("startingOffsets", "earliest")
                .option("endingOffsets", "latest").load())
    messages.createOrReplaceTempView("messages")
    data = messages.select("partition", "offset", F.from_json(
        F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m")).select("partition", "offset", "m.*")
    data.createOrReplaceTempView("deliveries")


def run_round(args, work, number, addr):
    n = args.chapter
    parts = batches(n)
    jars = [ICEBERG]
    if addr:
        jars.extend(sorted((KAFKA_HOME / "connector").glob("*.jar")))
    token = secrets.token_hex(32)
    conf = {"spark.sql.catalog.shop": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.shop.type": "hadoop",
            "spark.sql.catalog.shop.warehouse": (work / "iceberg").as_uri(),
            "spark.sql.catalog.shop.cache-enabled": "false"}
    spark = start_server(work, token, connector_jars=jars, catalog_conf=conf)
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS shop.default")
        spark.sql("USE shop.default")
        pid = spark._jvm.java.lang.ProcessHandle.current().pid()
        before = metadata(work)
        count = spark.table("ledger").count() if before else 0
        if number > 1:
            prior = json.loads((work / f"state-{number-1}.json").read_text())
            if prior["after"] != before or prior["pid"] == pid or prior["rows"] != count:
                raise RuntimeError("再起動前後で JVM、表またはスナップショットの照合に失敗しました。")
        if n == 61 and number == 2:
            (work / "inbox/changes/batch-1.json").rename(work / "archived-1.json")
        events = parts[number - 1]
        if events:
            batch(work, "changes", f"batch-{number}.json", events)
        endpoint = getattr(getattr(spark._jvm.org.apache.spark.sql.connect.service,
                                   "SparkConnectService$"), "MODULE$")
        uri = f"sc://localhost:{endpoint.localPort()}"
        print(f"第{number}回  入力 {len(events)} 件", flush=True)
        pause("入力と設定を確認したら Enter", args.step)
        if addr:
            cli(work, "dispatch", number, uri, token)
        cli(work, "receive", number, uri, token)
        spark.catalog.refreshTable("ledger")
        rows = spark.table("ledger").count()
        after = metadata(work)
        if not after or (before and before["uuid"] != after["uuid"]):
            raise RuntimeError("ターゲット表の同一性を確認できません。")
        state = {"pid": pid, "before": before, "before_rows": count, "after": after, "rows": rows}
        (work / f"state-{number}.json").write_text(json.dumps(state, indent=2)+"\n")
        commit_ids = sorted(int(x.name) for x in (work / "receive-state").rglob("commits/*")
                            if x.name.isdigit())
        proof = [f"第{number}回の照合　JVM {pid}　更新前 {count} 行",
                 f"表 UUID {after['uuid']}", "コミット済みバッチ " + ",".join(map(str,commit_ids))]
        if addr:
            received(spark, addr)
            counts = spark.sql("SELECT count(*) AS msgs, count(DISTINCT struct(id, rev)) AS events "
                               "FROM deliveries").first()
            proof.append(f"Kafka {counts.msgs} 件　業務イベント {counts.events} 件")
            if number == len(parts):
                proof.append(check_consumer(work, addr, spark))
        lesson = SOURCES / f"ch{n}"
        observe(spark, lesson/"inspect.sql", work/f"result-{number}.txt", "\n".join(proof))
        if args.practice and number == len(parts):
            pause("本文を確認したら Enter で練習を実行します", args.step)
            observe(spark, lesson/"practice.sql", work/"practice.txt", "練習の照合")
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chapter", type=int, choices=range(61, 71))
    parser.add_argument("--step", action="store_true")
    parser.add_argument("--practice", action="store_true")
    parser.add_argument("--worker", nargs=2, help=argparse.SUPPRESS)
    args = parser.parse_args()
    n = args.chapter
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if args.worker:
        loc, num = args.worker
        run_round(args, Path(loc), int(num), os.environ.get("BOOKSHOP_KAFKA"))
        return
    root = ROOT / ".lab"
    root.mkdir(exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=f"durable{n}_", dir=root))
    print("作業場所", work, flush=True)
    for sub in ("changes", "Kanda", "Ueno"):
        (work / "inbox" / sub).mkdir(parents=True)
    lesson = next((SOURCES / f"ch{n}").glob("lesson.*"))
    if args.step:
        print(lesson.read_text(), flush=True)
    with broker(work) if n >= 67 else nullcontext() as addr:
        conf = {"book.inbox": str(work / "inbox")}
        feed = SOURCES / "change_feed.py"
        if addr:
            conf["book.bootstrap"] = addr
            spec(work, "dispatch", [feed, SOURCES/"kafka_replay_sink.py"], "spark_catalog", conf)
            feed = SOURCES / "kafka_replay_source.py"
        spec(work, "receive", [feed, lesson], "shop", conf)
        for i in range(1, len(batches(n))+1):
            cmd = [sys.executable, __file__, str(n), "--worker", str(work), str(i)]
            if args.step:
                cmd.append("--step")
            if args.practice:
                cmd.append("--practice")
            env = {**os.environ}
            if addr:
                env["BOOKSHOP_KAFKA"] = addr
            else:
                env.pop("BOOKSHOP_KAFKA", None)
            subprocess.run(cmd, cwd=work, env=env, check=True)


if __name__ == "__main__":
    main()
