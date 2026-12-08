"""永続台帳の実習。各便を別の Spark JVM で処理し、Iceberg の表を同じ名前で開き直す。"""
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
import time

import yaml
from pyspark.sql import functions as F

from kafka_lab import KAFKA_HOME, TOPIC, broker, check_consumer
from pipeline_history import pause
from pipeline_operations import ROOT, SOURCES, batch, observe, orders, start_server

ICEBERG = ROOT / "tools/iceberg/iceberg-spark-runtime-4.2_2.13-1.13.0-20261208.002126-82.jar"
MESSAGE_SCHEMA = "id INT, shop STRING, qty INT, price INT, rev INT, op STRING"


SCENARIOS = {
    61: "archive",
    62: "stale-delete",
    63: "empty-batch",
    64: "late-version",
    65: "reopen",
    66: "shop-key",
    67: "offset-replay",
    68: "invoice-replay",
    69: "late-replay",
    70: "closing",
}


def scenario_id(value):
    for number, label in SCENARIOS.items():
        if value in (label, str(number)):
            return number
    raise argparse.ArgumentTypeError("実習名を確認してください。")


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


def interrupt_receiver(spark, work, number, uri, token):
    """教材自身が起動した JVM だけを、受信位置の記録後に停止する。"""
    gateway = spark.sparkContext._gateway.proc
    if gateway is None or gateway.pid != spark._jvm.java.lang.ProcessHandle.current().pid():
        raise RuntimeError("実習専用の子 JVM を特定できません。")
    base, = (work / "receive-state").rglob("offsets")
    batch_id = str(number - 1)
    offset = base / batch_id
    commit = base.parent / "commits" / batch_id
    cmd = ["spark-pipelines", "run", "--spec", "receive.yml", "--remote", uri]
    env = {**os.environ, "SPARK_CONNECT_AUTHENTICATE_TOKEN": token}
    with (work / "receive-interrupted.log").open("w") as log:
        with subprocess.Popen(cmd, cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT) as client:
            try:
                deadline = time.monotonic() + 90
                while not offset.exists():
                    if client.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("受信バッチの開始を確認できません。")
                    time.sleep(0.01)
                gateway.kill()
                code = gateway.wait(timeout=10)
                if code != -9 or commit.exists():
                    raise RuntimeError("未コミットのバッチで SIGKILL を確認できません。")
                record = f"JVM {gateway.pid}  SIGKILL {code}  offsets/{batch_id} あり  commits/{batch_id} なし"
                (work / "interrupted.txt").write_text(record + "\n")
                print(record, flush=True)
            finally:
                if client.poll() is None:
                    client.kill()


def reconcile(spark, work):
    """Kafka 原票から期待する有効区間を再構成し、全列を照合する。"""
    events = spark.sql("SELECT DISTINCT id, shop, rev, qty, price, op FROM deliveries")
    events.createOrReplaceTempView("unique_events")
    expected = spark.sql("""
        WITH versions AS (
          SELECT *, lead(rev) OVER (PARTITION BY id ORDER BY rev) AS until
          FROM unique_events
        )
        SELECT id, shop, qty, price, rev AS since, until FROM versions WHERE op <> 'VOID'
    """).orderBy("id", "since").collect()
    actual = spark.sql("""
        SELECT id, shop, qty, price, __START_AT AS since, __END_AT AS until
        FROM ledger ORDER BY id, since
    """).collect()
    if actual != expected:
        raise RuntimeError("履歴が Kafka 原票と一致しません。")
    shops = {}
    for row in actual:
        if row.until is None:
            shops[row.shop] = shops.get(row.shop, 0) + row.qty * row.price
    if shops != {"Kanda": 7800, "Ueno": 2800}:
        raise RuntimeError(f"店舗別の締め金額が一致しません。{shops}")
    lines = ["原票と全履歴の照合", "id   shop   qty  price  since  until"]
    for row in actual:
        lines.append(f"{row.id}  {row.shop:5}  {row.qty:3}  {row.price:5}  {row.since:5}  {row.until or '現行'}")
    lines.append(f"神田 {shops['Kanda']} 円  上野 {shops['Ueno']} 円")
    (work / "history-audit.txt").write_text("\n".join(lines) + "\n")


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
        retry = args.interrupt and number == 3 and (work / "interrupted.txt").exists()
        if events and not retry:
            batch(work, "changes", f"batch-{number}.json", events)
        endpoint = getattr(getattr(spark._jvm.org.apache.spark.sql.connect.service,
                                   "SparkConnectService$"), "MODULE$")
        uri = f"sc://localhost:{endpoint.localPort()}"
        print(f"第{number}回  入力 {len(events)} 件", flush=True)
        pause("入力と設定を確認したら Enter", args.step)
        if addr and not retry:
            cli(work, "dispatch", number, uri, token)
        if args.interrupt and number == 3 and not retry:
            interrupt_receiver(spark, work, number, uri, token)
            return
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
                if args.interrupt:
                    reconcile(spark, work)
                    proof.append((work / "interrupted.txt").read_text().strip())
        lesson = SOURCES / SCENARIOS[n]
        observe(spark, lesson/"inspect.sql", work/f"result-{number}.txt", "\n".join(proof))
        if args.practice and number == len(parts):
            pause("本文を確認したら Enter で練習を実行します", args.step)
            observe(spark, lesson/"practice.sql", work/"practice.txt", "練習の照合")
    finally:
        process = spark.sparkContext._gateway.proc
        if process is None or process.poll() is None:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chapter", type=scenario_id, metavar="SCENARIO", help=", ".join(SCENARIOS.values()))
    parser.add_argument("--step", action="store_true")
    parser.add_argument("--practice", action="store_true")
    parser.add_argument("--worker", nargs=2, help=argparse.SUPPRESS)
    parser.add_argument("--interrupt", action="store_true", help="締め実習で受信 JVM を異常終了して再開")
    args = parser.parse_args()
    if args.interrupt and args.chapter != 70:
        parser.error("--interrupt は閉店実習専用です。")
    n = args.chapter
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if args.worker:
        loc, num = args.worker
        run_round(args, Path(loc), int(num), os.environ.get("BOOKSHOP_KAFKA"))
        return
    root = ROOT / ".lab"
    root.mkdir(exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=f"{SCENARIOS[n]}_", dir=root))
    print("作業場所", work, flush=True)
    for sub in ("changes", "Kanda", "Ueno"):
        (work / "inbox" / sub).mkdir(parents=True)
    lesson = next((SOURCES / SCENARIOS[n]).glob("lesson.*"))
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
            if args.interrupt:
                cmd.append("--interrupt")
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
            if args.interrupt and i == 3:
                if not (work / "interrupted.txt").is_file():
                    raise RuntimeError("中断位置を確認できません。")
                subprocess.run(cmd, cwd=work, env=env, check=True)


if __name__ == "__main__":
    main()
