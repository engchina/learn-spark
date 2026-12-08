"""各章専用の KRaft ブローカーをループバック上で起動する。"""
from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
import time

KAFKA_HOME = Path(__file__).resolve().parents[1] / ".lab/kafka-4.3.2"
TOPIC = "bookshop-orders"


@contextmanager
def broker(work):
    binary = KAFKA_HOME / "bin"
    if not (binary / "kafka-storage.sh").exists():
        raise SystemExit("先に bash tools/kafka/setup.sh を実行してください。")
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        addr = f"127.0.0.1:{first.getsockname()[1]}"
        ctrl = f"127.0.0.1:{second.getsockname()[1]}"
        config = work / "broker.properties"
        config.write_text("\n".join([
            "process.roles=broker,controller", "node.id=1",
            f"listeners=PLAINTEXT://{addr},CONTROLLER://{ctrl}",
            f"advertised.listeners=PLAINTEXT://{addr}", "controller.listener.names=CONTROLLER",
            "inter.broker.listener.name=PLAINTEXT",
            "listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            f"controller.quorum.bootstrap.servers={ctrl}", f"log.dirs={work / 'broker-data'}",
            "offsets.topic.replication.factor=1", "transaction.state.log.replication.factor=1",
            "transaction.state.log.min.isr=1", "auto.create.topics.enable=false",
        ]) + "\n")
        env = {**os.environ, "KAFKA_HEAP_OPTS": "-Xms128m -Xmx384m", "LOG_DIR": str(work / "broker-logs")}
        with (work / "broker.log").open("w") as log:
            storage = str(binary / "kafka-storage.sh")
            cluster = subprocess.check_output([storage, "random-uuid"], env=env, text=True).strip()
            subprocess.run([storage, "format", "--standalone", "-t", cluster, "-c", str(config)],
                           env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
    with (work / "broker.log").open("a") as log:
        process = subprocess.Popen([binary / "kafka-server-start.sh", config], env=env,
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 60
            while "Kafka Server started" not in (work / "broker.log").read_text(errors="replace"):
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"ブローカーの起動を確認できません。{work / 'broker.log'}")
                time.sleep(0.25)
            subprocess.run([binary / "kafka-topics.sh", "--bootstrap-server", addr, "--create",
                            "--topic", TOPIC, "--partitions", "2", "--replication-factor", "1"],
                           env=env, stdout=log, stderr=subprocess.STDOUT, timeout=90, check=True)
            yield addr
        finally:
            process.terminate()
            try:
                process.wait(timeout=25)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def check_consumer(work, addr, spark):
    """Spark の受信値を別プロセスの Kafka コンソールコンシューマーと照合する。"""
    rows = spark.sql("SELECT CAST(key AS STRING) AS k, CAST(value AS STRING) AS v FROM messages").collect()
    expected = sorted(f"{r.k}\t{r.v}" for r in rows)
    if not expected:
        raise RuntimeError("トピックが空です。")
    cmd = [KAFKA_HOME / "bin/kafka-console-consumer.sh", "--bootstrap-server", addr,
           "--topic", TOPIC, "--from-beginning", "--max-messages", str(len(rows)),
           "--timeout-ms", "30000", "--formatter-property", "print.key=true"]
    with (work / "consumer.log").open("w") as err:
        output = subprocess.check_output(cmd, text=True, stderr=err, timeout=60,
                                         env={**os.environ, "LOG_DIR": str(work / "broker-logs")})
    (work / "kafka-consumer.txt").write_text(output)
    if sorted(output.splitlines()) != expected:
        raise RuntimeError("Kafka CLI と Spark の key/value が一致しません。")
    return f"Kafka CLI と照合済み  {len(rows)} 件"
