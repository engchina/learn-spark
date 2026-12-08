"""章のコードを上から順に実行し、標準出力をステップごとに保存する。"""
import argparse
import contextlib
import io
import os
from pathlib import Path
import tempfile

from pyspark.sql import SparkSession, Window, functions as F

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = "id INT, day DATE, shop STRING, book STRING, qty INT, price INT"


def run(spark, n, step, run_dir, example=None):
    work = run_dir / f"ch{n:02}"
    work.mkdir()
    source = str(ROOT / "data/orders.csv")
    env = dict(spark=spark, F=F, Window=Window, work=work, source=source, schema=SCHEMA)
    if n >= 4:
        env["orders"] = spark.read.csv(source, header=True, schema=SCHEMA)
    path = ROOT / f"course/labs/ch{n:02}.py"
    steps = [block.rstrip().split("\n", 1) for block in path.read_text().split("# %% ")[1:]]
    paths = [path] * len(steps)
    if example:
        steps.append(("章末の練習", example.read_text().rstrip()))
        paths.append(example)
    for i, ((heading, code), path) in enumerate(zip(steps, paths), 1):
        print(f"\n第{n}章　{i}　{heading}\n{code}", flush=True)
        if step:
            input("Enter で実行します … ")
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            exec(compile(code, str(path), "exec"), env)
        result = output.getvalue()
        (work / f"step{i}.txt").write_text(result)
        print(result, end="", flush=True)
        if step:
            input("結果を確認したら Enter … ")
    print("実行記録", work, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chapter", type=int, choices=range(1, 31), nargs="+")
    parser.add_argument("--step", action="store_true")
    parser.add_argument("--practice", action="store_true", help="本文に続けて章末の練習を実行する")
    parser.add_argument("--practice-file", type=Path, help="自分で編集した章末の練習ファイル")
    args = parser.parse_args()
    if args.practice_file and (len(args.chapter) != 1 or not args.practice_file.is_file()):
        parser.error("--practice-file には、章を一つと保存済みのファイルを指定してください。")
    lab = ROOT / ".lab"
    lab.mkdir(exist_ok=True)
    run_dir = Path(tempfile.mkdtemp(prefix="run_", dir=lab))
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = (SparkSession.builder.master("local[2]").appName("learn-spark")
             .config("spark.sql.warehouse.dir", str(run_dir / "warehouse"))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    try:
        for n in dict.fromkeys(args.chapter):
            example = args.practice_file
            if args.practice:
                example = example or ROOT / f"course/practice/ch{n:02}.py"
            run(spark.newSession(), n, args.step, run_dir, example)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
