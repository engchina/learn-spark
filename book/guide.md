# 巻末ガイド

## 手が止まったとき

**Ubuntu を開き直したら python が見つからない。** 教材をホームに置いた場合は次の 3 行で再開します。保存先を変えた方は 1 行目だけを読み替えてください。

```bash
cd ~/learn-spark
source .venv/bin/activate
which python
```

**ensurepip が見つからない。** Ubuntu に python3-venv を導入した後、第 1 章の python3 -m venv .venv から再開します。Java が起動しない場合は同じ Ubuntu の端末で java --version を確認します。

**起動直後に WARN が出た。** Spark の起動ログと Python の例外は読み分けます。実習ツールの「Enter で実行します」は入力待ちです。最後に「実行記録」と保存先が出れば完了しています。失敗時は末尾のエラー文と、その直前のコードを確認します。

**シェルで教材が見つからない。** 相対パスは起動時のフォルダーから解釈されます。いったんシェルを終了し、Ubuntu で pwd と次のコマンドを実行します。

```bash
ls data/spark-4.3.0/README.md data/orders.csv
```

**第 31 ～ 40 章でポート 15002 の BindException が出た。** 同じ PC で前の実習が Enter 待ちまたは実行中なら、そちらが終了して $ に戻ってから次の章を起動します。CLI はローカルの Spark Connect にこのポートで接続します。

**Windows のブラウザーで Spark UI が開けない。** 第 21 章を --step 付きで起動し、結果を確認する画面で止めます。同じマシンでほかの Spark が動いている場合は 4041 以降のポートになることがあります。

## アプリを配布して動かす　JVM の二つの入口

Python 版と比較する二つの小さなアプリが examples にあります。どちらも入力ファイルのパスを一つ取り、a と b の件数を標準出力に書きます。以降のコマンドは教材のルートで、仮想環境を有効にして実行します。

Scala 版は examples/scala/src/main/scala/ReadmeLines.scala にあります。main(args: Array[String]) が起点です。read.textFile で作る Dataset[String] の filter には、文字列を受け取って真偽値を返す関数を渡します。build.sbt は Spark SQL 4.3.0、Scala 2.13.18 を指定します。%% は Scala のバイナリー版に合う依存先を選びます。

Java 版は examples/java/src/main/java/ReadmeLines.java にあります。public static void main から始め、Dataset<String> に FilterFunction<String> を渡します。pom.xml の依存先は spark-sql_2.13 です。provided は実行時に Spark が提供するライブラリをアプリ側で重ねて配らないための指定です。

どちらも try と finally を使い、集計の後で SparkSession を閉じます。シェルで定義した変数はアプリのプロセスには引き継がれません。

## Scala を sbt でビルドする

sbt が使える環境では、教材ルートで次の 2 行を実行します。丸括弧内でディレクトリを移動するため、次の行では自動的に教材ルートに戻ります。

```bash
(cd examples/scala && sbt package)
spark-submit --master 'local[4]' --class ReadmeLines examples/scala/target/scala-2.13/readme-lines_2.13-1.0.jar data/spark-4.3.0/README.md
```

sbt コマンドがない場合は、次の手順でも同じ JAR を作れます。初回は依存ライブラリの取得に時間がかかります。ここでは検証に使用した sbt 1.11.7 のランチャーを作業場所に置きます。

```bash
mkdir -p .lab/build
curl -fsSLo .lab/build/sbt-launch.jar https://repo.maven.apache.org/maven2/org/scala-sbt/sbt-launch/1.11.7/sbt-launch-1.11.7.jar
printf '[repositories]\nlocal\ncentral: https://repo.maven.apache.org/maven2\n' > .lab/build/repositories
(cd examples/scala && java -Dsbt.override.build.repos=true -Dsbt.repository.config=../../.lab/build/repositories -jar ../../.lab/build/sbt-launch.jar package)
```

ビルドが済んだら上の spark-submit を実行し、a 119、b 84 を確認してください。パッケージに含まれる Scala の版と、Spark が使う Scala のバイナリー版をそろえます。

## Java を Maven でビルドする

Maven を導入済みなら次の 2 行を実行します。-f にプロジェクト定義を指定するので、作業ディレクトリを移る必要はありません。

```bash
mvn -f examples/java/pom.xml package
spark-submit --master 'local[4]' --class ReadmeLines examples/java/target/readme-lines-1.0.jar data/spark-4.3.0/README.md
```

Maven がない場合は、検証に使った配布版を教材内に展開できます。取得後は次の mvn でビルドし、上の spark-submit に進みます。

```bash
mkdir -p .lab/build
curl -fsSLo .lab/build/maven.tgz https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.11/apache-maven-3.9.11-bin.tar.gz
tar -xzf .lab/build/maven.tgz -C .lab/build
.lab/build/apache-maven-3.9.11/bin/mvn -f examples/java/pom.xml package
```

Java 版の実測値も a 119、b 84 です。入力を固定したため、言語が変わっても同じ業務ルールを実装できたかを値で照合できます。

## Python の補助モジュールを配る

関数を別ファイルに分けると、ワーカー側でもそのモジュールを読み込めるようにする必要があります。ここでは「半角の数字を含む行」を判定する text_rules.py を ZIP にし、--py-files で渡します。

```bash
mkdir -p .lab
python -m zipfile -c .lab/text-rules.zip examples/python/text_rules.py
spark-submit --master 'local[2]' --py-files .lab/text-rules.zip examples/python/with_helper.py data/spark-4.3.0/README.md
```

今回の出力は digit lines 40 です。--py-files は Python のコードを届ける方法です。ネイティブライブラリを含む環境全体が必要なら、公式の Python Package Management にある環境配布方法を参照してください。[Python の依存関係の配布](https://spark.apache.org/docs/4.3.0/api/python/tutorial/python_packaging.html)

requirements.txt は教材の実行環境を作るためのものです。Python ライブラリとして配布する場合は、pyproject.toml の project.dependencies などにも必要な PySpark の版を記録します。

## 公式の配布版を用意する

第 1 章の pip 版だけで第 1 ～ 30 章を進められます。Apache の配布物に含まれるサンプルまで試すときは、別のフォルダーに Hadoop 3 向けのバイナリー版を展開します。ローカルモードでこの配布版を使うために HDFS を起動する必要はありません。

```bash
mkdir -p .lab/distribution
cd .lab/distribution
dist=spark-4.3.0-bin-hadoop3
base=https://downloads.apache.org/spark/spark-4.3.0
curl -fLO "$base/$dist.tgz"
curl -fLO "$base/$dist.tgz.sha512"
sha512sum -c "$dist.tgz.sha512"
tar -xzf "$dist.tgz"
cd "$dist"
```

照合で OK が出た配布物を展開します。リリースがアーカイブに移った後は base のホストを archive.apache.org、パスを /dist/spark/spark-4.3.0 に替えます。展開先の bin/pyspark と bin/spark-shell がそれぞれの対話シェルです。

## 公式サンプルを実行する

前節で展開した配布版の最上位ディレクトリで実行します。pi.py の末尾の 2 は分割数です。SparkPi も乱数を用いるので、円周率の推定値は毎回少しずつ変わります。

```bash
bin/spark-submit --master 'local[2]' examples/src/main/python/pi.py 2
MASTER='local[2]' bin/run-example SparkPi 2
```

前者は Python ソースを直接渡し、後者は配布版に同梱された JVM のサンプルをクラス名で選びます。検証時の表示はそれぞれ 3.135880 と 3.143115715578578 でした。

R を使う方は Rscript が使える端末で次を実行します。配布版の examples 以下にあるデータファイルも読むため、上と同じディレクトリに留まります。

```bash
bin/spark-submit --master 'local[2]' examples/src/main/r/dataframe.R
```

検証環境ではサンプルの最後に Justin が表示されました。SparkR は 4.3.0 で非推奨です。既存の R コードを調べる入口として扱います。

## 次に読むもの

**表の計算を深める。** 第 2 ～ 27 章で使った DataFrame と Dataset の演算、SQL の型や構文を調べるには、版を固定したガイドからたどれます。[Spark SQL ガイド](https://spark.apache.org/docs/4.3.0/sql-programming-guide.html)

**低水準の API を学ぶ。** RDD はパーティション化された要素の集合です。第 22 章では DataFrame の分割数を調べる入口として使いました。クロージャー、共有変数、永続化の考え方を確かめられます。[RDD ガイド](https://spark.apache.org/docs/4.3.0/rdd-programming-guide.html)

**複数マシンに広げる。** 本書の local[2] は一台の中での並列実行です。クラスタではドライバーとエグゼキューターの配置、依存ファイルの配布、すべてのワーカーから読める入力パスを決めます。ローカルの絶対パスをそのまま配っても、別のマシンにはファイルが存在しない場合があります。[クラスタの仕組み](https://spark.apache.org/docs/4.3.0/cluster-overview.html) · [アプリの提出](https://spark.apache.org/docs/4.3.0/submitting-applications.html)

**継続的に処理する。** 第 28・29 章から先は、ソースとシンクが保証する範囲、イベント時刻、遅延データの扱いを確認します。[Structured Streaming ガイド](https://spark.apache.org/docs/4.3.0/streaming/index.html)

公式 Quick Start とサンプルの実装は、それぞれ文書とソースで照合できます。[Quick Start 4.3.0](https://spark.apache.org/docs/4.3.0/quick-start.html) · [公式 examples](https://github.com/apache/spark/tree/v4.3.0/examples/src/main)

## 宣言型パイプラインの定義と出力をたどる

第 4 部では、実習ツールが各章のプロジェクトを .lab の下に用意します。--step を指定すると、端末で設定と定義を読んでから CLI を実行できます。作業場所を別の端末で開けば、元の CSV、実際の定義、実行ログ、出力を順にたどれます。

| 確かめたいこと | 見る場所 |
|---|---|
| 何を登録するか | spark-pipeline.yml の libraries と definitions/ |
| 入力の列名と型 | 共通の orders.py、ストリームは各章の lesson.py |
| どのフローが完了したか | cli-1.log。第 31 章では検査の次の cli-2.log |
| 実際に保存された値 | spark-warehouse/ の各表。pipeline_tables.py で表示 |
| どこまで読み終えたか | 第 36・37 章の checkpoints/ 配下 |

第 31 章の dry-run は名前の解決やグラフの検査に、第 39 章の --refresh は更新対象の指定に使います。--full-refresh は対象のデータとチェックポイントを消して再計算する指定です。原本を再読できるか確認して使います。

[Apache Spark 4.3.0 公式プログラミングガイド](https://spark.apache.org/docs/4.3.0/declarative-pipelines-programming-guide.html)

## 増分処理と全量更新を追試する

第 5 部は、同じ章の中でレジからの到着順を再現します。最初の Enter の前に、表示された作業場所を別の端末で開きます。各回の Enter で spark-pipelines run が一回実行されます。複数回の章では次の入力や設定が準備されたところで再び待ちます。

| 調べること | 作業場所の中で見るもの |
|---|---|
| どの変更がいつ届いたか | inbox/ 配下の JSON。第 50 章では archived-Ueno.json も比較 |
| 何をどこへ書いたか | definitions/ の定義と spark-pipeline.yml の設定 |
| どのフローが完了したか | cli-1.log、cli-2.log などの has COMPLETED 行 |
| 業務データをどう検算したか | result-番号.txt と practice.txt。SQL は course/pipelines/ch番号/ |
| 外部に何が残ったか | 第 47・48・50 章の outbox/ とその中の part ファイル |

実習ツールをもう一度起動すると別の作業場所から始まります。各回を同じ表で比べるには、一度の起動の中で Enter を押して進めます。Auto CDC の表はサーバー終了時に解放されます。JSON、照合記録、外部 Sink のファイルは終了後も開けます。

## 履歴・復旧・配信の記録をたどる

第 6 部は各章冒頭のコマンドを教材ルートで実行します。履歴の基礎とキー移行には pipeline_history.py、永続表と障害復旧には durable_pipeline.py を使います。--step --practice で、最後の状態のまま練習 SQL まで進めます。端末の先頭に出る作業場所を別の端末で開いてください。

| 調べたいこと | 照合するもの |
|---|---|
| 訂正前に有効だった版 | history の __START_AT と __END_AT、各回の result-番号.txt |
| 再起動前の表を読めたか | server-番号.txt の PID・処理前行数、metastore_db と warehouse |
| 新しいバッチを処理したか | checkpoints 以下の commits の数値ファイル名 |
| Kafka に届いた key と value | kafka-consumer.txt、consumer.log、作業場所の broker-data |
| 旧キーで実行を拒否したか | cli-2.log の KEY_SCHEMA_DRIFT と migration.txt |
| 再構築した対象と照合値 | cli-3.log、result-3.txt、最終状態の practice.txt |

SCD Type 2 の Python API は stored_as_scd_type=2、SQL は STORED AS SCD TYPE 2 です。4.3.0 の公式ガイドは主に Type 1 を解説しているため、本書の区間例は同版の実行で追試しました。

[公式プログラミングガイド](https://spark.apache.org/docs/4.3.0/declarative-pipelines-programming-guide.html) ・ [同版の SCD Type 2 統合テスト](https://github.com/apache/spark/blob/v4.3.0/sql/pipelines/src/test/scala/org/apache/spark/sql/pipelines/graph/AutoCdcScd2SinglePipelineSuite.scala)

## 別の JVM から同じ台帳を引き継ぐ

永続台帳の実習では実習ごとに専用の作業場所を作り、その中で便ごとに Python と Spark JVM を終了します。一回のコマンドで、同じ保存先を使う一連の起動を追試できます。

| 確かめること | 作業場所に残る記録 |
| --- | --- |
| 受信側の読み取り位置 | receive-state 配下のチェックポイント |
| 同じ表・同じ版からの再開 | state-N.json の before と前便の after |
| 永続ターゲットと CDC 補助表 | iceberg/default 配下のデータとメタデータ |
| 本文と解答例 | result-N.txt、practice.txt |
| Kafka が配った実際の本文 | kafka-consumer.txt（Kafka を使う実習） |

第 57・58・60 章では送受信の二本のパイプラインが同じ Kafka トピックを介して動きます。再送は同じ注文を新たに発行する操作です。同一の伝票番号・改訂には同じ本文を使います。配送通数、業務イベント数、現在の伝票数を分けて記録してください。
