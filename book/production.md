# 制作・検証ノート

書籍版は JIS B5（182 × 257 mm）の横組みです。綴じ側に余白を取り、PDF の本文とコードは文字情報を保持します。各章にはコード、端末で確認する箇所、章末の問いと解答例を備えています。

## 図版と出力の由来

第 1 ～ 30 章の各 3 ステップは、WSL 2 の Ubuntu で章ごとに起動し直した Spark 4.3.0 で実行しました。端末図は Bash の疑似端末を xterm.js に接続し、入力を待っている実画面を Chromium で撮影した PNG です。第 1 章の Windows 側の図は PowerShell、第 2・3 章の対話シェルはそれぞれ PySpark と Scala、第 21 章の Jobs は実行中の Spark Web UI を撮影しています。

実測結果の本文には、同じ教材を新しい作業場所で全章実行した回の標準出力を使いました。そのため、スクリーンショットと結果記録では一時的なポート番号や実行計画の識別子が異なることがあります。章末の 30 題も実際に実行しました。

実習環境は Ubuntu 24.04.3、Python 3.12.3、OpenJDK 21、PySpark 4.3.0 です。すでに導入済みの WSL を使用し、教材用に独立した仮想環境を作成しました。WSL の新規導入、Windows の再起動、apt update、システムパッケージの新規導入は今回の追試の対象外です。

初読用の改訂では、全 60 章の主実習と第 6 部の対照実験を合わせた 70 ケースで、本文の出力と練習結果を実測記録に照合しました。第 25 章では、店舗別と書籍別の小計をそれぞれ足し直し、差額 0 円を確認しました。第 60 章では未コミットの便から再開し、Kafka の原票と Iceberg の全履歴も照合しました。

既存の WSL 上で GitHub から教材を別に取得し、新しい仮想環境への依存関係の導入、カタログと Kafka の準備を追試しました。PySpark・Scala の対話シェル、編集した Python 練習ファイル、spark-submit の起動、実行中の Spark UI の Jobs 表示も確認しました。

## PDF を再生成する

日本語フォントには Noto Serif CJK JP と Noto Sans CJK JP、コードには DejaVu Sans Mono を使用します。Python の組版用パッケージと Chromium を導入後、教材のルートで実行します。BOOK_CHROMIUM を設定すると、すでに導入済みの Chromium の実行ファイルも選べます。

```bash
sudo apt install -y fonts-noto-cjk fonts-dejavu-core
python -m pip install markdown==3.11.4 playwright==1.65.3
python -m playwright install --with-deps chromium
python tools/publish.py
```

出力先は book/learn-spark-ja.pdf です。図の欠落や段落とページ番号の重なりがあれば生成を中断します。商業印刷に回す際は、印刷所の指定に合わせて表紙の背幅、塗り足し、色空間、入稿用 PDF の規格を調整してください。

## 第 4 部の実行と図版

第 31 ～ 40 章は PySpark 4.3.0 の spark-pipelines とローカルの Spark Connect（local[2]）で実行しました。共通の入力定義は course/pipelines/orders.py です。各章の本文と章末の解答例には、それぞれ新しい作業ディレクトリを割り当てます。YAML の storage はチェックポイント、spark-warehouse は出力表、cli-番号.log は CLI の標準出力と標準エラーの記録です。

第 4 部の図は、実行後の Parquet を Bash の疑似端末から読み直し、xterm.js に表示された端末を Chromium で撮影したものです。図中の RUN には実習ツールが表示した作業場所を設定しました。次の例では最初のコマンドで表示されたパスを入力してください。

```bash
python tools/pipeline_lab.py 40 --practice
read -r -p '作業場所: ' RUN
python tools/pipeline_tables.py "$RUN"
python tools/pipeline_tables.py "$RUN" answer
```

## 第 5 部の実行と図版

第 41 ～ 50 章は Apache Spark 4.3.0 上で、本文 18 回のパイプライン実行と各章末の SQL 10 題を検証しました。図 28 点は実習コマンドを動かした Bash 疑似端末を xterm.js に表示し、本文各回の照合直後と練習の照合直後に Chromium で撮影したものです。巻末の実測結果には、同じ撮影回の出力を収録しました。

カタログの本体は Apache Spark が公開する spark-catalyst_2.13 の 4.3.0 テスト JAR です。教材の BookCatalog はセッションごとに名前空間を初期化します。行レベル操作は Spark のテストカタログが提供し、Auto CDC の MERGE と処理位置の管理は Spark 4.3.0 が実行します。同じ章の CLI は同一 JVM のサーバーに接続します。サーバーの再起動をまたいで使う運用には、メタデータと表を永続化できる行レベル操作対応のカタログが必要です。第 41 章のテストカタログで同じ表に同時に書き込むと、試走で一部の行が欠落したため、この章の二本のフローは順番に実行しています。

[公式の Auto CDC 要件](https://spark.apache.org/docs/4.3.0/declarative-pipelines-programming-guide.html#requirements) ・ [Spark 4.3.0 の Auto CDC 統合テストのカタログ設定](https://github.com/apache/spark/blob/v4.3.0/sql/pipelines/src/test/scala/org/apache/spark/sql/pipelines/graph/AutoCdcGraphExecutionTestMixin.scala)

## 第 6 部の実行と図版

基礎実習の各回と練習を Bash の疑似端末から実行しました。各図は SQL が返した値をその端末で表示し、Chromium から撮影しています。キー移行の二回目は、CLI の非ゼロ終了と KEY_SCHEMA_DRIFT の両方を検証し、拒否後に残った表を同じ SQL で照合しました。

履歴とキー移行は第 5 部のメモリカタログを使います。再起動実験は別構成で、Hive メタストアをローカル Derby に永続化し、Parquet の出力とファイルストリームのチェックポイントを保持しました。各回で Python・JVM を終了し、次の JVM で更新前の行数を実測しました。この Hive 構成で復旧を確認した対象は追記表です。

Kafka の実習は単一ノードの Apache Kafka 4.3.2（KRaft）、2 パーティション、複製数 1 で行いました。送信側は Spark 4.3.0 の Kafka コネクターと Kafka クライアント 3.9.2 です。Spark 側のバッチコンシューマーと Kafka 付属のコンソールコンシューマーを別プロセスで実行し、最終配送分を含む全メッセージの key/value と件数を順序に依存せず照合しました。ブローカーは実習終了時に停止します。

## 永続カタログと異常終了からの復旧

Spark 4.3.0 上で Apache Iceberg の Spark 4.2 向け固定スナップショットを使いました。Apache の配布 URL、ビルド元、JAR のハッシュを tools/iceberg に収録しています。各便で Spark の JVM が終了し、次便が同じ HadoopCatalog、倉庫、チェックポイントを開きます。更新前に PID の交代、表 UUID、スナップショット ID と行数を実行ツールで検証します。

Kafka は単一のローカルブローカーを章内で維持し、送信と受信を別々の CLI 実行で更新します。最終便では Kafka 付属のコンソールコンシューマーと Spark の受信内容を重複込みで照合しました。各図は SQL 実行時に保存された結果ファイルを Bash 端末で表示し、Chromium で撮影したものです。

[公式プログラミングガイド](https://spark.apache.org/docs/4.3.0/declarative-pipelines-programming-guide.html) ・ [実習用 Iceberg JAR の出典](../tools/iceberg/README.md)

第 60 章では受信バッチのオフセット記録を待ち、教材専用 JVM を SIGKILL で停止し、コミットの不在を検査しました。復旧後の全履歴と有効な注文を Kafka の原票から独立に検算しました。新しい図は、この回の出力を Bash 端末に表示して撮影しました。
