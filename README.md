# 手を動かして学ぶ Apache Spark 4.3.0

**WSL 2 の Ubuntu で学ぶ、全 70 章の日本語ハンズオン**

最初の題材は、Spark 自身の README です。対話シェルで一行を読み、単語を数え、その操作を一つのアプリにまとめます。続いて、神田と上野の書店から届いた 6 枚の伝票を使い、結合、集計、実行計画、ストリームの再開へと進みます。第 30 章では、訂正を反映した閉店報告を作り、原本から計算した金額と突き合わせます。第 4 部では同じ伝票から、Spark Declarative Pipelines の SQL と Python で店舗別の表と訂正後の日報を作ります。第 5 部では二店からの追記、取消・再送の反映、配送先への書き出し、台帳の再構築を試します。第 6 部は過去時点の注文、プロセス終了後の再開、Kafka への配信、Auto CDC のキー移行を扱います。第 7 部では永続 Iceberg 台帳を別の JVM から再開し、Kafka の再送を含む受注額を検算します。

[第 1 章から始める](course/01-beginner/ch01.md)　｜　[書籍版 PDF](book/learn-spark-ja.pdf)　｜　[実測結果](book/results.md)

### 本書の使い方

1. 第 1 章で Ubuntu 24.04、Python 3.12、Java 21 を用意します。実習には PySpark 4.3.0 を使います。HDFS やクラウドの契約は不要です。
2. 第 1 ～ 30 章の実行コマンドは Ubuntu の端末に入力します。表示された Python を読み、Enter で実行し、結果を見てからもう一度 Enter を押します。第 2 章では本物の PySpark シェルにも入力します。
3. 章末でまず答えを予想し、練習用のコマンドで解答例を実行します。各章は新しい作業場所で始まります。前の章で変更したファイルを探す必要はありません。
4. 第 1 ～ 30 章では、実行の最後に出る .lab/run_…/ch… が今回の保存先です。step1.txt から順に実際の出力が入り、章末の解答例は step4.txt に残ります。

5. 第 31 ～ 40 章では --step で設定と SQL または Python を確認し、Enter でパイプラインを実行します。--practice は章末の解答表も生成します。

### 入力する場所を見分ける

**Ubuntu の $** では python、pyspark、spark-submit などのコマンドを入力します。**Python の >>>** と **Scala の scala>** は、それぞれの言語で式を入力する場所です。本書のコードにはプロンプト記号を含めていません。実習ツールがコードを表示して Enter を待つ場面では、そのコードを打ち直す必要はありません。

### 第1部　初級編

- [第1章　Ubuntu と Spark を用意する](course/01-beginner/ch01.md)
- [第2章　PySpark のシェルで README を開く](course/01-beginner/ch02.md)
- [第3章　行を単語に分け、頻度を数える](course/01-beginner/ch03.md)
- [第4章　繰り返し読む行をキャッシュする](course/01-beginner/ch04.md)
- [第5章　対話の計算を独立したアプリにする](course/01-beginner/ch05.md)
- [第6章　単価と冊数から売上を求める](course/01-beginner/ch06.md)
- [第7章　小計を作り、全店の売上と照合する](course/01-beginner/ch07.md)
- [第8章　並べ替えて上位の注文を読む](course/01-beginner/ch08.md)
- [第9章　SQL と DataFrame を行き来する](course/01-beginner/ch09.md)
- [第10章　分析用のファイルに保存する](course/01-beginner/ch10.md)

### 第2部　中級編

- [第11章　空欄とゼロを区別する](course/02-intermediate/ch11.md)
- [第12章　日付をそろえ、期間を区切る](course/02-intermediate/ch12.md)
- [第13章　書籍マスターと結合する](course/02-intermediate/ch13.md)
- [第14章　重複と改訂を見分ける](course/02-intermediate/ch14.md)
- [第15章　日別売上の累計を求める](course/02-intermediate/ch15.md)
- [第16章　店舗を列に展開する](course/02-intermediate/ch16.md)
- [第17章　JSON の明細を一行ずつ展開する](course/02-intermediate/ch17.md)
- [第18章　異なる列を持つ配送分を連結する](course/02-intermediate/ch18.md)
- [第19章　明細と集計の食い違いを探す](course/02-intermediate/ch19.md)
- [第20章　小さな日報をファイルで渡す](course/02-intermediate/ch20.md)

### 第3部　上級編

- [第21章　実行計画を読み、計算の始まりを知る](course/03-advanced/ch21.md)
- [第22章　パーティションごとの行数を測る](course/03-advanced/ch22.md)
- [第23章　キーでデータを配り直す](course/03-advanced/ch23.md)
- [第24章　小さなマスターを配って結合する](course/03-advanced/ch24.md)
- [第25章　再利用する中間結果をキャッシュする](course/03-advanced/ch25.md)
- [第26章　偏ったキーを二段階で集計する](course/03-advanced/ch26.md)
- [第27章　ディレクトリ分割で読み取り範囲を絞る](course/03-advanced/ch27.md)
- [第28章　到着済みのファイルをストリームで読む](course/03-advanced/ch28.md)
- [第29章　処理位置を引き継いで再開する](course/03-advanced/ch29.md)
- [第30章　総合演習　閉店報告を作って検算する](course/03-advanced/ch30.md)

### 第4部　宣言型パイプライン編

- [第31章　伝票一覧を定義し、計画と実行を比べる](course/04-pipelines/ch31.md)
- [第32章　Python で一枚ごとの売上を保存する](course/04-pipelines/ch32.md)
- [第33章　一時ビューで金額の式を共有する](course/04-pipelines/ch33.md)
- [第34章　SQL の依存関係から売上のピークを探す](course/04-pipelines/ch34.md)
- [第35章　店舗別の表をループで登録する](course/04-pipelines/ch35.md)
- [第36章　到着した CSV をストリーミング表へ読む](course/04-pipelines/ch36.md)
- [第37章　二つの到着口を一つのストリームに集める](course/04-pipelines/ch37.md)
- [第38章　不正な伝票を検査用の表に分ける](course/04-pipelines/ch38.md)
- [第39章　更新対象を選んで書籍別の冊数を出す](course/04-pipelines/ch39.md)
- [第40章　訂正を反映した閉店報告を宣言する](course/04-pipelines/ch40.md)

第 31 章で追加の Python パッケージを導入します。本文と解答例はそれぞれ新しい .lab/sdp… に設定、入力、CLI ログ、出力表を保存します。元の定義を試しに書き換える場合は course/pipelines/ch番号 のファイルを編集してから実習を起動します。[Spark 4.3.0 宣言型パイプライン公式ガイド](https://spark.apache.org/docs/4.3.0/declarative-pipelines-programming-guide.html)

### 第5部　宣言型パイプライン実践編

- [第41章　二店から一つの台帳へ追記する](course/05-pipeline-operations/ch41.md)
- [第42章　SQL の追記フローで翌便を受け取る](course/05-pipeline-operations/ch42.md)
- [第43章　Auto CDC で改訂後の冊数に更新する](course/05-pipeline-operations/ch43.md)
- [第44章　取消通知を SQL で現在表に反映する](course/05-pipeline-operations/ch44.md)
- [第45章　遅れて届く改訂と再送を三回に分けて試す](course/05-pipeline-operations/ch45.md)
- [第46章　複合キーと二段の順序で明細を更新する](course/05-pipeline-operations/ch46.md)
- [第47章　JSON Sink で受注を配送係に渡す](course/05-pipeline-operations/ch47.md)
- [第48章　テキスト Sink で棚出し用の指示を作る](course/05-pipeline-operations/ch48.md)
- [第49章　指定した表だけ全量再計算する](course/05-pipeline-operations/ch49.md)
- [第50章　全量更新後の台帳と配送済みファイルを突き合わせる](course/05-pipeline-operations/ch50.md)

第 41 章の初回セットアップには JDK 21 と Maven Central への接続が必要です。第 43 ～ 46 章の Auto CDC は、Spark と同じ版の行レベル操作対応テストカタログで実行します。第 47・48・50 章の外部 Sink はローカルのファイル出力です。

### 第6部　履歴・復旧・配信編

- [第51章　訂正前の売上を SCD Type 2 で残す](course/06-history-recovery/ch51.md)
- [第52章　遅着した改訂を差し込み、過去時点の注文を読む](course/06-history-recovery/ch52.md)
- [第53章　取消から再受付までの空白を履歴で確かめる](course/06-history-recovery/ch53.md)
- [第54章　JVM を終了し、永続カタログから台帳を開き直す](course/06-history-recovery/ch54.md)
- [第55章　新着のない再起動と、次便からの再開を比べる](course/06-history-recovery/ch55.md)
- [第56章　Kafka Sink で注文を送り、独立した消費者で読む](course/06-history-recovery/ch56.md)
- [第57章　配信先パーティションとオフセットで伝票を特定する](course/06-history-recovery/ch57.md)
- [第58章　同じ Kafka キーの訂正を受け手で集計する](course/06-history-recovery/ch58.md)
- [第59章　店舗ごとの番号にキーを移行し、拒否後に全量再構築する](course/06-history-recovery/ch59.md)
- [第60章　明細キーで履歴を再構築し、移行後の増分を確かめる](course/06-history-recovery/ch60.md)

第 51 ～ 53・59・60 章は第 41 章の行レベル操作対応カタログ、第 54・55 章は永続 Hive メタストアと Parquet、第 56 ～ 58 章はローカル Kafka ブローカーを使用します。各章のセットアップは本文冒頭を参照してください。

### 第7部　永続台帳と再配送編

- [第61章　初便の原本を移しても訂正を引き継ぐ](course/07-durable-pipelines/ch61.md)
- [第62章　取消のあとで古い版が届いたときの現在表](course/07-durable-pipelines/ch62.md)
- [第63章　空の便と同じ内容の再入荷を見分ける](course/07-durable-pipelines/ch63.md)
- [第64章　遅着した改訂で過去の有効区間を割る](course/07-durable-pipelines/ch64.md)
- [第65章　取消と再受付の間を空白のまま残す](course/07-durable-pipelines/ch65.md)
- [第66章　同じ番号を使う二店の履歴を別々に復旧する](course/07-durable-pipelines/ch66.md)
- [第67章　Kafka の別オフセットに現れた同じ注文を数える](course/07-durable-pipelines/ch67.md)
- [第68章　訂正の重複配送で膨らむ受信金額を検算する](course/07-durable-pipelines/ch68.md)
- [第69章　二度届いた遅延訂正を履歴の一区間に収める](course/07-durable-pipelines/ch69.md)
- [第70章　閉店時の Kafka 原票と永続履歴を独立に突合する](course/07-durable-pipelines/ch70.md)

### Quick Start との対応

| 公式ガイドの主題 | 本書で実行する場所 |
|---|---|
| pip 版と配布版、ローカルモード | 第 1・2 章、巻末の配布版ガイド |
| Python・Scala の対話シェル、README の行数・先頭行・フィルター | 第 2・3 章 |
| 変換とアクション、最大語数、単語頻度、collect | 第 2・3 章 |
| cache 後に繰り返し読む、unpersist | 第 4・25 章 |
| Python アプリ、Python と spark-submit による起動 | 第 5・30 章 |
| Scala と sbt、Java と Maven、JAR、--py-files | 第 5 章と巻末のアプリ配布ガイド |
| 付属サンプル、RDD・SQL・クラスタへの進み方 | 巻末の配布版ガイド |

[アプリのビルドと公式サンプル](book/guide.md)　｜　[図版・組版・検証環境](book/production.md)

題材には Spark 4.3.0 タグの README と、本書独自の書店データを使います。README の原文とライセンス・NOTICE を data/spark-4.3.0 に収録しました。Web 上の latest は更新されるため、本書の参照先は版を固定しています。[Apache Spark 4.3.0 Quick Start](https://spark.apache.org/docs/4.3.0/quick-start.html) · [上流の README](https://github.com/apache/spark/blob/v4.3.0/README.md)
