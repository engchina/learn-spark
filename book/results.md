# 全 60 章の実測結果

WSL 2、Ubuntu 24.04、Python 3.12、Java 21、Apache Spark 4.3.0 の local[2] で、第 1 ～ 30 章の本文 90 ステップと章末の練習 30 題を実行しました。以下は実習ツールが各ステップの標準出力に記録した値です。実行計画の内部番号、Spark UI のポート、ファイル名は実行ごとに変わることがあります。

## 第1章　Ubuntu と Spark を用意する

**動いている環境を調べる**

```text
6.18.58.1-microsoft-standard-WSL2
Python 3.12.3
```

**Spark の起動を確認する**

```text
Spark 4.3.0
master local[2]
```

**動作確認の計算を一つ実行する**

```text
+----+
| yen|
+----+
|2400|
+----+
```

**章末の練習**

```text
+------+
|billed|
+------+
|  2700|
+------+
```

## 第2章　PySpark のシェルで README を開く

**テキストを一列の表として読む**

```text
['value']
Row(value='# Apache Spark')
```

**行数を数え、条件に合う行を選ぶ**

```text
all lines 176
matching lines 20
```

**大文字と小文字の違いを試す**

```text
lowercase spark 62
```

**章末の練習**

```text
empty lines 44
```

## 第3章　行を単語に分け、頻度を数える

**一行を単語の配列にする**

```text
['#', 'Apache', 'Spark']
```

**一行あたりの最大語数を求める**

```text
[Row(longest=16)]
```

**単語を行に展開して集計する**

```text
+---------+-----+
|     word|count|
+---------+-----+
|        ||  129|
|  Actions|   43|
|[![GitHub|   43|
|      the|   23|
|       to|   16|
+---------+-----+
```

**章末の練習**

```text
+-----+-----+
| word|count|
+-----+-----+
|Spark|   15|
+-----+-----+
```

## 第4章　繰り返し読む行をキャッシュする

**読み返す範囲を決める**

```text
cache requested True
```

**同じ件数を二度求める**

```text
first 20
second 20
```

**保持した結果を解放する**

```text
cache requested False
```

**章末の練習**

```text
after release 20
```

## 第5章　対話の計算を独立したアプリにする

**二つの条件を決める**

```text
rows 176
```

**文字ごとに件数を求める**

```text
a 119
b 84
```

**両方に数えた行を確かめる**

```text
both 83
```

**章末の練習**

```text
either 120
```

## 第6章　単価と冊数から売上を求める

**売上列を作る**

```text
+---+----+
| id| yen|
+---+----+
|101|2400|
|102| 800|
|103|2400|
|104|1500|
|105|3000|
|106|1200|
+---+----+
```

**全店の売上を求める**

```text
+---------+
|total_yen|
+---------+
|    11300|
+---------+
```

**送料を伝票ごとに加える**

```text
+---+------+
| id|billed|
+---+------+
|101|  2700|
+---+------+
```

**章末の練習**

```text
+------+
|billed|
+------+
| 13100|
+------+
```

## 第7章　小計を作り、全店の売上と照合する

**店舗ごとに伝票を数える**

```text
+-----+-----+
| shop|count|
+-----+-----+
|Kanda|    3|
| Ueno|    3|
+-----+-----+
```

**冊数と売上を同じ表に出す**

```text
+-----+-----+----+
| shop|books| yen|
+-----+-----+----+
|Kanda|    7|7800|
| Ueno|    3|3500|
+-----+-----+----+
```

**二店舗の小計を足す**

```text
+-----+-----+
|books|  yen|
+-----+-----+
|   10|11300|
+-----+-----+
```

**章末の練習**

```text
+-----+------+
| shop|titles|
+-----+------+
|Kanda|     3|
| Ueno|     3|
+-----+------+
```

## 第8章　並べ替えて上位の注文を読む

**売上の大きい順に並べる**

```text
+---+----+
| id| yen|
+---+----+
|105|3000|
|101|2400|
|103|2400|
|104|1500|
|106|1200|
|102| 800|
+---+----+
```

**上位三件に絞る**

```text
+---+----+
| id| yen|
+---+----+
|105|3000|
|101|2400|
|103|2400|
+---+----+
```

**同額のときの規則を変える**

```text
+---+----+
| id| yen|
+---+----+
|105|3000|
|103|2400|
|101|2400|
+---+----+
```

**章末の練習**

```text
+---+---+
| id|yen|
+---+---+
|102|800|
+---+---+
```

## 第9章　SQL と DataFrame を行き来する

**一時ビューを登録する**

```text
+---+-----+
| id| shop|
+---+-----+
|101|Kanda|
|102| Ueno|
+---+-----+
```

**SQL で店舗別に集計する**

```text
+-----+----+
| shop| yen|
+-----+----+
|Kanda|7800|
| Ueno|3500|
+-----+----+
```

**問い合わせの結果に条件を足す**

```text
+-----+----+
| shop| yen|
+-----+----+
|Kanda|7800|
+-----+----+
```

**章末の練習**

```text
+----+
| yen|
+----+
|3500|
+----+
```

## 第10章　分析用のファイルに保存する

**注文を Parquet に書き出す**

```text
rows 6
```

**保存後の型を調べる**

```text
day date
qty int
```

**保存した表から上野店を読む**

```text
+---+
| id|
+---+
|102|
|104|
|106|
+---+
```

**章末の練習**

```text
csv 10
parquet 10
```

## 第11章　空欄とゼロを区別する

**冊数が不明な行を作る**

```text
+---+----+
| id| qty|
+---+----+
|101|   2|
|102|NULL|
|103|   3|
|104|   1|
|105|   2|
|106|   1|
+---+----+
```

**全行と入力済みの行を数える**

```text
+--------+-----+
|all_rows|known|
+--------+-----+
|       6|    5|
+--------+-----+
```

**確認依頼を出す相手を探す**

```text
+---+----+
| id|shop|
+---+----+
|102|Ueno|
+---+----+
```

**章末の練習**

```text
+---------+--------+
|known_avg|zero_avg|
+---------+--------+
|      1.8|     1.5|
+---------+--------+
```

## 第12章　日付をそろえ、期間を区切る

**日ごとに件数を出す**

```text
+----------+-----+
|       day|count|
+----------+-----+
|2026-04-01|    2|
|2026-04-02|    2|
|2026-04-03|    2|
+----------+-----+
```

**終了日を含む範囲を作る**

```text
+---+----------+
| id|       day|
+---+----------+
|101|2026-04-01|
|102|2026-04-01|
|103|2026-04-02|
|104|2026-04-02|
+---+----------+
```

**売上を月単位にまとめる**

```text
+----------+-----+
|     month|  yen|
+----------+-----+
|2026-04-01|11300|
+----------+-----+
```

**章末の練習**

```text
+-----+----+
|books| yen|
+-----+----+
|    4|3900|
+-----+----+
```

## 第13章　書籍マスターと結合する

**書籍コードに名前を付ける**

```text
+----+-----+
|book|title|
+----+-----+
|   A|Atlas|
|   B|Birds|
+----+-----+
```

**伝票を残して結合する**

```text
+---+----+-----+
| id|book|title|
+---+----+-----+
|101|   A|Atlas|
|102|   B|Birds|
|103|   B|Birds|
|104|   C| NULL|
|105|   C| NULL|
|106|   A|Atlas|
+---+----+-----+
```

**未登録コードだけを抽出する**

```text
+----+
|book|
+----+
|   C|
+----+
```

**章末の練習**

```text
+----+
| yen|
+----+
|4500|
+----+
```

## 第14章　重複と改訂を見分ける

**受信件数と異なる行数を比べる**

```text
received 4 distinct 3
```

**最新版に順位を付ける**

```text
+---+---+---+---+
| id|rev|qty|pos|
+---+---+---+---+
|101|  2|  4|  1|
|101|  1|  2|  2|
|102|  1|  1|  1|
+---+---+---+---+
```

**一注文一行にそろえる**

```text
+---+---+---+
| id|rev|qty|
+---+---+---+
|101|  2|  4|
|102|  1|  1|
+---+---+---+
```

**章末の練習**

```text
received 9
latest 5
```

## 第15章　日別売上の累計を求める

**一日一行の表を作る**

```text
+----------+----+
|       day| yen|
+----------+----+
|2026-04-01|3200|
|2026-04-02|3900|
|2026-04-03|4200|
+----------+----+
```

**初日から当日までを足す**

```text
+----------+----+----------+
|       day| yen|cumulative|
+----------+----+----------+
|2026-04-01|3200|      3200|
|2026-04-02|3900|      7100|
|2026-04-03|4200|     11300|
+----------+----+----------+
```

**前日との差を読む**

```text
+----------+------+
|       day|change|
+----------+------+
|2026-04-01|  NULL|
|2026-04-02|   700|
|2026-04-03|   300|
+----------+------+
```

**章末の練習**

```text
+----------+--------+
|       day|last_two|
+----------+--------+
|2026-04-01|    3200|
|2026-04-02|    7100|
|2026-04-03|    8100|
+----------+--------+
```

## 第16章　店舗を列に展開する

**縦長の小計を作る**

```text
+----------+-----+--------+
|       day| shop|sum(yen)|
+----------+-----+--------+
|2026-04-01|Kanda|    2400|
|2026-04-01| Ueno|     800|
|2026-04-02|Kanda|    2400|
|2026-04-02| Ueno|    1500|
|2026-04-03|Kanda|    3000|
|2026-04-03| Ueno|    1200|
+----------+-----+--------+
```

**二店舗を列にする**

```text
+----------+-----+----+
|       day|Kanda|Ueno|
+----------+-----+----+
|2026-04-01| 2400| 800|
|2026-04-02| 2400|1500|
|2026-04-03| 3000|1200|
+----------+-----+----+
```

**横に足して日別合計を出す**

```text
+----------+-----+
|       day|total|
+----------+-----+
|2026-04-01| 3200|
|2026-04-02| 3900|
|2026-04-03| 4200|
+----------+-----+
```

**章末の練習**

```text
+----------+
|difference|
+----------+
|      1800|
+----------+
```

## 第17章　JSON の明細を一行ずつ展開する

**文字列に構造を与える**

```text
+---+-----+
| id|items|
+---+-----+
|201|    2|
+---+-----+
```

**配列を行に変える**

```text
+---+----+---+
| id|book|qty|
+---+----+---+
|201|   A|  2|
|201|   B|  1|
+---+----+---+
```

**伝票数と冊数を数え分ける**

```text
+------+-----+-----+
|orders|lines|books|
+------+-----+-----+
|     1|    2|    3|
+------+-----+-----+
```

**章末の練習**

```text
+-------+
|books_a|
+-------+
|      2|
+-------+
```

## 第18章　異なる列を持つ配送分を連結する

**旧形式と新形式を用意する**

```text
old ['id', 'shop']
new ['delivery', 'shop', 'id']
```

**列名で合わせる**

```text
+---+-----+--------+
| id| shop|delivery|
+---+-----+--------+
|101|Kanda|    NULL|
|102| Ueno|    NULL|
|103|Kanda|    NULL|
|104| Ueno|    NULL|
|105|Kanda|    NULL|
|106| Ueno|    NULL|
|107| Ueno|    mail|
+---+-----+--------+
```

**新形式の到着件数を照合する**

```text
+--------+-----+
|all_rows|known|
+--------+-----+
|       7|    1|
+--------+-----+
```

**章末の練習**

```text
+-------+-----+
| method|count|
+-------+-----+
|   mail|    1|
|unknown|    6|
+-------+-----+
```

## 第19章　明細と集計の食い違いを探す

**比較する二つの一覧を作る**

```text
original 6 copy 5
```

**原本にだけある行を調べる**

```text
+---+---+
| id|qty|
+---+---+
|104|  1|
+---+---+
```

**逆向きの差も確かめる**

```text
extra rows 0
```

**章末の練習**

```text
+---+---+
| id|qty|
+---+---+
|101|  2|
+---+---+
```

## 第20章　小さな日報をファイルで渡す

**日報の中身を作る**

```text
+-----+----+
| shop| yen|
+-----+----+
|Kanda|7800|
| Ueno|3500|
+-----+----+
```

**見出し付きで保存する**

```text
part files 1
```

**受け取る側から内容を確かめる**

```text
shop,yen
Kanda,7800
Ueno,3500
```

**章末の練習**

```text
+-----+-----+
|shops|  yen|
+-----+-----+
|    2|11300|
+-----+-----+
```

## 第21章　実行計画を読み、計算の始まりを知る

**変換を組み立てる**

```text
['value']
UI port 4040
```

**計画を下からたどる**

```text
== Physical Plan ==
*(1) Project [(id#1538L * 10) AS value#1542L]
+- *(1) Filter ((id#1538L % 2) = 0)
   +- *(1) Range (0, 8, step=1, splits=2)
```

**結果を取り出す**

```text
+-----+
|value|
+-----+
|    0|
|   20|
|   40|
|   60|
+-----+
```

**章末の練習**

```text
+-----+
|value|
+-----+
|   10|
|   30|
|   50|
|   70|
+-----+
```

## 第22章　パーティションごとの行数を測る

**四分割した連番を作る**

```text
partitions 4
```

**各分割の大きさを確かめる**

```text
+----+-----+
|part|count|
+----+-----+
|   0|    3|
|   1|    3|
|   2|    3|
|   3|    3|
+----+-----+
```

**二分割にまとめる**

```text
partitions 2 rows 12
```

**章末の練習**

```text
partitions 1 rows 12
```

## 第23章　キーでデータを配り直す

**商品に見立てた三種類のキーを作る**

```text
+----+-----+
|code|count|
+----+-----+
|   0|    4|
|   1|    4|
|   2|    4|
+----+-----+
```

**キーで再分割する**

```text
+----+----+
|code|part|
+----+----+
|   0|   1|
|   1|   1|
|   2|   0|
+----+----+
```

**一つのキーの行き先を検算する**

```text
+----+------------+
|code|destinations|
+----+------------+
|   0|           1|
|   1|           1|
|   2|           1|
+----+------------+
```

**章末の練習**

```text
+----+-----+
|code|count|
+----+-----+
|   0|    4|
|   1|    4|
|   2|    4|
+----+-----+
```

## 第24章　小さなマスターを配って結合する

**配布する表の大きさを調べる**

```text
master rows 3
```

**結合方式を確かめる**

```text
BroadcastHashJoin True
```

**書名別の冊数を照合する**

```text
+-----+--------+
|title|sum(qty)|
+-----+--------+
|Atlas|       3|
|Birds|       4|
|Coast|       3|
+-----+--------+
```

**章末の練習**

```text
before 6 after 8
```

## 第25章　再利用する中間結果をキャッシュする

**保存を予約し、計算を実行する**

```text
rows 6 cached True
```

**同じ表から二種類の報告を作る**

```text
+-----+--------+
| shop|sum(yen)|
+-----+--------+
|Kanda|    7800|
| Ueno|    3500|
+-----+--------+

+----+--------+
|book|sum(yen)|
+----+--------+
|   A|    3600|
|   B|    3200|
|   C|    4500|
+----+--------+
```

**キャッシュを解放する**

```text
cached False rows 6
```

**章末の練習**

```text
+-----+
|  yen|
+-----+
|11300|
+-----+
```

## 第26章　偏ったキーを二段階で集計する

**偏りを件数で見る**

```text
+-----+-----+
| shop|count|
+-----+-----+
|Kanda|   27|
| Ueno|    3|
+-----+-----+
```

**店舗の中をさらに分ける**

```text
+-----+------+-----+
| shop|bucket|count|
+-----+------+-----+
|Kanda|     0|    9|
|Kanda|     1|    9|
|Kanda|     2|    9|
| Ueno|     0|    1|
| Ueno|     1|    1|
| Ueno|     2|    1|
+-----+------+-----+
```

**補助キーを外してまとめる**

```text
+-----+----+
| shop|rows|
+-----+----+
|Kanda|  27|
| Ueno|   3|
+-----+----+
```

**章末の練習**

```text
+-----+-------+------+
| shop|buckets|orders|
+-----+-------+------+
|Kanda|      3|    27|
| Ueno|      3|     3|
+-----+-------+------+
```

## 第27章　ディレクトリ分割で読み取り範囲を絞る

**店舗別のフォルダーを作る**

```text
['shop=Kanda', 'shop=Ueno']
```

**分割列で対象を絞る**

```text
store filter True
```

**実際の明細を照合する**

```text
+---+----+
| id|shop|
+---+----+
|102|Ueno|
|104|Ueno|
|106|Ueno|
+---+----+
```

**章末の練習**

```text
+-----+
|books|
+-----+
|    7|
+-----+
```

## 第28章　到着済みのファイルをストリームで読む

**受信フォルダーに伝票を置く**

```text
streaming True
```

**到着済みの分を処理する**

```text
active False
```

**出力を静的な表として読む**

```text
+---+---+
| id|qty|
+---+---+
|101|  2|
|102|  1|
+---+---+
```

**章末の練習**

```text
+-----+-----+
|slips|books|
+-----+-----+
|    2|    3|
+-----+-----+
```

## 第29章　処理位置を引き継いで再開する

**一つ目のファイルを処理する**

```text
rows 1
```

**新着を置いて再開する**

```text
+---+
| id|
+---+
|101|
|102|
+---+
```

**新着がない状態でもう一度起動する**

```text
+---+-----+
| id|count|
+---+-----+
|101|    1|
|102|    1|
+---+-----+
```

**章末の練習**

```text
+---+-----+
| id|count|
+---+-----+
|101|    2|
|102|    1|
+---+-----+
```

## 第30章　総合演習　閉店報告を作って検算する

**訂正を一度だけ採用する**

```text
+---+---+---+
| id|qty|rev|
+---+---+---+
|102|  2|  2|
+---+---+---+
```

**店舗別の閉店報告を保存する**

```text
+-----+-----+----+
| shop|slips| yen|
+-----+-----+----+
|Kanda|    3|7800|
| Ueno|    3|4300|
+-----+-----+----+
```

**異なる経路で全店合計を検算する**

```text
expected 12100 actual 12100 slips 6
```

**章末の練習**

```text
+-----+------+
| shop|change|
+-----+------+
|Kanda|     0|
| Ueno|   800|
+-----+------+
```

## Quick Start の追加検証

| 実行した入口 | 確認した値 |
|---|---|
| PySpark シェル | Spark 4.3.0、176 行、先頭行は # Apache Spark |
| Scala シェル | 176 行、Spark を含む 20 行、1 行の最大語数 16 |
| Python で直接起動／spark-submit | どちらも小文字の a は 119 行、b は 84 行 |
| Scala 2.13.18・sbt 1.11.7 で package した JAR | a 119、b 84 |
| Java 21・Maven 3.9.11 で package した JAR | a 119、b 84 |
| Python 補助モジュールを ZIP で配布 | digit lines 40 |
| 公式配布版の pi.py／SparkPi | 3.135880／3.143115715578578（乱数で変動） |
| 公式配布版の dataframe.R | 最後の照会で Justin を取得 |
| 第 30 章を spark-submit で実行 | 6 件、12,100 円、訂正による増加は上野店の 800 円 |

# 第4部　宣言型パイプラインの実測結果

本文と解答例は各章とも別の作業場所で実行し、出力された Parquet を読みました。行の順序は比較のために整えています。

## 第31章　伝票一覧を定義し、計画と実行を比べる

**本文の出力表**

```text
[receipts]
  id=101  shop=Kanda
  id=102  shop=Ueno
  id=103  shop=Kanda
  id=104  shop=Ueno
  id=105  shop=Kanda
  id=106  shop=Ueno
```

**章末の answer 表**

```text
[answer]
  shop=Kanda  slips=3
  shop=Ueno  slips=3
```


## 第32章　Python で一枚ごとの売上を保存する

**本文の出力表**

```text
[lines]
  id=101  book=A  yen=2400
  id=102  book=B  yen=800
  id=103  book=B  yen=2400
  id=104  book=C  yen=1500
  id=105  book=C  yen=3000
  id=106  book=A  yen=1200
```

**章末の answer 表**

```text
[answer]
  total=11300
```


## 第33章　一時ビューで金額の式を共有する

**本文の出力表**

```text
[shops]
  shop=Kanda  yen=7800
  shop=Ueno  yen=3500
```

**章末の answer 表**

```text
[answer]
  shop=Kanda  largest=3000
  shop=Ueno  largest=1500
```


## 第34章　SQL の依存関係から売上のピークを探す

**本文の出力表**

```text
[daily]
  day=2026-04-01  yen=3200
  day=2026-04-02  yen=3900
  day=2026-04-03  yen=4200
[peak]
  day=2026-04-03  yen=4200
```

**章末の answer 表**

```text
[answer]
  day=2026-04-01  yen=3200
  day=2026-04-02  yen=3900
```


## 第35章　店舗別の表をループで登録する

**本文の出力表**

```text
[sales_kanda]
  id=101  yen=2400
  id=103  yen=2400
  id=105  yen=3000
[sales_ueno]
  id=102  yen=800
  id=104  yen=1500
  id=106  yen=1200
```

**章末の answer 表**

```text
[answer]
  shop=Kanda  yen=7800
  shop=Ueno  yen=3500
```


## 第36章　到着した CSV をストリーミング表へ読む

**本文の出力表**

```text
[arrivals]
  id=101  day=2026-04-01  shop=Kanda  book=A  qty=2  price=1200
  id=102  day=2026-04-01  shop=Ueno  book=B  qty=1  price=800
  id=103  day=2026-04-02  shop=Kanda  book=B  qty=3  price=800
```

**章末の answer 表**

```text
[answer]
  slips=3  copies=6
```


## 第37章　二つの到着口を一つのストリームに集める

**本文の出力表**

```text
[merged]
  id=101  day=2026-04-01  shop=Kanda  book=A  qty=2  price=1200
  id=102  day=2026-04-01  shop=Ueno  book=B  qty=1  price=800
  id=103  day=2026-04-02  shop=Kanda  book=B  qty=3  price=800
  id=104  day=2026-04-02  shop=Ueno  book=C  qty=1  price=1500
  id=105  day=2026-04-03  shop=Kanda  book=C  qty=2  price=1500
  id=106  day=2026-04-03  shop=Ueno  book=A  qty=1  price=1200
```

**章末の answer 表**

```text
[answer]
  slips=6  ids=6
```


## 第38章　不正な伝票を検査用の表に分ける

**本文の出力表**

```text
[accepted]
  id=101  yen=2400
  id=102  yen=800
  id=103  yen=2400
  id=104  yen=1500
  id=105  yen=3000
  id=106  yen=1200
[rejected]
  id=107  qty=0  price=1200
```

**章末の answer 表**

```text
[answer]
  inspected_slips=7
```


## 第39章　更新対象を選んで書籍別の冊数を出す

**本文の出力表**

```text
[stock]
  book=A  copies=3
  book=B  copies=4
  book=C  copies=3
```

**章末の answer 表**

```text
[answer]
  copies=10
```


## 第40章　訂正を反映した閉店報告を宣言する

**本文の出力表**

```text
[closing]
  shop=Kanda  slips=3  yen=7800
  shop=Ueno  slips=3  yen=4300
```

**章末の answer 表**

```text
[answer]
  correction=800
```

# 第5部　各回と練習の実測結果

実習用サーバーを章ごとに起動し、各 CLI 実行後の照合 SQL と最終状態に対する練習 SQL の出力を記録しました。

## 第41章　二店から一つの台帳へ追記する

```text
第1回の照合
  id=101  shop=Kanda  qty=2  price=1200
  id=102  shop=Ueno  qty=1  price=800
  id=103  shop=Kanda  qty=3  price=800
  id=104  shop=Ueno  qty=1  price=1500
  id=105  shop=Kanda  qty=2  price=1500
  id=106  shop=Ueno  qty=1  price=1200

練習の照合
  shop=Kanda  yen=7800
  shop=Ueno  yen=3500
```

## 第42章　SQL の追記フローで翌便を受け取る

```text
第1回の照合
  shop=Kanda  slips=3

第2回の照合
  shop=Kanda  slips=3
  shop=Ueno  slips=4

練習の照合
  slips=7  ids=6
```

## 第43章　Auto CDC で改訂後の冊数に更新する

```text
第1回の照合
  id=101  qty=2  rev=1
  id=102  qty=1  rev=1

第2回の照合
  id=101  qty=2  rev=1
  id=102  qty=2  rev=2

練習の照合
  yen=4000
```

## 第44章　取消通知を SQL で現在表に反映する

```text
第1回の照合
  id=101  shop=Kanda  qty=2
  id=102  shop=Ueno  qty=1
  id=103  shop=Kanda  qty=3

第2回の照合
  id=102  shop=Ueno  qty=1
  id=103  shop=Kanda  qty=3

練習の照合
  slips=2  yen=3200
```

## 第45章　遅れて届く改訂と再送を三回に分けて試す

```text
第1回の照合
  id=101  qty=2  rev=1
  id=102  qty=1  rev=1

第2回の照合
  id=101  qty=4  rev=3

第3回の照合
  id=101  qty=4  rev=3

練習の照合
  id=101  yen=4800
```

## 第46章　複合キーと二段の順序で明細を更新する

```text
第1回の照合
  id=101  line=1  book=A  qty=4
  id=101  line=2  book=B  qty=1

練習の照合
  id=101  yen=5600
```

## 第47章　JSON Sink で受注を配送係に渡す

```text
第1回の照合
  id=101  shop=Kanda  yen=2400
  id=102  shop=Ueno  yen=800
  id=103  shop=Kanda  yen=2400
  id=104  shop=Ueno  yen=1500
  id=105  shop=Kanda  yen=3000
  id=106  shop=Ueno  yen=1200

練習の照合
  shop=Kanda  yen=7800
  shop=Ueno  yen=3500
```

## 第48章　テキスト Sink で棚出し用の指示を作る

```text
第1回の照合
  value=Kanda|101|A|2
  value=Kanda|103|B|3
  value=Kanda|105|C|2
  value=Ueno|102|B|1
  value=Ueno|104|C|1
  value=Ueno|106|A|1

練習の照合
  shop=Kanda  copies=7
  shop=Ueno  copies=3
```

## 第49章　指定した表だけ全量再計算する

```text
第1回の照合
  id=101  yen=2400
  id=102  yen=800

第2回の照合
  id=101  yen=2400
  id=102  yen=800

第3回の照合
  id=101  yen=2500
  id=102  yen=900

練習の照合
  yen=3400  copies=3
```

## 第50章　全量更新後の台帳と配送済みファイルを突き合わせる

```text
第1回の照合
  bills=6  yen=11300  deliveries=6

第2回の照合
  bills=3  yen=7800  deliveries=6

練習の照合
  sold=7  exported=10
```

# 第6部　履歴・復旧・配信の実測結果

## 第51章　訂正前と訂正後の注文を履歴に残す

### 訂正前の売上を SCD Type 2 で残す

```text
第1回の照合
  id=101  qty=2  since=1  until=None
  id=102  qty=1  since=1  until=None

第2回の照合
  id=101  qty=2  since=1  until=None
  id=102  qty=1  since=1  until=2
  id=102  qty=2  since=2  until=None

練習の照合
  current_yen=4000
```

## 第52章　遅着した訂正を挿入し、過去の請求額を読む

### 遅着した改訂で過去の有効区間を割る

```text
第1回の照合　JVM 211354　更新前 0 行
表 UUID 281f5705-6574-40c5-abeb-8c425741a6a5
コミット済みバッチ 0
  id=101  qty=2  since=1  until=3
  id=101  qty=4  since=3  until=None

第2回の照合　JVM 217499　更新前 2 行
表 UUID 281f5705-6574-40c5-abeb-8c425741a6a5
コミット済みバッチ 0,1
  id=101  qty=2  since=1  until=2
  id=101  qty=3  since=2  until=3
  id=101  qty=4  since=3  until=None

練習の照合
  id=101  yen_at_2=3600
```

### 遅着した改訂を差し込み、過去時点の注文を読む

[本文・練習の端末図](../course/images/ch52)

```text
第1回の照合
  id=101  qty=2  since=1  until=3
  id=101  qty=4  since=3  until=None

第2回の照合
  id=101  qty=2  since=1  until=2
  id=101  qty=3  since=2  until=3
  id=101  qty=4  since=3  until=None

練習の照合
  id=101  qty=3  yen=3600
```

## 第53章　取消・再受付の空白と古い再送を扱う

### 取消と再受付の間を空白のまま残す

```text
第1回の照合　JVM 221872　更新前 0 行
表 UUID 5f640110-86fb-4997-8df1-47d56e2b003f
コミット済みバッチ 0
  id=102  qty=1  since=1  until=None

第2回の照合　JVM 227912　更新前 1 行
表 UUID 5f640110-86fb-4997-8df1-47d56e2b003f
コミット済みバッチ 0,1
  id=102  qty=1  since=1  until=2

第3回の照合　JVM 233615　更新前 1 行
表 UUID 5f640110-86fb-4997-8df1-47d56e2b003f
コミット済みバッチ 0,1,2
  id=102  qty=1  since=1  until=2
  id=102  qty=3  since=4  until=None

練習の照合
  active_at_3=0
```

### 取消から再受付までの空白を履歴で確かめる

[本文・練習の端末図](../course/images/ch53)

```text
第1回の照合
  id=102  qty=1  since=1  until=None

第2回の照合
  id=102  qty=1  since=1  until=2

第3回の照合
  id=102  qty=1  since=1  until=2
  id=102  qty=3  since=4  until=None

練習の照合
  active_at_3=0
```

### 取消のあとで古い版が届いたときの現在表

[本文・練習の端末図](../course/images/stale-delete)

```text
第1回の照合　JVM 220347　更新前 0 行
表 UUID 445351e6-32c2-4e82-84d8-273a21724bb5
コミット済みバッチ 0
  id=101  shop=Kanda  qty=2  rev=1
  id=102  shop=Ueno  qty=1  rev=1

第2回の照合　JVM 223656　更新前 2 行
表 UUID 445351e6-32c2-4e82-84d8-273a21724bb5
コミット済みバッチ 0,1
  id=101  shop=Kanda  qty=4  rev=3

第3回の照合　JVM 228977　更新前 1 行
表 UUID 445351e6-32c2-4e82-84d8-273a21724bb5
コミット済みバッチ 0,1,2
  id=101  shop=Kanda  qty=4  rev=3

練習の照合
  yen=4800
```

## 第54章　前日の原本を移し、永続台帳から再開する

### 初便の原本を移しても訂正を引き継ぐ

```text
第1回の照合　JVM 211382　更新前 0 行
表 UUID 411fbefc-2e25-4ce3-b810-155645b5ba54
コミット済みバッチ 0
  id=101  shop=Kanda  qty=2  rev=1
  id=102  shop=Ueno  qty=1  rev=1

第2回の照合　JVM 216911　更新前 2 行
表 UUID 411fbefc-2e25-4ce3-b810-155645b5ba54
コミット済みバッチ 0,1
  id=101  shop=Kanda  qty=2  rev=1
  id=102  shop=Ueno  qty=2  rev=2
  id=103  shop=Kanda  qty=3  rev=1

練習の照合
  slips=3  yen=6400
```

### JVM を終了し、永続カタログから台帳を開き直す

[本文・練習の端末図](../course/images/ch54)

```text
第1回の照合
JVM pid=168180  更新前の保存行数=0
コミット済みバッチ 0
  id=101  shop=Kanda  qty=2
  id=102  shop=Ueno  qty=1

第2回の照合
JVM pid=171208  更新前の保存行数=2
コミット済みバッチ 0, 1
  id=101  shop=Kanda  qty=2
  id=102  shop=Ueno  qty=1
  id=103  shop=Kanda  qty=3

練習の照合
  slips=3  yen=5600
```

## 第55章　空の便と同じ内容の再入荷を見分ける

### 空の便と同じ内容の再入荷を見分ける

```text
第1回の照合　JVM 233247　更新前 0 行
表 UUID e74f9ef4-10b6-48be-990f-39a256cae4b2
コミット済みバッチ 0
  orders=2  copies=3

第2回の照合　JVM 236227　更新前 2 行
表 UUID e74f9ef4-10b6-48be-990f-39a256cae4b2
コミット済みバッチ 0
  orders=2  copies=3

第3回の照合　JVM 238464　更新前 2 行
表 UUID e74f9ef4-10b6-48be-990f-39a256cae4b2
コミット済みバッチ 0,1
  orders=2  copies=3

練習の照合
  id=101  rev=1
  id=102  rev=1
```

### 新着のない再起動と、次便からの再開を比べる

[本文・練習の端末図](../course/images/ch55)

```text
第1回の照合
JVM pid=177155  更新前の保存行数=0
コミット済みバッチ 0
  slips=2  ids=2

第2回の照合
JVM pid=183986  更新前の保存行数=2
コミット済みバッチ 0
  slips=2  ids=2

第3回の照合
JVM pid=186129  更新前の保存行数=2
コミット済みバッチ 0, 1
  slips=3  ids=3

練習の照合
  shop=Kanda  copies=5
  shop=Ueno  copies=1
```

## 第56章　Kafka に注文を送り、別の消費者で照合する

### Kafka Sink で注文を送り、独立した消費者で読む

```text
第1回の照合
Kafka CLI と照合済み  6 件
  id=101  shop=Kanda
  id=102  shop=Ueno
  id=103  shop=Kanda
  id=104  shop=Ueno
  id=105  shop=Kanda
  id=106  shop=Ueno

練習の照合
  yen=11300
```

## 第57章　配信位置と注文番号を区別して再送を数える

### Kafka の別オフセットに現れた同じ注文を数える

```text
第1回の照合　JVM 214680　更新前 0 行
表 UUID 8980df4a-6a01-4b25-9afa-79d7007feefe
コミット済みバッチ 0
Kafka 2 件　業務イベント 2 件
  partition=0  offset=0  id=101  rev=1
  partition=0  offset=1  id=102  rev=1

第2回の照合　JVM 219220　更新前 2 行
表 UUID 8980df4a-6a01-4b25-9afa-79d7007feefe
コミット済みバッチ 0,1
Kafka 3 件　業務イベント 2 件
Kafka CLI と照合済み  3 件
  partition=0  offset=0  id=101  rev=1
  partition=0  offset=1  id=102  rev=1
  partition=0  offset=2  id=102  rev=1

練習の照合
  messages=3  events=2  yen=3200
```

### 配信先パーティションとオフセットで伝票を特定する

[本文・練習の端末図](../course/images/ch57)

```text
第1回の照合
Kafka CLI と照合済み  6 件
  partition=0  id=101  offset=0
  partition=0  id=103  offset=1
  partition=0  id=105  offset=2
  partition=1  id=102  offset=0
  partition=1  id=104  offset=1
  partition=1  id=106  offset=2

練習の照合
  partition=0  slips=3  positions=3
  partition=1  slips=3  positions=3
```

## 第58章　再送を含む原票から現在額と履歴額を求める

### 訂正の重複配送で膨らむ受信金額を検算する

```text
第1回の照合　JVM 227982　更新前 0 行
表 UUID 0c03c568-6683-484a-9b1c-26f26f80783a
コミット済みバッチ 0
Kafka 2 件　業務イベント 2 件
  id=101  shop=Kanda  qty=2  rev=1
  id=102  shop=Ueno  qty=1  rev=1

第2回の照合　JVM 233719　更新前 2 行
表 UUID 0c03c568-6683-484a-9b1c-26f26f80783a
コミット済みバッチ 0,1
Kafka 3 件　業務イベント 3 件
  id=101  shop=Kanda  qty=2  rev=1
  id=102  shop=Ueno  qty=2  rev=2

第3回の照合　JVM 237834　更新前 2 行
表 UUID 0c03c568-6683-484a-9b1c-26f26f80783a
コミット済みバッチ 0,1,2
Kafka 5 件　業務イベント 3 件
Kafka CLI と照合済み  5 件
  id=101  shop=Kanda  qty=2  rev=1
  id=102  shop=Ueno  qty=2  rev=2

練習の照合
  raw_yen=7200  current_yen=4000
```

### 同じ Kafka キーの訂正を受け手で集計する

[本文・練習の端末図](../course/images/ch58)

```text
第1回の照合
  id=101  rev=1  qty=2
  id=102  rev=1  qty=1

第2回の照合
Kafka CLI と照合済み  3 件
  id=101  rev=1  qty=2
  id=102  rev=1  qty=1
  id=102  rev=2  qty=2

練習の照合
  current_yen=4000
```

### 二度届いた遅延訂正を履歴の一区間に収める

[本文・練習の端末図](../course/images/late-replay)

```text
第1回の照合　JVM 214698　更新前 0 行
表 UUID 96d8eef4-72b8-49ad-a7a0-fb1882666a00
コミット済みバッチ 0
Kafka 2 件　業務イベント 2 件
  id=101  qty=2  since=1  until=3
  id=101  qty=4  since=3  until=None

第2回の照合　JVM 220256　更新前 2 行
表 UUID 96d8eef4-72b8-49ad-a7a0-fb1882666a00
コミット済みバッチ 0,1
Kafka 4 件　業務イベント 3 件
Kafka CLI と照合済み  4 件
  id=101  qty=2  since=1  until=2
  id=101  qty=3  since=2  until=3
  id=101  qty=4  since=3  until=None

練習の照合
  messages=4  versions=3  yen_at_2=3600
```

## 第59章　店舗キーと明細キーの移行を全量再構築する

### 店舗ごとの番号にキーを移行し、拒否後に全量再構築する

```text
第1回の照合
  id=101  shop=Ueno  qty=1

第2回の照合
AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT
  id=101  shop=Ueno  qty=1

第3回の照合
  id=101  shop=Kanda  qty=3
  id=101  shop=Ueno  qty=1

練習の照合
  orders=2  yen=4400
```

### 明細キーで履歴を再構築し、移行後の増分を確かめる

[本文・練習の端末図](../course/images/ch60)

```text
第1回の照合
  id=101  line=1  qty=2  since=1  until=2
  id=101  line=2  qty=1  since=2  until=None

第2回の照合
AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT
  id=101  line=1  qty=2  since=1  until=2
  id=101  line=2  qty=1  since=2  until=None

第3回の照合
  id=101  line=1  qty=2  since=1  until=3
  id=101  line=1  qty=3  since=3  until=None
  id=101  line=2  qty=1  since=2  until=None

第4回の照合
  id=101  line=1  qty=2  since=1  until=3
  id=101  line=1  qty=3  since=3  until=None
  id=101  line=2  qty=1  since=2  until=4
  id=101  line=2  qty=2  since=4  until=None

練習の照合
  yen_at_2=3200
```

### 同じ番号を使う二店の履歴を別々に復旧する

[本文・練習の端末図](../course/images/shop-key)

```text
第1回の照合　JVM 237504　更新前 0 行
表 UUID 9536eda0-4406-4446-962d-65c3e0455405
コミット済みバッチ 0
  shop=Kanda  id=101  qty=2  since=1  until=None
  shop=Ueno  id=101  qty=1  since=1  until=None

第2回の照合　JVM 241723　更新前 2 行
表 UUID 9536eda0-4406-4446-962d-65c3e0455405
コミット済みバッチ 0,1
  shop=Kanda  id=101  qty=2  since=1  until=None
  shop=Ueno  id=101  qty=1  since=1  until=2
  shop=Ueno  id=101  qty=2  since=2  until=None

第3回の照合　JVM 244302　更新前 3 行
表 UUID 9536eda0-4406-4446-962d-65c3e0455405
コミット済みバッチ 0,1,2
  shop=Kanda  id=101  qty=2  since=1  until=3
  shop=Kanda  id=101  qty=3  since=3  until=None
  shop=Ueno  id=101  qty=1  since=1  until=2
  shop=Ueno  id=101  qty=2  since=2  until=None

練習の照合
  shop=Kanda  yen_at_2=2400
  shop=Ueno  yen_at_2=1600
```

## 第60章　総合演習　受信 JVM の異常終了から閉店報告を復元する

### result-1.txt

```text
第1回の照合　JVM 255412　更新前 0 行
表 UUID 2c1bac4e-f95f-4a60-8092-2d05a06a67a4
コミット済みバッチ 0
Kafka 6 件　業務イベント 6 件
  shop=Kanda  orders=3  yen=7800
  shop=Ueno  orders=3  yen=3500
```

### result-2.txt

```text
第2回の照合　JVM 256870　更新前 6 行
表 UUID 2c1bac4e-f95f-4a60-8092-2d05a06a67a4
コミット済みバッチ 0,1
Kafka 8 件　業務イベント 8 件
  shop=Kanda  orders=3  yen=7800
  shop=Ueno  orders=2  yen=2800
```

### interrupted.txt

```text
JVM 258288  SIGKILL -9  offsets/2 あり  commits/2 なし
```

### result-3.txt

```text
第3回の照合　JVM 259010　更新前 7 行
表 UUID 2c1bac4e-f95f-4a60-8092-2d05a06a67a4
コミット済みバッチ 0,1,2
Kafka 11 件　業務イベント 8 件
Kafka CLI と照合済み  11 件
JVM 258288  SIGKILL -9  offsets/2 あり  commits/2 なし
  shop=Kanda  orders=3  yen=7800
  shop=Ueno  orders=2  yen=2800
```

### history-audit.txt

```text
原票と全履歴の照合
id   shop   qty  price  since  until
101  Kanda    2   1200      1  現行
102  Ueno     1    800      1  2
102  Ueno     2    800      2  現行
103  Kanda    3    800      1  現行
104  Ueno     1   1500      1  2
105  Kanda    2   1500      1  現行
106  Ueno     1   1200      1  現行
神田 7800 円  上野 2800 円
```

### practice.txt

```text
練習の照合
  messages=11  events=8  kafka_yen=10600  ledger_yen=10600
```

[通常終了で同じ三便を処理した対照実験の端末図](../course/images/closing)
