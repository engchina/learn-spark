# 制作・検証ノート

書籍版は JIS B5（182 × 257 mm）の横組みです。綴じ側に余白を取り、PDF の本文とコードは文字情報を保持します。各章にはコード、端末で確認する箇所、章末の問いと解答例を備えています。

## 図版と出力の由来

第 1 ～ 30 章の各 3 ステップは、WSL 2 の Ubuntu で章ごとに起動し直した Spark 4.3.0 で実行しました。端末図は Bash の疑似端末を xterm.js に接続し、入力を待っている実画面を Chromium で撮影した PNG です。第 1 章の Windows 側の図は PowerShell、第 2・3 章の対話シェルはそれぞれ PySpark と Scala、第 21 章の Jobs は実行中の Spark Web UI を撮影しています。

実測結果の本文には、同じ教材を新しい作業場所で全章実行した回の標準出力を使いました。そのため、スクリーンショットと結果記録では一時的なポート番号や実行計画の識別子が異なることがあります。章末の 30 題も実際に実行しました。

実習環境は Ubuntu 24.04.3、Python 3.12.3、OpenJDK 21、PySpark 4.3.0 です。すでに導入済みの WSL を使用し、教材用に独立した仮想環境を作成しました。WSL の新規導入、Windows の再起動、apt update、システムパッケージの新規導入は今回の追試の対象外です。

## PDF を再生成する

日本語フォントには Noto Serif CJK JP と Noto Sans CJK JP、コードには DejaVu Sans Mono を使用します。Python の組版用パッケージと Chromium を導入後、教材のルートで実行します。BOOK_CHROMIUM を設定すると、すでに導入済みの Chromium の実行ファイルも選べます。

```bash
sudo apt install -y fonts-noto-cjk fonts-dejavu-core
python -m pip install markdown==3.11.4 playwright==1.65.3
python -m playwright install --with-deps chromium
python tools/publish.py
```

出力先は book/learn-spark-ja.pdf です。図の欠落や段落とページ番号の重なりがあれば生成を中断します。商業印刷に回す際は、印刷所の指定に合わせて表紙の背幅、塗り足し、色空間、入稿用 PDF の規格を調整してください。
