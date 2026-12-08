# 実習用 Iceberg コネクター

Spark 本体は 4.3.0、Scala は 2.13 です。第 6 部では Apache Iceberg の Spark 4.2 向けスナップショットをこの組み合わせで実測しました。他の Spark・Iceberg 版への互換性や本番サポートは検証の対象外です。スナップショット配布期限の後も追試できるよう、取得した JAR を改変せずに収録しています。ライセンスと NOTICE は JAR に含まれます。

- [Apache の配布元](https://repository.apache.org/content/repositories/snapshots/org/apache/iceberg/iceberg-spark-runtime-4.2_2.13/1.13.0-SNAPSHOT/iceberg-spark-runtime-4.2_2.13-1.13.0-20261208.002126-82.jar)
- [ビルド元のコミット](https://github.com/apache/iceberg/commit/a7042f7a1f632152d7f6301599d0f2091c94d876)

リポジトリのルートで次を実行します。

```bash
(cd tools/iceberg && sha256sum -c SHA256SUMS)
```
