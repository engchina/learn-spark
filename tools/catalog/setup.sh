#!/usr/bin/env bash
# 第5部の実習用カタログを、現在の PySpark と同じ版で組み立てる。
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
dest="$root/.lab/catalog"
mkdir -p "$dest"
build=$(mktemp -d "$dest/build.XXXXXXXX")
trap 'rm -rf "$build"' EXIT
module=spark-catalyst_2.13
jar_name="$module-4.3.0-tests.jar"
curl -fLsS "https://repo.maven.apache.org/maven2/org/apache/spark/$module/4.3.0/$jar_name" -o "$build/$jar_name"
(cd "$build" && echo "23d8058c25021b63238a18fe79daccde99760853703afaf897b36ffba78d08ea  $jar_name" | sha256sum -c -)
jars=$(python -c 'import pyspark, pathlib; assert pyspark.__version__ == "4.3.0"; print(pathlib.Path(pyspark.__file__).parent / "jars")')
javac -cp "$build/$jar_name:$jars/*" -d "$build" "$root/tools/catalog/BookCatalog.java"
jar cf "$build/bookshop.jar" -C "$build" bookshop
mv "$build/$jar_name" "$build/bookshop.jar" "$dest/"
