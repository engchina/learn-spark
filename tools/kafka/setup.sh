#!/usr/bin/env bash
# Spark 用クライアントと Kafka ブローカーは別々のクラスパスで動かす。
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/.lab"
dest="$root/.lab/kafka-4.3.2"
if [[ -d "$dest" ]]; then echo "$dest は準備済みです"; exit 0; fi
stage=$(mktemp -d "$root/.lab/kafka-setup.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
cd "$stage"
archive=kafka_2.13-4.3.2.tgz
if ! curl -fLsS --retry 2 "https://downloads.apache.org/kafka/4.3.2/$archive" -o "$archive"; then
    curl -fLsS --retry 2 "https://archive.apache.org/dist/kafka/4.3.2/$archive" -o "$archive"
fi
echo "023a48609152d9ca621709448e2db71ca080b96258447a7d39d2798c262a8526  $archive" | sha256sum -c -
tar -xzf "$archive"
mkdir kafka_2.13-4.3.2/connector
cd kafka_2.13-4.3.2/connector
get() {
    local group=$1 artifact=$2 version=$3 checksum=$4
    local file="$artifact-$version.jar"
    curl -fLsS --retry 2 "https://repo.maven.apache.org/maven2/$group/$artifact/$version/$file" -o "$file"
    echo "$checksum  $file" | sha256sum -c -
}
get org/apache/spark spark-sql-kafka-0-10_2.13 4.3.0 3e458fbf575e8bcdb58f2f3b1a6c51b60e47a75c627f242bc6911fb04de6939b
get org/apache/spark spark-token-provider-kafka-0-10_2.13 4.3.0 e36eeca0a3950518567fa8d744e9948880fdc79a478baadad00e305d145d97c9
get org/apache/kafka kafka-clients 3.9.2 014b4ef36884478a932641818b080c36a8f8e2e92dc771e800c9d2694f4f83d8
get org/apache/commons commons-pool2 2.13.1 f77a5060d6936a9144023584232f9de3f2248f1abfe156e9d31795f18770674f
mv -T "$stage/kafka_2.13-4.3.2" "$dest"
