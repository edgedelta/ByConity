#!/usr/bin/env bash
# Tags: no-fasttest

# An Avro map with zero blocks (empty map) must still produce one row in the Map column.

set -e

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query="DROP TABLE IF EXISTS avro_empty_map"
${CLICKHOUSE_CLIENT} --query="CREATE TABLE avro_empty_map (id Int64, m Map(String, String) KV) ENGINE = CnchMergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} --query="INSERT INTO avro_empty_map VALUES (1, {'a': 'x'}), (2, {}), (3, {'b': 'y', 'c': 'z'}), (4, {})"

${CLICKHOUSE_CLIENT} --query="SELECT * FROM avro_empty_map ORDER BY id FORMAT Avro" > "${CLICKHOUSE_TMP}"/avro_empty_map.avro
${CLICKHOUSE_CLIENT} --query="TRUNCATE TABLE avro_empty_map"
cat "${CLICKHOUSE_TMP}"/avro_empty_map.avro | ${CLICKHOUSE_CLIENT} --query="INSERT INTO avro_empty_map FORMAT Avro"
${CLICKHOUSE_CLIENT} --query="SELECT * FROM avro_empty_map ORDER BY id"

rm -f "${CLICKHOUSE_TMP}"/avro_empty_map.avro
${CLICKHOUSE_CLIENT} --query="DROP TABLE avro_empty_map"
