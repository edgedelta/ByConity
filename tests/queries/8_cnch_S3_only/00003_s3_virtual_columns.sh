#!/usr/bin/env bash

# s3() exposes _path (bucket/key) and _file per row, so queries can filter and alias on key segments.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. $CURDIR/../shell_config.sh

S3_SETTINGS="s3_ak_id = 'minio', s3_ak_secret = 'minio123', s3_region = 'cn-beijing', s3_endpoint = 'http://minio:9000', outfile_in_server_with_tcp = 1"
PREFIX="test_00003_s3_virtual_columns_$(date +%s%N)"

for f in c1/t1/a c1/t2/a c2/t1/a; do
    ${CLICKHOUSE_CLIENT} --query="SELECT number FROM numbers(2) INTO OUTFILE 's3://cnch/${PREFIX}/${f}.csv' FORMAT CSV SETTINGS ${S3_SETTINGS}"
done

S3="s3('http://minio:9000/cnch/${PREFIX}/{c1/t1,c1/t2,c2/t1}/*.csv', 'minio', 'minio123', 'CSV', 'x UInt64')"

echo "path and file"
${CLICKHOUSE_CLIENT} --query="SELECT x, replaceOne(_path, 'cnch/${PREFIX}/', ''), _file FROM ${S3} ORDER BY 2, x"

echo "filter on a key segment"
${CLICKHOUSE_CLIENT} --query="SELECT count() FROM ${S3} WHERE splitByChar('/', _path)[4] = 't1'"

echo "dotted aliases over key segments"
${CLICKHOUSE_CLIENT} --query="WITH splitByChar('/', _path)[3] AS \`ed.conf.id\`, splitByChar('/', _path)[4] AS \`ed.tag\` SELECT \`ed.conf.id\`, \`ed.tag\`, count() FROM ${S3} WHERE \`ed.tag\` = 't1' OR NOT (\`ed.conf.id\` = 'c1') GROUP BY \`ed.conf.id\`, \`ed.tag\` ORDER BY 1, 2"
