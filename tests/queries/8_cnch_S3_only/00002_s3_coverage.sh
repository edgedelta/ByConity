#!/usr/bin/env bash

# s3() glob coverage: brace items are read in written order, s3_max_files_to_read / s3_max_bytes_to_read
# stop handing out files, and s3_report_coverage logs one S3Coverage line at query end.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. $CURDIR/../shell_config.sh

CLICKHOUSE_CLIENT=`echo ${CLICKHOUSE_CLIENT} | sed 's/'"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"'//g'`

S3_SETTINGS="s3_ak_id = 'minio', s3_ak_secret = 'minio123', s3_region = 'cn-beijing', s3_endpoint = 'http://minio:9000', outfile_in_server_with_tcp = 1"
PREFIX="test_00002_s3_coverage_$(date +%s%N)"

# Items m0 (2 files), m1 (empty), m2 (1 file), m3 (2 files); every file is "0\n1\n2\n" (6 bytes).
for f in m0/a m0/b m2/a m3/a m3/b; do
    ${CLICKHOUSE_CLIENT} --query="SELECT number FROM numbers(3) INTO OUTFILE 's3://cnch/${PREFIX}/${f}.csv' FORMAT CSV SETTINGS ${S3_SETTINGS}"
done

S3_URL="http://minio:9000/cnch/${PREFIX}/{m0,m1,m2,m3}/*.csv"

# Prints the result, then the coverage line without the query id.
function run()
{
    ${CLICKHOUSE_CLIENT} --send_logs_level=information --query="$1" 2>"${CLICKHOUSE_TMP}/00002_s3_coverage.log"
    grep -o 'S3Coverage: {.*}' "${CLICKHOUSE_TMP}/00002_s3_coverage.log" | sed 's/"query_id":"[^"]*",//'
}

echo "no caps"
run "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, s3_report_coverage = 1"

echo "file cap"
run "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, s3_report_coverage = 1, s3_max_files_to_read = 3"

echo "byte cap"
run "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, s3_report_coverage = 1, s3_max_bytes_to_read = 13"

echo "byte cap below first file"
run "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, s3_report_coverage = 1, s3_max_bytes_to_read = 1"

echo "no report"
run "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, s3_max_files_to_read = 1"

# 15 rows at 0.5s each against a 1s budget: the read is cut, so the cut file must not count as done.
echo "timeout"
${CLICKHOUSE_CLIENT} --send_logs_level=information --query="SELECT sum(sleepEachRow(0.5)) FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, max_block_size = 1, s3_report_coverage = 1, max_execution_time = 1, timeout_overflow_mode = 'break'" \
    2>"${CLICKHOUSE_TMP}/00002_s3_coverage.log" >/dev/null
LINE=$(grep -o 'S3Coverage: {.*}' "${CLICKHOUSE_TMP}/00002_s3_coverage.log")
echo "${LINE}" | grep -o '"items_total":4'
echo "${LINE}" | grep -o '"stop_reason":"timeout"'
echo "${LINE}" | grep -q '"partial_item":' && echo "has partial_item"

rm -f "${CLICKHOUSE_TMP}/00002_s3_coverage.log"
