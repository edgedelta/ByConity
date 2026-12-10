#!/usr/bin/env bash

# s3() glob coverage: brace items are read in written order, s3_max_files_to_read / s3_max_bytes_to_read
# stop handing out files, and s3_report_coverage logs one S3Coverage line at query end.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. $CURDIR/../shell_config.sh

CLICKHOUSE_CLIENT=`echo ${CLICKHOUSE_CLIENT} | sed 's/'"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"'//g'`

S3_SETTINGS="s3_ak_id = 'minio', s3_ak_secret = 'minio123', s3_region = 'cn-beijing', s3_endpoint = 'http://minio:9000', outfile_in_server_with_tcp = 1"
PREFIX="test_00002_s3_coverage_$(date +%s%N)"

# Items m0 (2 files), m1 (empty), m2 (1 file), m3 (2 files); p0, p1, p2 (4 files each).
# Every file is "0\n1\n2\n" (6 bytes).
for f in m0/a m0/b m2/a m3/a m3/b p0/a p0/b p0/c p0/d p1/a p1/b p1/c p1/d p2/a p2/b p2/c p2/d; do
    ${CLICKHOUSE_CLIENT} --query="SELECT number FROM numbers(3) INTO OUTFILE 's3://cnch/${PREFIX}/${f}.csv' FORMAT CSV SETTINGS ${S3_SETTINGS}"
done

S3_URL="http://minio:9000/cnch/${PREFIX}/{m0,m1,m2,m3}/*.csv"
S3_URL_P="http://minio:9000/cnch/${PREFIX}/{p0,p1,p2}/*.csv"

# The byte cap and bytes_read expectations below rely on 6 byte files.
echo "file sizes"
${CLICKHOUSE_CLIENT} --query="SELECT count(), sum(length(line) + 1) FROM s3('${S3_URL}', 'minio', 'minio123', 'LineAsString', 'line String')"

# Prints the result, then every coverage line without the query id (a second line fails the reference).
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

# Hand-outs stay an exact prefix with several sources; caps never cut a file, so the line is deterministic.
echo "max_threads 8, no caps"
run "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 8, s3_report_coverage = 1"

echo "max_threads 8, several files per item, no caps"
run "SELECT count() FROM s3('${S3_URL_P}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 8, s3_report_coverage = 1"

echo "max_threads 8, file cap mid item"
run "SELECT count() FROM s3('${S3_URL_P}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 8, s3_report_coverage = 1, s3_max_files_to_read = 6"

# The cap is reached at the end of p0, so p1 is never listed.
echo "max_threads 8, file cap at item boundary"
run "SELECT count() FROM s3('${S3_URL_P}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 8, s3_report_coverage = 1, s3_max_files_to_read = 4"

echo "limit"
run "SELECT x FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') LIMIT 1 SETTINGS max_threads = 1, s3_report_coverage = 1"

# 15 rows at 0.5s each against a 1s budget: the read is cut, so the cut file must not count as done.
echo "timeout"
${CLICKHOUSE_CLIENT} --send_logs_level=information --query="SELECT sum(sleepEachRow(0.5)) FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') SETTINGS max_threads = 1, max_block_size = 1, s3_report_coverage = 1, max_execution_time = 1, timeout_overflow_mode = 'break'" \
    2>"${CLICKHOUSE_TMP}/00002_s3_coverage.log" >/dev/null
LINE=$(grep -o 'S3Coverage: {.*}' "${CLICKHOUSE_TMP}/00002_s3_coverage.log")
echo "${LINE}" | grep -o '"items_total":4'
echo "${LINE}" | grep -o '"complete_prefix":0'
echo "${LINE}" | grep -o '"partial_item":{"index":0,"files_done":0,'
echo "${LINE}" | grep -o '"stop_reason":"timeout"'

# Runs a query; sets ROWS (result lines), LINES (coverage lines), LINE (first coverage line) and FILES (its files_read).
function run_cut()
{
    ${CLICKHOUSE_CLIENT} --send_logs_level=information --query="$1" \
        >"${CLICKHOUSE_TMP}/00002_s3_coverage.out" 2>"${CLICKHOUSE_TMP}/00002_s3_coverage.log"
    ROWS=$(wc -l <"${CLICKHOUSE_TMP}/00002_s3_coverage.out" | tr -d ' ')
    LINES=$(grep -c 'S3Coverage: {' "${CLICKHOUSE_TMP}/00002_s3_coverage.log")
    LINE=$(grep -o 'S3Coverage: {.*}' "${CLICKHOUSE_TMP}/00002_s3_coverage.log" | head -1)
    FILES=$(echo "${LINE}" | grep -o '"files_read":[0-9]*' | cut -d: -f2)
    FILES=${FILES:-999}
}

# 15 rows at 0.25s each against a 3s budget: m0..m2 (9 rows) are done by about 2.25s, m3 would need 3.75s.
# Every file has 3 rows, so a result that holds every row of every done file has at least 3 * files_read rows.
SLOW_SORT="SELECT x FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') WHERE sleepEachRow(0.25) = 0 ORDER BY x LIMIT 100"
CUT_SETTINGS="max_threads = 1, max_block_size = 1, s3_report_coverage = 1, max_execution_time = 3, timeout_overflow_mode = 'break'"

# Without timeout_break_cancel_reading the timeout cancels the sort too, so the result is empty.
echo "timeout order by limit, cancel reading off"
run_cut "${SLOW_SORT} SETTINGS ${CUT_SETTINGS}"
echo "rows ${ROWS}"
echo "${LINE}" | grep -o '"stop_reason":"timeout"'

echo "timeout order by limit, cancel reading on"
run_cut "${SLOW_SORT} SETTINGS ${CUT_SETTINGS}, timeout_break_cancel_reading = 1"
echo "lines ${LINES}"
echo "rows at least 9 $(( ROWS >= 9 ))"
echo "rows at most 15 $(( ROWS <= 15 ))"
echo "rows cover done files $(( ROWS >= 3 * FILES ))"
echo "${LINE}" | grep -o '"complete_prefix":3'
echo "${LINE}" | grep -o '"partial_item":{"index":3,'
echo "${LINE}" | grep -o '"stop_reason":"timeout"'

echo "timeout count, cancel reading on"
run_cut "SELECT count() FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') WHERE sleepEachRow(0.25) = 0 SETTINGS ${CUT_SETTINGS}, timeout_break_cancel_reading = 1"
COUNT=$(cat "${CLICKHOUSE_TMP}/00002_s3_coverage.out")
COUNT=${COUNT:-0}
echo "count at least 9 $(( COUNT >= 9 ))"
echo "count covers done files $(( COUNT >= 3 * FILES ))"
echo "${LINE}" | grep -o '"stop_reason":"timeout"'

# Several sources: the cut point is not deterministic, so only the invariants are checked.
echo "max_threads 8, timeout order by limit, cancel reading on"
run_cut "SELECT x FROM s3('${S3_URL_P}', 'minio', 'minio123', 'CSV', 'x UInt64') WHERE sleepEachRow(0.4) = 0 ORDER BY x LIMIT 100 SETTINGS max_threads = 8, max_block_size = 1, s3_report_coverage = 1, max_execution_time = 2, timeout_overflow_mode = 'break', timeout_break_cancel_reading = 1"
echo "lines ${LINES}"
echo "rows above 0 $(( ROWS > 0 ))"
echo "rows cover done files $(( ROWS >= 3 * FILES ))"
echo "${LINE}" | grep -o '"stop_reason":"timeout"'

# Throw mode ignores the setting.
echo "timeout throw, cancel reading on"
${CLICKHOUSE_CLIENT} --query="${SLOW_SORT} SETTINGS max_threads = 1, max_block_size = 1, max_execution_time = 1, timeout_overflow_mode = 'throw', timeout_break_cancel_reading = 1" 2>&1 >/dev/null \
    | grep -o 'Code: 159' | head -1

# The post-read stage needs 7.5s; 1s timeout plus 500ms grace, then the whole pipeline is cancelled.
echo "grace"
START=$(date +%s%N)
run_cut "SELECT x, sleepEachRow(0.5) FROM (SELECT x FROM s3('${S3_URL}', 'minio', 'minio123', 'CSV', 'x UInt64') ORDER BY x LIMIT 100) SETTINGS max_threads = 1, max_block_size = 1, max_execution_time = 1, timeout_overflow_mode = 'break', timeout_break_cancel_reading = 1, timeout_break_grace_ms = 500"
ELAPSED_MS=$(( ($(date +%s%N) - START) / 1000000 ))
echo "rows below 15 $(( ROWS < 15 ))"
echo "within 5s $(( ELAPSED_MS < 5000 ))"

# KILL QUERY stays a full cancel: QUERY_WAS_CANCELLED and no rows.
echo "kill, cancel reading on"
KILL_QID="00002_s3_coverage_kill_$(date +%s%N)"
${CLICKHOUSE_CLIENT} --query_id="${KILL_QID}" --query="${SLOW_SORT} SETTINGS max_threads = 1, max_block_size = 1, max_execution_time = 60, timeout_overflow_mode = 'break', timeout_break_cancel_reading = 1" \
    >"${CLICKHOUSE_TMP}/00002_s3_coverage.out" 2>"${CLICKHOUSE_TMP}/00002_s3_coverage.log" &
for _ in $(seq 1 100); do
    [ "$(${CLICKHOUSE_CLIENT} --query="SELECT count() FROM system.processes WHERE query_id = '${KILL_QID}'")" = "1" ] && break
    sleep 0.1
done
sleep 1
${CLICKHOUSE_CLIENT} --query="KILL QUERY WHERE query_id = '${KILL_QID}' SYNC FORMAT Null"
wait
echo "rows $(wc -l <"${CLICKHOUSE_TMP}/00002_s3_coverage.out" | tr -d ' ')"
grep -o 'Code: 394' "${CLICKHOUSE_TMP}/00002_s3_coverage.log" | head -1

rm -f "${CLICKHOUSE_TMP}/00002_s3_coverage.log" "${CLICKHOUSE_TMP}/00002_s3_coverage.out"
