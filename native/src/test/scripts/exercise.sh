#!/usr/bin/env bash
#
# Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
# SPDX-License-Identifier: Apache-2.0
#
set -euo pipefail

# Usage: exercise.sh
#
# Waits for HTTP readiness, then drives Studio, SQL, Cypher and every wire protocol against an
# ALREADY-RUNNING ArcadeDB server. Extracted out of smoke.sh so the exact same assertions can be
# replayed against a server launched under the GraalVM native-image tracing agent (trace.sh):
# the agent only records what the instrumented JVM actually does, so smoke.sh and trace.sh must
# drive identical HTTP/SQL/Cypher/wire-protocol traffic against the process they each start.
#
# Every wire-protocol check below (Postgres/Redis/Bolt/Mongo/gRPC), and the observability-plugin
# checks at the end (Prometheus, OTLP metrics, tracing), is best-effort BY DEFAULT: if
# the corresponding plugin was not enabled on this server run (the port never opens) or the local
# machine lacks the client tool, the check prints a WARN and is skipped rather than failing the
# script. This keeps local/macOS/Windows runs, where client tools are not guaranteed to be
# installed, working while letting trace.sh, which enables every wire plugin, exercise the extra
# protocols opportunistically.
#
# Set WIRE_STRICT=1 to turn every one of those WARN-skips into a hard FAIL instead: a missing
# client tool, an unreachable port, or a wrong response all fail the script immediately. This is
# for CI legs that deliberately enable every wire plugin (see native-image.yml's linux/amd64 and
# linux/arm64 smoke steps) - there, a WARN-skip would let a native regression that breaks e.g.
# Bolt or Redis stay green, exactly the failure mode this flag closes.
#
# Env overrides (all optional, defaults match smoke.sh / GlobalConfiguration defaults):
#   HOST, HTTP, PG, REDIS_PORT, MONGO_PORT, BOLT_PORT, GRPC_PORT, DB_USER, PASS, DB
#   WIRE_STRICT - "1" to hard-fail instead of WARN-skip on wire-protocol checks, see above
#   SRV_PID    - if set and the process dies while waiting for HTTP readiness, fail fast
#   SERVER_LOG - if set, tailed on failure
#   OTLP_SINK_DIR    - the directory otlp_sink.py records into (see otlp-sink.sh); if set, the OTLP
#                      metrics and tracing checks also assert an export reached it
#   OTLP_EXPORT_WAIT - seconds to wait for each of those exports, default 60

HOST="${HOST:-127.0.0.1}"
HTTP="${HTTP:-2480}"
PG="${PG:-5432}"
REDIS_PORT="${REDIS_PORT:-6379}"
MONGO_PORT="${MONGO_PORT:-27017}"
BOLT_PORT="${BOLT_PORT:-7687}"
GRPC_PORT="${GRPC_PORT:-50051}"
DB_USER="${DB_USER:-root}"
PASS="${PASS:-PlayWithData123!}"
DB="${DB:-smoke}"
WIRE_STRICT="${WIRE_STRICT:-0}"

EX_WORK="$(mktemp -d)"
trap 'rm -rf "$EX_WORK"' EXIT

# wire_fail <message>: the single decision point for every wire-protocol check's best-effort vs.
# strict behavior (see the WIRE_STRICT comment near the top of this file). Called via `||` or as
# the else-branch of an `if`, so under `set -e` a WARN return is a normal (zero) exit that lets
# the script continue, while a STRICT "exit 1" aborts it immediately.
wire_fail() {
  if [ "$WIRE_STRICT" = "1" ]; then
    echo "[exercise] FAIL: $1"
    exit 1
  else
    echo "[exercise] WARN: $1"
  fi
}

echo "[exercise] waiting for HTTP ready on :$HTTP"
READY=0
for i in $(seq 1 60); do
  if curl -fsS "http://$HOST:$HTTP/api/v1/ready" >/dev/null 2>&1; then
    READY=1
    break
  fi
  if [ -n "${SRV_PID:-}" ] && ! kill -0 "$SRV_PID" 2>/dev/null; then
    echo "[exercise] FAIL: server exited early"
    [ -n "${SERVER_LOG:-}" ] && tail -50 "$SERVER_LOG"
    exit 1
  fi
  sleep 2
done
if [ "$READY" -ne 1 ]; then
  echo "[exercise] FAIL: HTTP never ready"
  [ -n "${SERVER_LOG:-}" ] && tail -50 "$SERVER_LOG"
  exit 1
fi

req() { curl -fsS -u "$DB_USER:$PASS" -H 'Content-Type: application/json' "$@"; }

echo "[exercise] Studio index"
OUT="$(req "http://$HOST:$HTTP/")" || true
grep -qi "arcadedb" <<<"$OUT" || {
  echo "[exercise] FAIL: Studio index"
  exit 1
}

# Jackson serializes the swagger OpenAPI models by introspecting their getters, so without the reflection registration
# of OpenApiModelReflectionFeature every model came out as an empty bean and this answered 200 {} (#10573)
echo "[exercise] OpenAPI document"
OUT="$(req "http://$HOST:$HTTP/api/v1/openapi.json")" || true
grep -q '"openapi":"3.0.3"' <<<"$OUT" && grep -q '"/api/v1/query/{database}"' <<<"$OUT" || {
  echo "[exercise] FAIL: OpenAPI document, got $(head -c 300 <<<"$OUT")"
  exit 1
}

echo "[exercise] create DB"
req -X POST "http://$HOST:$HTTP/api/v1/server" -d "{\"command\":\"create database $DB\"}" >/dev/null

echo "[exercise] SQL round-trip"
req -X POST "http://$HOST:$HTTP/api/v1/command/$DB" \
  -d '{"language":"sql","command":"CREATE DOCUMENT TYPE T"}' >/dev/null
req -X POST "http://$HOST:$HTTP/api/v1/command/$DB" \
  -d '{"language":"sql","command":"INSERT INTO T SET n = 42"}' >/dev/null
OUT="$(req -X POST "http://$HOST:$HTTP/api/v1/query/$DB" -d '{"language":"sql","command":"SELECT n FROM T"}')" || true
grep -q '42' <<<"$OUT" || {
  echo "[exercise] FAIL: SQL, got $OUT"
  exit 1
}

# The read-only query door must see a write nested anywhere in a statement. The classification walks the parse tree by
# reflection, which the native image allows only for the classes in its reachability metadata: without them it saw the
# root alone and served every one of these as a read.
query_refused() {
  local label="$1" command="$2" code
  code="$(curl -sS -o /dev/null -w '%{http_code}' -u "$DB_USER:$PASS" -H 'Content-Type: application/json' \
    -X POST "http://$HOST:$HTTP/api/v1/query/$DB" -d "{\"language\":\"sql\",\"command\":\"$command\"}")" || true
  [ "$code" = "400" ] || {
    echo "[exercise] FAIL: the read-only query door accepted a $label (HTTP $code)"
    exit 1
  }
}

echo "[exercise] read-only query door"
query_refused "projection INSERT" "SELECT (INSERT INTO T SET n = 900) AS r FROM T LIMIT 1"
query_refused "LET INSERT" "SELECT FROM T LET \$y = (INSERT INTO T SET n = 901)"
query_refused "FROM INSERT" "SELECT FROM (INSERT INTO T SET n = 902)"
query_refused "WHERE INSERT" "SELECT FROM T WHERE n IN (SELECT n FROM (INSERT INTO T SET n = 903))"
query_refused "PROFILE INSERT" "PROFILE INSERT INTO T SET n = 904"
OUT="$(req -X POST "http://$HOST:$HTTP/api/v1/command/$DB" \
  -d '{"language":"sql","command":"SELECT count(*) AS c FROM T WHERE n >= 900"}')" || true
grep -q '"c":0' <<<"$OUT" || {
  echo "[exercise] FAIL: a write sent to the read-only query door persisted, got $OUT"
  exit 1
}
# A READ nested the same way is still served
OUT="$(req -X POST "http://$HOST:$HTTP/api/v1/query/$DB" \
  -d '{"language":"sql","command":"SELECT $a AS a LET $a = (SELECT n FROM T)"}')" || true
grep -q '42' <<<"$OUT" || {
  echo "[exercise] FAIL: a nested read was refused by the read-only query door, got $OUT"
  exit 1
}

# Each of these copies an SQL AST node on its way to a plan (the WHERE-SELECT of UPDATE/DELETE, the LET sub-query,
# CREATE VERTEX, the MATCH path items). Those copies used to instantiate themselves reflectively, which the native image
# cannot do for classes outside its reachability metadata, so they all failed there and passed on the JVM (#9495).
sql_expect() {
  local label="$1" expected="$2" command="$3" out
  out="$(req -X POST "http://$HOST:$HTTP/api/v1/command/$DB" -d @- <<<"{\"language\":\"sql\",\"command\":\"$command\"}")" || true
  grep -q "$expected" <<<"$out" || {
    echo "[exercise] FAIL: SQL $label, got $out"
    exit 1
  }
}

echo "[exercise] SQL DML and AST copies"
sql_expect "UPDATE" '"count":1' "UPDATE T SET n = 43 WHERE n = 42"
sql_expect "LET sub-query" '43' "SELECT \$a AS a LET \$a = (SELECT n FROM T WHERE n = 43)"
sql_expect "CREATE VERTEX TYPE" 'SmokeV' "CREATE VERTEX TYPE SmokeV"
sql_expect "CREATE VERTEX" 'Grace' "CREATE VERTEX SmokeV SET name = 'Grace'"
sql_expect "MATCH" 'Grace' "MATCH {type: SmokeV, as: p, where: (name = 'Grace')} RETURN p.name AS name"
sql_expect "DELETE" '"count":1' "DELETE FROM T WHERE n = 43"
# the math_* functions call java.lang.Math through Method.invoke, refused for unregistered methods (#9495)
sql_expect "math_ function" '"r":5' "SELECT math_abs(-5) AS r"
# a full-text index creates its analyzer by class name and Lucene creates its token attributes reflectively: neither is
# in the GraalVM metadata repository for this Lucene version, so every FULL_TEXT index used to fail here (#9495)
sql_expect "CREATE PROPERTY" 'name' "CREATE PROPERTY SmokeV.name STRING"
sql_expect "FULL_TEXT index" 'SmokeV' "CREATE INDEX ON SmokeV (name) FULL_TEXT"
sql_expect "FULL_TEXT search" 'Grace' "SELECT name FROM SmokeV WHERE SEARCH_INDEX('SmokeV[name]', 'grace') = true"
sql_expect "CREATE TYPE" 'SmokeDoc' "CREATE DOCUMENT TYPE SmokeDoc"
sql_expect "CREATE PROPERTY" 'body' "CREATE PROPERTY SmokeDoc.body STRING"
sql_expect "FULL_TEXT analyzer" 'SmokeDoc' "CREATE INDEX ON SmokeDoc (body) FULL_TEXT METADATA {\\\"analyzer\\\": \\\"org.apache.lucene.analysis.en.EnglishAnalyzer\\\"}"
sql_expect "FULL_TEXT insert" 'running' "INSERT INTO SmokeDoc SET body = 'running foxes'"
sql_expect "FULL_TEXT stemmed" 'running' "SELECT body FROM SmokeDoc WHERE SEARCH_INDEX('SmokeDoc[body]', 'run') = true"
# spatial4j builds its shape factory, codec and WKT/GeoJSON readers and writers by reflection, so a GEOSPATIAL index used to fail
# here while the JVM was fine (#10423)
sql_expect "CREATE TYPE" 'SmokePlace' "CREATE DOCUMENT TYPE SmokePlace"
sql_expect "CREATE PROPERTY" 'location' "CREATE PROPERTY SmokePlace.location STRING"
sql_expect "GEOSPATIAL index" 'SmokePlace' "CREATE INDEX ON SmokePlace (location) GEOSPATIAL"
sql_expect "GEOSPATIAL insert" 'Rome' "INSERT INTO SmokePlace SET name = 'Rome', location = 'POINT (12.4964 41.9028)'"
sql_expect "GEOSPATIAL query" 'Rome' "SELECT name FROM SmokePlace WHERE geo.within(location, geo.geomFromText('POLYGON ((12 41, 13 41, 13 42, 12 42, 12 41))')) = true"
# The distances of a native image are C, linked into it by VectorKernelsFeature. 40 dimensions are one full step of its loop and a rest of 8.
# Of the six vectors, every similarity finds another one, and a sum without the loop or without the rest finds a wrong one.
echo "[exercise] vector search"
fill() { printf "$1,%.0s" $(seq 1 36); }
ones="$(fill 1)" threes="$(fill 3)" quarters="$(fill 0.25)"
for expected in COSINE:short EUCLIDEAN:near DOT_PRODUCT:long; do
  similarity="${expected%:*}" found="${expected#*:}" type="SmokeVec_${expected%:*}"
  sql_expect "CREATE TYPE" "$type" "CREATE DOCUMENT TYPE $type"
  sql_expect "CREATE PROPERTY" 'v' "CREATE PROPERTY $type.v ARRAY_OF_FLOATS"
  sql_expect "vector index" "$type" "CREATE INDEX ON $type (v) LSM_VECTOR METADATA {dimensions: 40, similarity: '$similarity'}"
  sql_expect "vector insert" 'near-left' "INSERT INTO $type SET name = 'near-left', v = [5,0,${ones}0,5]"
  sql_expect "vector insert" 'near-right' "INSERT INTO $type SET name = 'near-right', v = [0,5,${ones}5,0]"
  sql_expect "vector insert" 'long-left' "INSERT INTO $type SET name = 'long-left', v = [5,0,${threes}0,20]"
  sql_expect "vector insert" 'long-right' "INSERT INTO $type SET name = 'long-right', v = [0,20,${threes}5,0]"
  sql_expect "vector insert" 'short-left' "INSERT INTO $type SET name = 'short-left', v = [1,0,${quarters}0,0.25]"
  sql_expect "vector insert" 'short-right' "INSERT INTO $type SET name = 'short-right', v = [0,0.25,${quarters}1,0]"
  sql_expect "$similarity search" "$found-left" "SELECT name FROM (SELECT expand(vector.neighbors('$type[v]', [4,0,${ones}1,0], 1)))"
  sql_expect "$similarity search" "$found-right" "SELECT name FROM (SELECT expand(vector.neighbors('$type[v]', [1,0,${ones}4,0], 1)))"
done
# Every length up to two full steps of the loop and a rest. The SQL dot product is C from 4,096 numbers on, and from 8,193 on a distance takes
# more than one call. With n ones as a and [0, 1, 1, ..., 100] as b, a is sqrt(n) long, the dot product is n + 98, and the cosine is
# (n + 98) / sqrt(n * (n + 9998)): whole numbers a float adds without rounding, and a last part that is left out changes all three.
for n in $(seq 2 66) 4097 4111 4127 8193 8200; do
  ones="$(printf ',1%.0s' $(seq 2 "$n"))"
  a="[1$ones]" b="[0${ones%1}100]" zero="[0${ones//1/0}]"
  read -r length cosine < <(LC_ALL=C awk "BEGIN { printf \"%.9f %.9f\\n\", sqrt($n), ($n + 98) / sqrt($n * ($n + 9998)) }")
  sql_expect "distances of $n numbers" 'all right' "SELECT 'all right' AS answer FROM (SELECT 1) \
WHERE abs(vector.l2Distance($a, $zero) - $length) < 0.001 AND abs(vector.cosineSimilarity($a, $b) - $cosine) < 0.00001 \
AND abs(vector.dotProduct($a, $b) - ($n + 98)) < 0.001"
done

echo "[exercise] Cypher round-trip"
OUT="$(req -X POST "http://$HOST:$HTTP/api/v1/command/$DB" \
  -d '{"language":"cypher","command":"CREATE (a:Person {name:\"Ada\"}) RETURN a.name AS n"}')" || true
grep -q 'Ada' <<<"$OUT" || {
  echo "[exercise] FAIL: Cypher, got $OUT"
  exit 1
}

# GraalJS ships embedded in the native image (see docs/native-image.md); this is a hard assertion,
# not a best-effort WARN-skip, so a regression that drops JS from the image (or from the JVM
# build) fails the build loudly rather than silently degrading.
echo "[exercise] JS round-trip"
OUT="$(req -X POST "http://$HOST:$HTTP/api/v1/command/$DB" \
  -d '{"language":"js","command":"40 + 2"}')" || true
grep -q '"value":42' <<<"$OUT" || {
  echo "[exercise] FAIL: JS, got $OUT"
  exit 1
}

echo "[exercise] Postgres-wire round-trip"
if command -v psql >/dev/null 2>&1; then
  OUT="$(PGPASSWORD="$PASS" psql -h "$HOST" -p "$PG" -U "$DB_USER" -d "$DB" -tAc 'SELECT 1')" || true
  grep -q '1' <<<"$OUT" || wire_fail "Postgres wire, got $OUT"
else
  wire_fail "psql not installed, skipping Postgres-wire assertion"
fi

# Opens fd $1 to $2:$3 for raw read/write. Returns non-zero (without aborting under `set -e`,
# since callers only ever invoke this as an `if`/`while` condition) when the port is closed -
# e.g. because the corresponding wire plugin was not enabled on this server run.
tcp_connect() {
  eval "exec $1<>/dev/tcp/$2/$3" 2>/dev/null
}

# Reads whatever arrives on fd $1 into file $2, for at most ~5s, then kills the reader. Deliberately
# uses `cat` rather than `head -c <n>`: `head -c` only writes its output once it has read exactly
# <n> bytes (or hit EOF), so killing it mid-wait for a short reply (e.g. Redis's 7-byte "+PONG\r\n"
# against a generous byte budget) discards everything it had buffered - `cat` copies each read()
# straight through, so a SIGTERM after the deadline still leaves whatever arrived on disk. Avoids a
# hard dependency on GNU `timeout`, which stock macOS does not ship.
read_fd_with_deadline() {
  local fd="$1" outfile="$2"
  ( cat <&"$fd" >"$outfile" 2>/dev/null ) &
  local pid=$!
  for _ in 1 2 3 4 5; do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 1
  done
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

echo "[exercise] Redis PING (port $REDIS_PORT)"
if tcp_connect 3 "$HOST" "$REDIS_PORT"; then
  # ArcadeDB's Redis wrapper only accepts RESP-encoded commands (no inline-command support), so
  # PING must be sent as the RESP array *1\r\n$4\r\nPING\r\n rather than a bare "PING\r\n".
  #
  # AUTH first: since "Require authentication on the Redis wire protocol" (3e76b3b82, reaching
  # main with the 26.8.1 security merge) every command except AUTH and HELLO-with-AUTH is
  # answered "-NOAUTH Authentication required." until the connection presents ArcadeDB
  # credentials, mirroring the Postgres wrapper. An unauthenticated PING therefore no longer
  # returns PONG, which under WIRE_STRICT=1 fails the build for a reason that has nothing to do
  # with the binary under test. Both replies land in the same capture, so the PONG grep below
  # still decides the check - "+OK" from AUTH alone would not match it.
  printf '*3\r\n$4\r\nAUTH\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n' \
    "${#DB_USER}" "$DB_USER" "${#PASS}" "$PASS" >&3
  printf '*1\r\n$4\r\nPING\r\n' >&3
  RESP_FILE="$EX_WORK/redis.resp"
  read_fd_with_deadline 3 "$RESP_FILE"
  exec 3<&- 3>&- 2>/dev/null || true
  if grep -qi 'PONG' "$RESP_FILE" 2>/dev/null; then
    echo "[exercise] Redis PING -> PONG"
  else
    wire_fail "Redis PING did not return PONG (got: $(cat "$RESP_FILE" 2>/dev/null))"
  fi
else
  wire_fail "Redis port $REDIS_PORT not reachable (plugin not enabled?), skipping"
fi

echo "[exercise] Bolt handshake (port $BOLT_PORT)"
if tcp_connect 4 "$HOST" "$BOLT_PORT"; then
  # Magic bytes + up to 4 proposed versions (big-endian int32: [unused(8)][range(8)][minor(8)][major(8)]):
  # 5.4, 4.4, 3.0, then zero padding. See BoltNetworkExecutor.SUPPORTED_VERSIONS.
  printf '\x60\x60\xb0\x17\x00\x00\x04\x05\x00\x00\x04\x04\x00\x00\x00\x03\x00\x00\x00\x00' >&4
  RESP_FILE="$EX_WORK/bolt.resp"
  read_fd_with_deadline 4 "$RESP_FILE"
  exec 4<&- 4>&- 2>/dev/null || true
  if command -v xxd >/dev/null 2>&1; then
    NEGOTIATED="$(xxd -p "$RESP_FILE" 2>/dev/null | tr -d '\n')" || true
    if [ -n "$NEGOTIATED" ] && [ "$NEGOTIATED" != "00000000" ]; then
      echo "[exercise] Bolt negotiated version bytes: $NEGOTIATED"
    else
      wire_fail "Bolt handshake did not negotiate a version (got: ${NEGOTIATED:-<empty>})"
    fi
  else
    wire_fail "xxd not installed, skipping Bolt negotiation decode"
  fi
else
  wire_fail "Bolt port $BOLT_PORT not reachable (plugin not enabled?), skipping"
fi

echo "[exercise] Mongo hello (port $MONGO_PORT)"
if command -v python3 >/dev/null 2>&1; then
  if tcp_connect 5 "$HOST" "$MONGO_PORT"; then
    exec 5<&- 5>&- 2>/dev/null || true
    # python3's socket module builds the OP_MSG {hello:1} handshake by hand (no bson/pymongo
    # dependency available on this machine) so this stays a plain stdlib call.
    if python3 "$(dirname "${BASH_SOURCE[0]}")/mongo_hello.py" "$HOST" "$MONGO_PORT"; then
      echo "[exercise] Mongo hello -> reply received"
    else
      wire_fail "Mongo hello did not return a reply"
    fi
  else
    wire_fail "Mongo port $MONGO_PORT not reachable (plugin not enabled?), skipping"
  fi
else
  wire_fail "python3 not installed, skipping Mongo hello check"
fi

echo "[exercise] gRPC reflection list (port $GRPC_PORT)"
if command -v grpcurl >/dev/null 2>&1; then
  if GRPC_OUT="$(grpcurl -plaintext -connect-timeout 3 -max-time 5 "$HOST:$GRPC_PORT" list 2>&1)"; then
    echo "[exercise] gRPC services: $(tr '\n' ' ' <<<"$GRPC_OUT")"
  else
    wire_fail "gRPC reflection list failed (plugin not enabled?): $GRPC_OUT"
  fi
else
  wire_fail "grpcurl not installed, skipping gRPC reflection check"
fi

# Observability plugins (arcadedb-metrics, arcadedb-tracing). Same best-effort/strict split as the
# wire protocols above: each is opt-in, so on a run that did not enable it the check WARN-skips, and
# under WIRE_STRICT=1 (native-image.yml's Linux legs, which enable all three) it is a hard failure.
# A plugin that is missing from the image is never discovered, so enabling it changes nothing and
# the assertion below is what turns that into a red build rather than a silent no-op.
echo "[exercise] Prometheus scrape (/prometheus)"
# Not `req`: its -f would turn a 500 into an empty body and hide the one thing worth reading, the error
# the server returned. Micrometer binds JVM/process meters reflectively, so a missing reflection
# registration in the image shows up here as an HTTP 500 naming the method, not as a 404.
PROM_CODE="$(curl -sS -o "$EX_WORK/prometheus.out" -w '%{http_code}' -u "$DB_USER:$PASS" \
  "http://$HOST:$HTTP/prometheus" 2>/dev/null)" || PROM_CODE="000"
case "$PROM_CODE" in
  200)
    # The SQL/Cypher round-trips above guarantee the engine query counter and the HTTP request timer exist.
    if grep -q '# TYPE arcadedb_engine_queries_total counter' "$EX_WORK/prometheus.out" \
      && grep -q 'arcadedb_http_requests' "$EX_WORK/prometheus.out"; then
      echo "[exercise] Prometheus scrape -> ArcadeDB metrics present"
    else
      wire_fail "Prometheus scrape answered 200 but carries no ArcadeDB engine/HTTP metrics"
    fi
    ;;
  404 | 000)
    wire_fail "Prometheus endpoint /prometheus not answering, HTTP $PROM_CODE (PrometheusMetricsPlugin not enabled or missing from the image?)"
    ;;
  *)
    wire_fail "Prometheus scrape answered HTTP $PROM_CODE: $(head -c 600 "$EX_WORK/prometheus.out" 2>/dev/null)"
    ;;
esac

# The OTLP metrics registry and the tracing plugin expose no endpoint to probe. Two observables:
# the line each logs once its SDK has been built (the step that fails inside a native image when
# reflection or resource metadata is missing at startup), and - when the caller started the
# stand-in collector otlp_sink.py and pointed the exporters at it (OTLP_SINK_DIR, see otlp-sink.sh)
# - an export that actually reached it: the span batch flush over OTLP/gRPC and the metrics push
# over OTLP/HTTP protobuf, which is where the metadata the exporters need at RUN time is proven.
#
# Returns non-zero (after its WARN) when the plugin is not running, so the caller skips the export
# check of a plugin that was never enabled instead of waiting for an export that cannot come.
plugin_log_check() {
  local label="$1" needle="$2"
  echo "[exercise] $label"
  if [ -z "${SERVER_LOG:-}" ] || [ ! -r "$SERVER_LOG" ]; then
    wire_fail "$label: SERVER_LOG not available, cannot assert"
    return 1
  elif grep -q "$needle" "$SERVER_LOG"; then
    echo "[exercise] $label -> '$needle'"
  else
    wire_fail "$label: '$needle' not found in the server log (plugin not enabled or missing from the image?)"
    return 1
  fi
}

# otlp_export_check <label> <kind> <what-started-it>: waits for the sink to record an export of
# <kind> (metrics|traces) whose payload carries the "service.name" resource attribute key, which
# every OTLP export of either kind holds as a plain protobuf string. Bounded by OTLP_EXPORT_WAIT
# seconds (default 60): the metrics push runs every 2 s and the span batch every 5 s, so a healthy
# exporter delivers in seconds and the bound only decides how long a broken one takes to fail.
otlp_export_check() {
  local label="$1" kind="$2" cause="$3"
  echo "[exercise] $label"
  if [ -z "${OTLP_SINK_DIR:-}" ]; then
    wire_fail "$label: no OTLP sink running (OTLP_SINK_DIR unset or python3 missing), cannot assert the export"
    return 0
  fi
  local requests="$OTLP_SINK_DIR/$kind.requests" body="$OTLP_SINK_DIR/$kind.body"
  for _ in $(seq 1 "${OTLP_EXPORT_WAIT:-60}"); do
    if [ -s "$requests" ] && grep -aq 'service.name' "$body" 2>/dev/null; then
      echo "[exercise] $label -> $(wc -l <"$requests" | tr -d ' ') export(s) received, first: $(head -1 "$requests")"
      return 0
    fi
    sleep 1
  done
  wire_fail "$label: the OTLP sink received no $kind export carrying service.name in ${OTLP_EXPORT_WAIT:-60}s ($cause)$( [ -n "${SERVER_LOG:-}" ] && grep -iE 'otlp|opentelemetry|exporter' "$SERVER_LOG" | tail -5 | sed 's/^/ | /')"
}

if plugin_log_check "OTLP metrics export" "OTLP metrics export enabled"; then
  otlp_export_check "OTLP metrics push" metrics "the registry pushes every arcadedb.serverMetrics.otlp.step"
fi
if plugin_log_check "OpenTelemetry tracing" "OpenTelemetry tracing enabled"; then
  # The SQL/Cypher round-trips above are traced as long as samplingRate is above 0, as every CI leg that enables
  # tracing sets it; with the default of 0 no span is ever recorded, so there is nothing to export
  otlp_export_check "OpenTelemetry span export" traces "spans are only recorded with arcadedb.serverMetrics.tracing.samplingRate above 0"
fi

echo "[exercise] PASS"
