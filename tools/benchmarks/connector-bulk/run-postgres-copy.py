#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

"""Compare the current and proposed COPY paths against a standalone JDBC writer."""

import json
import os
import re
import shutil
import socket
import subprocess
import time
import zipfile
from pathlib import Path

ROOT = Path(os.environ["RUNNER_TEMP"]) / "postgres-copy"
RUNTIME = ROOT / "seatunnel"
REFERENCE = ROOT / "reference"
ROWS = 1_000_000
WRITERS = 3
BATCH = 10_000
BASE_URL = "jdbc:postgresql://127.0.0.1:5432/perf?sslmode=disable"
JVM = "-Duser.timezone=UTC -Dhazelcast.phone.home.enabled=false"
SOURCE_SQL = """
CREATE TABLE fixture AS
SELECT i::bigint AS id, (i % 30000)::smallint AS small_value, i::integer AS int_value,
       i::bigint * 700001 AS big_value, (i::numeric / 7)::numeric(22,4) AS decimal_value,
       ((i % 1024) / 8.0)::real AS real_value, ((i % 65536) / 32.0)::double precision AS double_value,
       i % 2 = 0 AS boolean_value, 'ascii-' || i AS ascii_value, '汉字🙂' || i AS unicode_value,
       ''::text AS empty_value, CASE WHEN i % 11 = 0 THEN NULL ELSE 'n-' || i END AS nullable_value,
       DATE '2024-01-01' + (i % 31)::int AS date_value,
       TIMESTAMP '2024-01-01 12:00:00' + (i % 10000) * INTERVAL '1 second' AS timestamp_value,
       upper(to_hex(i)) AS hex_value, 'comma,"quote"' || i AS escaped_value,
       'line' || chr(10) || i AS multiline_value, repeat('long', i::int % 70) AS large_value,
       json_build_object('key', i, 'active', i % 2 = 0)::text AS json_value
FROM generate_series(1, 1000000) AS i;
ALTER TABLE fixture ADD PRIMARY KEY(id);
ANALYZE fixture;
"""
COLUMNS = (
    "id small_value int_value big_value decimal_value real_value double_value boolean_value "
    "ascii_value unicode_value empty_value nullable_value date_value timestamp_value hex_value "
    "escaped_value multiline_value large_value json_value"
).split()


def pg(sql):
    return subprocess.run(
        ["docker", "exec", "-i", "copy-fixture-pg", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
         "-U", "fixture", "-d", "perf"],
        input=sql, text=True, check=True, capture_output=True, timeout=180,
    ).stdout.strip()


def until_ready(probe):
    for _ in range(120):
        try:
            return probe()
        except (OSError, subprocess.CalledProcessError):
            time.sleep(2)
    raise RuntimeError("The benchmark service did not become ready")


def pg_up():
    subprocess.run(
        ["docker", "run", "-d", "--name", "copy-fixture-pg", "-p", "127.0.0.1:5432:5432",
         "-e", "POSTGRES_USER=fixture", "-e", "POSTGRES_PASSWORD=fixture-only",
         "-e", "POSTGRES_DB=perf", "postgres:16"],
        check=True, timeout=240,
    )
    until_ready(lambda: subprocess.run(
        ["docker", "exec", "copy-fixture-pg", "pg_isready", "-h", "127.0.0.1", "-p", "5432",
         "-U", "fixture", "-d", "perf"],
        check=True, capture_output=True, timeout=8,
    ))
    pg(SOURCE_SQL)


def zeta_ready():
    with socket.create_connection(("127.0.0.1", 5801), timeout=2):
        return True


def engine_class():
    for path in REFERENCE.glob("lib/*core*.jar"):
        with zipfile.ZipFile(path) as archive:
            for entry in archive.namelist():
                if entry.endswith("/core/Engine.class"):
                    return entry.removesuffix(".class").replace("/", ".")
    raise RuntimeError("No standalone engine was found")


def reference_command(table, rows):
    bounds = [part * rows // WRITERS for part in range(WRITERS + 1)]
    columns = ",".join(COLUMNS)
    queries = [
        f"SELECT {columns} FROM fixture WHERE id>{start} AND id<={end}"
        for start, end in zip(bounds, bounds[1:])
    ]
    job = {"job": {"setting": {"speed": {"channel": WRITERS}, "errorLimit": {"record": 0}},
                   "content": [{
                       "reader": {"name": "postgresqlreader", "parameter": {
                           "username": "fixture", "password": "fixture-only",
                           "connection": [{"jdbcUrl": [BASE_URL], "querySql": queries}]}},
                       "writer": {"name": "postgresqlwriter", "parameter": {
                           "username": "fixture", "password": "fixture-only", "column": COLUMNS,
                           "batchSize": BATCH, "connection": [{
                               "jdbcUrl": BASE_URL + "&reWriteBatchedInserts=true",
                               "table": [table]}]}},
                   }]}}
    config = ROOT / f"{table}.json"
    config.write_text(json.dumps(job))
    main = engine_class()
    home_key = main.split(".")[2] + ".home"
    return ["java", "-Xms128m", "-Xmx768m", *JVM.split(), f"-D{home_key}={REFERENCE}",
            f"-Dlogback.configurationFile={REFERENCE}/conf/logback.xml", "-cp",
            str(REFERENCE / "lib/*"), main, "-mode", "standalone", "-jobid", "-1", "-job", str(config)]


def seatunnel_command(table, rows):
    config = ROOT / f"{table}.conf"
    columns = ",".join(COLUMNS)
    config.write_text(f'''
env {{
  parallelism = {WRITERS}
  job.mode = "BATCH"
}}
source {{
  Jdbc {{
    url = "{BASE_URL}"
    driver = "org.postgresql.Driver"
    username = "fixture"
    password = "fixture-only"
    query = "SELECT {columns} FROM fixture WHERE id <= {rows}"
    partition_column = "id"
    partition_num = {WRITERS}
    partition_lower_bound = 1
    partition_upper_bound = {rows}
    fetch_size = 5000
  }}
}}
sink {{
  Jdbc {{
    driver = "org.postgresql.Driver"
    url = "{BASE_URL}"
    username = "fixture"
    password = "fixture-only"
    database = "perf"
    table = "public.{table}"
    generate_sink_sql = true
    use_copy_statement = true
    batch_size = {BATCH}
    schema_save_mode = "IGNORE"
    data_save_mode = "APPEND_DATA"
  }}
}}
''')
    return ["bash", str(RUNTIME / "bin/seatunnel.sh"), "--config", str(config), "-e", "cluster"]


def run_job(variant, group, stage, rows):
    table = f"copy_{group}_{variant}_{stage}"
    pg(f"CREATE TABLE {table} (LIKE fixture INCLUDING ALL)")
    command = reference_command(table, rows) if variant == "reference" else seatunnel_command(table, rows)
    log_path = ROOT / f"{table}.log"
    with log_path.open("w") as log:
        start = time.monotonic()
        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=520,
                                env=dict(os.environ, JAVA_TOOL_OPTIONS=JVM))
        seconds = time.monotonic() - start
    if result.returncode:
        log = log_path.read_text(errors="replace")
        if variant == "reference":
            vendor = engine_class().split(".")[2]
            log = re.sub(re.escape(vendor), "reference", log, flags=re.IGNORECASE)
        print("\n".join(log.splitlines()[-35:]), flush=True)
        raise RuntimeError(f"{variant} failed before reconciliation")
    if pg(f"SELECT count(*) FROM {table}") != str(rows):
        raise RuntimeError(f"{variant} destination row count differs")
    compare = f"""
      SELECT count(*) FROM fixture s LEFT JOIN {table} d USING(id)
      WHERE s.id <= {rows} AND ROW(s.*) IS DISTINCT FROM ROW(d.*)
    """
    if pg(compare) != "0":
        mismatches = ", ".join(
            f"CASE WHEN s.{column} IS DISTINCT FROM d.{column} THEN '{column}' END"
            for column in COLUMNS
        )
        diagnostic = pg(f"""
            SELECT s.id, concat_ws(',', {mismatches}), to_jsonb(s), to_jsonb(d)
            FROM fixture s LEFT JOIN {table} d USING(id)
            WHERE s.id <= {rows} AND ROW(s.*) IS DISTINCT FROM ROW(d.*)
            ORDER BY s.id LIMIT 2
        """)
        print(f"Different synthetic rows for {variant}:\n{diagnostic}", flush=True)
        raise RuntimeError(f"{variant} destination values differ")
    pg(f"DROP TABLE {table}")
    receipt = {"variant": variant, "group": group, "stage": stage, "seconds": round(seconds, 4),
               "exact_rows": rows, "columns": len(COLUMNS), "writers": WRITERS, "batch": BATCH}
    print(json.dumps(receipt), flush=True)
    with (ROOT / "results.jsonl").open("a") as output:
        output.write(json.dumps(receipt) + "\n")


def compare():
    pg_up()
    plugin = RUNTIME / "connectors/connector-jdbc.jar"
    for round_index in range(3):
        revisions = ("current", "candidate") if round_index % 2 == 0 else ("candidate", "current")
        for revision in revisions:
            shutil.copyfile(ROOT / f"{revision}.jar", plugin)
            group = f"{revision}_{round_index + 1}"
            with (ROOT / f"cluster-{group}.log").open("w") as output:
                with subprocess.Popen(
                    ["bash", str(RUNTIME / "bin/seatunnel-cluster.sh")],
                    stdout=output, stderr=subprocess.STDOUT,
                    env=dict(os.environ, JAVA_TOOL_OPTIONS=JVM + " -Xms64m -Xmx512m"),
                ) as server:
                    try:
                        until_ready(zeta_ready)
                        run_job(revision, group, "warm", 100_000)
                        order = (revision, "reference") if round_index % 2 == 0 else ("reference", revision)
                        for variant in order:
                            run_job(variant, group, "formal", ROWS)
                    finally:
                        server.terminate()


if __name__ == "__main__":
    compare()
