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

"""Run isolated paired ingestion jobs and reconcile every column outside the timer."""

import gzip
import json
import os
import re
import socket
import subprocess
import sys
import time
import urllib.request
import zipfile
from decimal import Decimal
from pathlib import Path

FIXTURES = Path(__file__).resolve().parent
ROOT = Path(os.environ["RUNNER_TEMP"]) / "connector-bulk"
COLUMNS = "id small_value int_value big_value decimal_value float_value double_value boolean_value ascii_value unicode_value empty_value nullable_value date_value time_value timestamp_value binary_hex clob_value nclob_value json_text".split()
JAR_HOME = ROOT / "seatunnel"
CLASS_PATH = f"{ROOT}:{JAR_HOME}/lib/*"
TARGET = sys.argv[1]
BASELINE_BUNDLE = Path(sys.argv[2])
PARALLELISM = 3
BATCH_SIZE = 5000 if TARGET == "es" else 20000
ROW_COUNT = 1000000
HEAP_FLAGS = "-Duser.timezone=UTC -Dhazelcast.phone.home.enabled=false -XX:+PrintFlagsFinal"
DORIS_SCHEMA = (
    "(id BIGINT NOT NULL, small_value SMALLINT, int_value INT, big_value BIGINT,"
    " decimal_value DECIMAL(20,4), float_value FLOAT, double_value DOUBLE, boolean_value TINYINT,"
    " ascii_value VARCHAR(256), unicode_value VARCHAR(2048), empty_value VARCHAR(32),"
    " nullable_value VARCHAR(256), date_value DATE, time_value VARCHAR(32),"
    " timestamp_value DATETIME(3), binary_hex VARCHAR(64), clob_value STRING,"
    " nclob_value STRING, json_text STRING) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
    ' PROPERTIES("replication_num"="1")'
)


def run(*cmd, **kwargs):
    return subprocess.run(cmd, check=True, timeout=kwargs.pop("timeout", 600), **kwargs)


def sql(statement, port=3306):
    args = ["docker", "exec", "fixture-mysql", "mysql", "-h127.0.0.1", f"-P{port}", "-uroot"]
    if port == 3306:
        args.append("-pfixture-only")
    return run(*args, "-e", statement, capture_output=True, text=True).stdout


def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        "http://127.0.0.1:9200" + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    with urllib.request.urlopen(req, timeout=90) as response:
        return json.load(response, parse_float=Decimal)


def wait_for(probe):
    last_failure = None
    for _ in range(150):
        try:
            return probe()
        except (OSError, subprocess.CalledProcessError) as failure:
            last_failure = failure
            time.sleep(2)
    if isinstance(last_failure, subprocess.CalledProcessError) and last_failure.stderr:
        print(last_failure.stderr, file=sys.stderr)
    raise RuntimeError("Fixture service did not become ready") from last_failure


def initialize():
    run("docker", "run", "-d", "--network", "host", "--name", "fixture-mysql",
        "-e", "MYSQL_ROOT_PASSWORD=fixture-only", "-e", "MYSQL_DATABASE=bench_local", "mysql:8.0")
    if TARGET == "es":
        run("docker", "run", "-d", "--network", "host", "--name", "fixture-target",
            "-e", "discovery.type=single-node", "-e", "xpack.security.enabled=false",
            "-e", "ES_JAVA_OPTS=-Xms1g -Xmx1g", "docker.elastic.co/elasticsearch/elasticsearch:8.9.0")
        wait_for(lambda: request("GET", "/_cluster/health?wait_for_status=yellow&timeout=3s"))
    else:
        run("docker", "run", "-d", "--network", "host", "--name", "fixture-target",
            "apache/doris:all-in-one-4.1.3")
        def ready_to_create_fixture():
            sql("CREATE DATABASE IF NOT EXISTS local_benchmark", 9030)
            return sql(
                "CREATE TABLE IF NOT EXISTS local_benchmark.bench_readiness " + DORIS_SCHEMA, 9030
            )
        wait_for(ready_to_create_fixture)
        sql("DROP TABLE local_benchmark.bench_readiness FORCE", 9030)
    wait_for(lambda: sql("SELECT 1"))
    with (FIXTURES / "source-fixture.sql").open() as fixture:
        run("docker", "exec", "-i", "fixture-mysql", "mysql", "-uroot", "-pfixture-only", stdin=fixture)
    (ROOT / "mysql.properties").write_text(
        "url=jdbc:mysql://127.0.0.1:3306/bench_local?serverTimezone=UTC&useSSL=false\n"
        "user=root\npassword=fixture-only\n"
    )
    (ROOT / "doris.properties").write_text(
        "url=jdbc:mysql://127.0.0.1:9030/local_benchmark?serverTimezone=UTC&useSSL=false\n"
        "user=root\npassword=\n"
    )
    run("javac", "-d", str(ROOT), "-cp", CLASS_PATH,
        *[str(FIXTURES / name) for name in ("AllJdbcAdmin.java", "OwnedDorisRangeVerifier.java", "JdbcJsonExpectedExport.java")])
    if TARGET == "es":
        run("java", "-Duser.timezone=UTC", "-Xmx256m", "-cp", CLASS_PATH, "JdbcJsonExpectedExport",
            str(ROOT / "mysql.properties"), str(ROOT / "mysql-common-json-1000000.jsonl.gz"))


def engine_class():
    candidates = list(BASELINE_BUNDLE.glob("lib/*core*.jar"))
    for candidate in candidates:
        with zipfile.ZipFile(candidate) as content:
            for entry in content.namelist():
                if entry.endswith("/core/Engine.class"):
                    return entry.removesuffix(".class").replace("/", ".")
    raise RuntimeError("Baseline archive did not include its job engine")


def baseline_command(name, rows, batch_size, csv_mode):
    conf = json.loads((FIXTURES / f"{TARGET}-baseline.json").read_text())
    content = conf["job"]["content"][0]
    params = content["reader"]["parameter"]["connection"][0]
    query = params["querySql"][0].replace("id <= 1000", f"id <= {rows}")
    bounds = [part * rows // PARALLELISM for part in range(PARALLELISM + 1)]
    params["querySql"] = [
        query + f" AND id > {a} AND id <= {b}"
        for a, b in zip(bounds, bounds[1:])
    ]
    writer = content["writer"]["parameter"]
    if TARGET == "es":
        writer.update({"index": name, "batchSize": batch_size})
    else:
        writer.update({"labelPrefix": name + "_", "maxBatchRows": batch_size})
        if csv_mode:
            writer["loadProps"] = {"format": "csv", "column_separator": "\t",
                                    "strict_mode": "true", "max_filter_ratio": "0"}
        writer["connection"][0]["table"] = [name]
    conf["job"]["setting"]["speed"]["channel"] = PARALLELISM
    config = ROOT / f"{name}.json"
    config.write_text(json.dumps(conf, ensure_ascii=False))
    main = engine_class()
    home_key = main.split(".")[2] + ".home"
    command = [
        "java", "-Xms128m", "-Xmx768m", *HEAP_FLAGS.split(),
        f"-D{home_key}={BASELINE_BUNDLE}", f"-Dlogback.configurationFile={BASELINE_BUNDLE}/conf/logback.xml",
        "-cp", str(BASELINE_BUNDLE / "lib/*"), main, "-mode", "standalone", "-jobid", "-1", "-job", str(config),
    ]
    return command


def seatunnel_command(name, rows, batch_size, csv_mode, direct):
    content = (FIXTURES / f"{TARGET}-seatunnel.conf").read_text()
    content = (content.replace("parallelism=1", f"parallelism={PARALLELISM}")
        .replace("id <= 1000", f"id <= {rows}")
        .replace("fetch_size=-2147483648",
                 f'partition_column="id"\npartition_num={PARALLELISM}\npartition_lower_bound=1\n'
                 f"partition_upper_bound={rows}\nfetch_size=-2147483648")
        .replace("local_smoke_seatunnel", name)
        .replace("smoke_full_st", name)
        .replace("local_smoke_st", name)
        .replace("max_batch_size=1000", f"max_batch_size={batch_size}")
        .replace("doris.batch.size=1000", f"doris.batch.size={batch_size}"))
    if TARGET == "doris":
        content = content.replace("sink.enable-2pc=false",
                                  "sink.buffer-size=1048576\nsink.buffer-count=8\nsink.enable-2pc=false")
    if direct:
        content = content.replace('fenodes="127.0.0.1:8030"',
                                  'fenodes="127.0.0.1:8030"\ndirect_to_be=true\nbenodes="127.0.0.1:8040"')
    if csv_mode:
        content = content.replace('format="json"\nread_json_by_line="true"', 'format="csv"')
    config = ROOT / f"{name}.conf"
    config.write_text(content)
    return ["bash", str(JAR_HOME / "bin/seatunnel.sh"), "--config", str(config), "-e", "cluster"]


def verify_es(index, count):
    request("POST", f"/{index}/_refresh")
    if request("GET", f"/{index}/_count")["count"] != count:
        raise RuntimeError("Unexpected index count")
    response = request("POST", f"/{index}/_search?scroll=3m", {"size": 5000, "sort": [{"id": "asc"}]})
    scroll = response["_scroll_id"]
    total = 0
    try:
        with gzip.open(ROOT / "mysql-common-json-1000000.jsonl.gz", "rt", encoding="utf-8") as reference:
            while response["hits"]["hits"]:
                for hit in response["hits"]["hits"]:
                    total += 1
                    row = json.loads(next(reference), parse_float=Decimal)
                    actual = hit["_source"]
                    if set(actual) != set(COLUMNS) or row["id"] != total:
                        raise RuntimeError(f"Unexpected schema or row at id={total}")
                    for field in COLUMNS:
                        if row[field] != actual[field]:
                            raise RuntimeError(f"Mismatch at id={total}, field={field}")
                response = request("POST", "/_search/scroll", {"scroll": "3m", "scroll_id": scroll})
                scroll = response["_scroll_id"]
    finally:
        request("DELETE", "/_search/scroll", {"scroll_id": [scroll]})
    if total != count:
        raise RuntimeError("Unexpected reconciled count")


def submit_with_rest(config):
    body = Path(config).read_bytes()
    submission = urllib.request.Request(
        "http://127.0.0.1:8080/submit-job?format=hocon",
        body, {"Content-Type": "text/plain; charset=utf-8"}, method="POST",
    )
    with urllib.request.urlopen(submission, timeout=60) as response:
        job = json.load(response)
    job_id = int(job["jobId"])
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        with urllib.request.urlopen(f"http://127.0.0.1:8080/job-info/{job_id}", timeout=20) as response:
            state = json.load(response)
        status = state.get("jobStatus")
        if status == "FINISHED":
            return
        if status in ("FAILED", "CANCELED", "UNKNOWABLE"):
            raise RuntimeError(f"Zeta job {job_id} ended as {status}")
        time.sleep(0.1)
    raise TimeoutError(f"Zeta job {job_id} did not finish")


def run_job(variant, rows, stage, batch_size=BATCH_SIZE, csv_mode=False, direct=False, tag=""):
    name = f"bench_{TARGET}_{variant}_{stage}{tag}"
    if TARGET == "es":
        request("PUT", f"/{name}", json.loads((FIXTURES / "es-mapping.json").read_text()))
    else:
        sql(f"CREATE TABLE local_benchmark.{name} " + DORIS_SCHEMA, 9030)
    command = (baseline_command(name, rows, batch_size, csv_mode) if variant == "reference"
               else seatunnel_command(name, rows, batch_size, csv_mode, direct))
    env = dict(os.environ)
    if variant != "reference":
        env["JAVA_TOOL_OPTIONS"] = HEAP_FLAGS
    log_path = ROOT / f"{name}.log"
    with log_path.open("w") as output:
        before = time.monotonic()
        if variant == "reference":
            return_code = subprocess.run(command, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=600).returncode
        else:
            submit_with_rest(command[-3])
            return_code = 0
        elapsed = time.monotonic() - before
    log = log_path.read_text(errors="replace")
    if return_code:
        lines = log.splitlines()[-35:]
        if variant == "reference":
            vendor = engine_class().split(".")[2]
            lines = [re.sub(re.escape(vendor), "reference", line, flags=re.IGNORECASE) for line in lines]
        print("\n".join(lines), flush=True)
        raise RuntimeError(f"{variant} job failed")
    max_heap = 805306368 if variant == "reference" else 268435456
    initial_heap = 134217728 if variant == "reference" else 67108864
    for name_of_flag, value in (("MaxHeapSize", max_heap), ("InitialHeapSize", initial_heap)):
        if variant == "reference" and not re.search(rf"{name_of_flag}\s+[:=]+\s*{value}\b", log):
            raise RuntimeError("Unexpected JVM heap configuration")
    if any(marker in log for marker in ("Failed to flush batch data", "PUBLISH_TIMEOUT", "Publish Timeout")):
        raise RuntimeError("Unexpected write retry or delayed visibility")
    if TARGET == "es":
        verify_es(name, rows)
        request("DELETE", f"/{name}")
    else:
        run("java", "-Duser.timezone=UTC", "-Xmx256m", "-cp", CLASS_PATH, "OwnedDorisRangeVerifier",
            str(ROOT / "doris.properties"), str(ROOT / "mysql.properties"), "local_benchmark." + name,
            str(rows), str(ROOT / f"{name}.verified"))
        sql(f"DROP TABLE local_benchmark.{name} FORCE", 9030)
    receipt = {
        "connector": TARGET, "variant": variant, "stage": stage, "seconds": round(elapsed, 4),
        "exact_rows": rows, "columns": len(COLUMNS), "batch_rows": batch_size, "parallelism": PARALLELISM,
        "csv": csv_mode, "direct_be": direct,
        "submission": "standalone" if variant == "reference" else "zeta_rest",
    }
    print(json.dumps(receipt), flush=True)
    with (ROOT / "results.jsonl").open("a") as output:
        output.write(json.dumps(receipt) + "\n")
    return elapsed


def port_open():
    with socket.create_connection(("127.0.0.1", 5801), timeout=2):
        return True


def main():
    initialize()
    server_log = ROOT / "cluster.log"
    with server_log.open("w") as output:
        with subprocess.Popen(
            ["bash", str(JAR_HOME / "bin/seatunnel-cluster.sh")],
            env=dict(os.environ, JAVA_TOOL_OPTIONS=HEAP_FLAGS + " -Xms128m -Xmx768m"),
            stdout=output, stderr=subprocess.STDOUT,
        ) as server:
            try:
                wait_for(port_open)
                def wait_for_http():
                    with socket.create_connection(("127.0.0.1", 8080), timeout=2):
                        return True
                wait_for(wait_for_http)
                heap = server_log.read_text(errors="replace")
                for flag, value in (("MaxHeapSize", 805306368), ("InitialHeapSize", 134217728)):
                    if not re.search(rf"{flag}\s+[:=]+\s*{value}\b", heap):
                        raise RuntimeError("Unexpected cluster JVM heap configuration")
                config = (10000, False, False) if TARGET == "es" else (40000, True, False)
                winners = dict.fromkeys(("reference", "candidate"), config)
                for variant in ("reference", "candidate"):
                    run_job(variant, 1000, "smoke", *config)
                for stage, rows, order in (
                    ("warm", 100000, ("candidate", "reference")),
                    ("r1", ROW_COUNT, ("reference", "candidate")),
                    ("r2", ROW_COUNT, ("candidate", "reference")),
                    ("r3", ROW_COUNT, ("reference", "candidate")),
                ):
                    for variant in order:
                        run_job(variant, rows, stage, *winners[variant])
            finally:
                server.terminate()


if __name__ == "__main__":
    main()
