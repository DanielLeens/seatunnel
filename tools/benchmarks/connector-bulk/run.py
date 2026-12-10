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
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
import zipfile
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from statistics import median
from pathlib import Path

FIXTURES = Path(__file__).resolve().parent
ROOT = Path(os.environ["RUNNER_TEMP"]) / "connector-bulk"
COLUMNS = "id small_value int_value big_value decimal_value float_value double_value boolean_value ascii_value unicode_value empty_value nullable_value date_value time_value timestamp_value binary_hex clob_value nclob_value json_text".split()
JAR_HOME = ROOT / "seatunnel"
CLASS_PATH = f"{ROOT}:{JAR_HOME}/lib/*"
TARGET = sys.argv[1]
BASELINE_BUNDLE = Path(sys.argv[2])
BENCHMARK_MODE = sys.argv[3] if len(sys.argv) > 3 else "profile"
PARALLELISM = 3
BATCH_SIZE = 5000 if TARGET == "es" else 20000
ROW_COUNT = 1000000
HEAP_FLAGS = "-Duser.timezone=UTC -Dhazelcast.phone.home.enabled=false -XX:+PrintFlagsFinal"
MYSQL_TRANSPORT_OPTIONS = {
    "driver_default": "",
    "tls": "&useSSL=true&requireSSL=true&verifyServerCertificate=false",
    "plaintext": "&useSSL=false",
}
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
    for _ in range(150):
        try:
            return probe()
        except (OSError, subprocess.CalledProcessError):
            time.sleep(2)
    raise RuntimeError("Fixture service did not become ready")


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


def baseline_command(name, rows, batch_size, csv_mode, source_transport):
    conf = json.loads((FIXTURES / f"{TARGET}-baseline.json").read_text())
    content = conf["job"]["content"][0]
    params = content["reader"]["parameter"]["connection"][0]
    params["jdbcUrl"][0] += MYSQL_TRANSPORT_OPTIONS[source_transport]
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


def seatunnel_command(name, rows, batch_size, csv_mode, direct, source_transport, replicas):
    content = (FIXTURES / f"{TARGET}-seatunnel.conf").read_text()
    mysql_transport_options = MYSQL_TRANSPORT_OPTIONS[source_transport]
    content = (content.replace('serverTimezone=UTC"', f'serverTimezone=UTC{mysql_transport_options}"')
        .replace("parallelism=1", f"parallelism={PARALLELISM}")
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
        if replicas != 1:
            content = content.replace("sink.enable-2pc=false",
                                      f"multi_table_sink_replica={replicas}\nsink.enable-2pc=false")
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


def submit_with_rest(config_path):
    submission = urllib.request.Request(
        "http://127.0.0.1:8080/submit-job?format=hocon", Path(config_path).read_bytes(),
        {"Content-Type": "text/plain; charset=utf-8"}, method="POST",
    )
    with urllib.request.urlopen(submission, timeout=60) as response:
        job_id = int(json.load(response)["jobId"])
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        with urllib.request.urlopen(f"http://127.0.0.1:8080/job-info/{job_id}", timeout=20) as response:
            status = json.load(response).get("jobStatus")
        if status == "FINISHED":
            return
        if status in ("FAILED", "CANCELED", "UNKNOWABLE"):
            raise RuntimeError(f"Zeta job {job_id} ended as {status}")
        time.sleep(0.1)
    raise TimeoutError(f"Zeta job {job_id} did not finish")


def run_job(variant, rows, stage, batch_size=BATCH_SIZE, csv_mode=False, direct=False, tag="",
            source_transport="driver_default", replicas=1, jdbc_revision=None):
    recording = ROOT / f"diagnostic-{variant}.jfr"
    server_pid = None
    name = f"bench_{TARGET}_{variant}_{stage}{tag}"
    if TARGET == "es":
        request("PUT", f"/{name}", json.loads((FIXTURES / "es-mapping.json").read_text()))
    else:
        sql(f"CREATE TABLE local_benchmark.{name} " + DORIS_SCHEMA, 9030)
    command = (baseline_command(name, rows, batch_size, csv_mode, source_transport)
               if variant == "reference" else
               seatunnel_command(name, rows, batch_size, csv_mode, direct, source_transport, replicas))
    if BENCHMARK_MODE == "cli_compare" and variant == "candidate":
        command[1] = str(JAR_HOME / "bin/seatunnel-candidate.sh")
    env = dict(os.environ)
    if variant != "reference":
        env["JAVA_TOOL_OPTIONS"] = HEAP_FLAGS
    verify_writer_count = BENCHMARK_MODE == "writer_replicas" and variant == "candidate"
    use_rest = (BENCHMARK_MODE == "rest_submission" and variant == "candidate") or variant == "rest"
    collect_phases = BENCHMARK_MODE in ("submission_phases", "cli_compare") and variant != "reference"
    server_log = JAR_HOME / "logs/seatunnel-engine-server.log"
    server_log_offset = server_log.stat().st_size if verify_writer_count or use_rest or collect_phases else 0
    if stage == "profile":
        if variant == "reference":
            command.insert(1, f"-XX:StartFlightRecording=settings=profile,filename={recording},dumponexit=true")
        else:
            jvms = run("jcmd", "-l", capture_output=True, text=True).stdout.splitlines()
            matches = [line.split()[0] for line in jvms if "SeaTunnelServer" in line]
            if len(matches) != 1:
                raise RuntimeError("Expected one isolated cluster JVM")
            server_pid = matches[0]
            run("jcmd", server_pid, "JFR.start", "name=ingestion", "settings=profile", capture_output=True)
    log_path = ROOT / f"{name}.log"
    with log_path.open("w") as output:
        started_at = time.time()
        before = time.monotonic()
        if use_rest:
            submit_with_rest(command[command.index("--config") + 1])
            return_code = 0
        else:
            return_code = subprocess.run(
                command, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=600
            ).returncode
        elapsed = time.monotonic() - before
    if server_pid is not None:
        run("jcmd", server_pid, "JFR.stop", "name=ingestion", f"filename={recording}", capture_output=True)
    log = log_path.read_text(errors="replace")
    fresh_server_log = ""
    if use_rest or collect_phases:
        deadline = time.monotonic() + 2
        while True:
            with server_log.open("rb") as stream:
                stream.seek(server_log_offset)
                fresh_server_log = stream.read().decode(errors="replace")
            if not collect_phases or " to FINISHED." in fresh_server_log or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        if use_rest:
            log = fresh_server_log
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
        if not use_rest and not re.search(rf"{name_of_flag}\s+[:=]+\s*{value}\b", log):
            raise RuntimeError("Unexpected JVM heap configuration")
    if any(marker in log + fresh_server_log for marker in (
        "Failed to flush batch data", "PUBLISH_TIMEOUT", "Publish Timeout",
    )):
        raise RuntimeError("Unexpected write retry or delayed visibility")
    if TARGET == "es":
        verify_es(name, rows)
        request("DELETE", f"/{name}")
    else:
        run("java", "-Duser.timezone=UTC", "-Xmx256m", "-cp", CLASS_PATH, "OwnedDorisRangeVerifier",
            str(ROOT / "doris.properties"), str(ROOT / "mysql.properties"), "local_benchmark." + name,
            str(rows), str(ROOT / f"{name}.verified"))
        sql(f"DROP TABLE local_benchmark.{name} FORCE", 9030)
    if verify_writer_count:
        with server_log.open("rb") as stream:
            stream.seek(server_log_offset)
            writers = stream.read().count(b"init RecordBuffer capacity 1048576, count 8")
        if writers != PARALLELISM * replicas:
            raise RuntimeError(f"Expected {PARALLELISM * replicas} Doris writers, observed {writers}")
    receipt = {
        "connector": TARGET, "variant": variant, "stage": stage, "seconds": round(elapsed, 4),
        "exact_rows": rows, "columns": len(COLUMNS), "batch_rows": batch_size, "parallelism": PARALLELISM,
        "csv": csv_mode, "direct_be": direct, "source_transport": source_transport,
        "sink_writers": PARALLELISM * replicas, "jdbc_revision": jdbc_revision,
        "submission": "zeta_rest" if use_rest else "process",
    }
    if collect_phases:
        receipt["submission"] = "zeta_rest" if use_rest else "zeta_cli"
        receipt.update(submission_phases(fresh_server_log, started_at, elapsed))
        if not use_rest:
            receipt.update(cli_details(log, started_at, receipt["until_running_s"]))
    print(json.dumps(receipt), flush=True)
    with (ROOT / "results.jsonl").open("a") as output:
        output.write(json.dumps(receipt) + "\n")
    if stage == "profile":
        report_recording(variant, recording, log)
    return elapsed


def submission_phases(log, started_at, elapsed):
    states = {}
    for line in log.splitlines():
        match = re.search(
            r"^(?:\[[^\]]*\]\s+)?(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d[.,]\d+).*PhysicalPlan"
            r".* turned from state \w+ to (RUNNING|FINISHED)\.", line,
        )
        if match:
            states.setdefault(match.group(2), []).append(
                datetime.fromisoformat(match.group(1).replace(",", "."))
                .replace(tzinfo=timezone.utc).timestamp()
            )
    running, finished = states.get("RUNNING", []), states.get("FINISHED", [])
    if len(running) != 1 or len(finished) != 1:
        counts = {key: len(values) for key, values in states.items()}
        raise RuntimeError(f"Expected one RUNNING and FINISHED transition, observed {counts}")
    return {
        "until_running_s": round(running[0] - started_at, 4),
        "running_to_finished_s": round(finished[0] - running[0], 4),
        "after_finished_s": round(max(0, started_at + elapsed - finished[0]), 4),
    }


def cli_details(log, started_at, until_running):
    expected = (
        "java_exec", "main", "connect_begin", "connect_end", "prepare_begin", "discovery_begin",
        "source_begin", "source_end", "sink_begin", "sink_end", "prepare_end",
        "encode_begin", "rpc_begin", "rpc_end",
    )
    marks = re.findall(r"^BENCH_CLI (\w+) (\d+)$", log, re.MULTILINE)
    if tuple(name for name, _ in marks) != expected:
        raise RuntimeError(f"Unexpected CLI timestamp sequence: {[name for name, _ in marks]}")
    times = {name: int(timestamp) for name, timestamp in marks}
    if list(times.values()) != sorted(times.values()):
        raise RuntimeError("The CLI wall clock moved backwards")
    phases = {
        "jvm_to_main_ms": ("java_exec", "main"),
        "main_to_connect_ms": ("main", "connect_begin"),
        "connect_ms": ("connect_begin", "connect_end"),
        "connect_to_prepare_ms": ("connect_end", "prepare_begin"),
        "prepare_ms": ("prepare_begin", "prepare_end"),
        "discovery_and_classloader_ms": ("discovery_begin", "source_begin"),
        "source_prepare_ms": ("source_begin", "source_end"),
        "sink_prepare_ms": ("sink_begin", "sink_end"),
        "logical_dag_serialization_ms": ("prepare_end", "encode_begin"),
        "request_encoding_ms": ("encode_begin", "rpc_begin"),
        "submit_rpc_ms": ("rpc_begin", "rpc_end"),
    }
    details = {key: times[end] - times[begin] for key, (begin, end) in phases.items()}
    details["shell_launcher_ms"] = round(times["java_exec"] - 1000 * started_at)
    details["rpc_return_to_running_ms"] = round(1000 * (started_at + until_running) - times["rpc_end"])
    return details


def report_recording(variant, recording, client_log):
    events = run("jfr", "print", "--json", "--stack-depth", "16", "--events",
                 "jdk.ExecutionSample,jdk.SocketRead", str(recording), capture_output=True, text=True)
    recording_events = json.loads(events.stdout)["recording"]["events"]
    samples = Counter()
    for event in recording_events:
        values = event["values"]
        frames = (values.get("stackTrace") or {}).get("frames", ())
        if event["type"] != "jdk.ExecutionSample" or not frames:
            continue
        frame = frames[0]["method"]
        class_name = frame["type"]["name"].replace("/", ".")
        if variant == "reference":
            vendor = engine_class().split(".")[2]
            class_name = re.sub(re.escape(vendor), "reference", class_name, flags=re.IGNORECASE)
        thread = values.get("sampledThread", {}).get("javaName", "unknown")
        samples[(thread, class_name + "." + frame["name"])] += 1
    print(json.dumps({
        "diagnostic": variant,
        "execution_samples": sum(samples.values()),
        "hottest_frames": [[thread, method, count] for (thread, method), count in samples.most_common(24)],
    }), flush=True)

    # The installed client and server format the same Doris response with different whitespace.
    logs = client_log
    if variant != "reference":
        logs += (JAR_HOME / "logs/seatunnel-engine-server.log").read_text(errors="replace")
    summaries = []
    for match in re.finditer(r"(?:load Result |StreamLoad response :\s*)(\{)", logs):
        try:
            data, _ = json.JSONDecoder().raw_decode(logs[match.start(1):])
        except ValueError:
            continue
        if data.get("NumberTotalRows") and "ReceiveDataTimeMs" in data:
            summaries.append(data)
    if summaries:
        measures = ("ReceiveDataTimeMs", "LoadTimeMs", "CommitAndPublishTimeMs", "WriteDataTimeMs")
        print(json.dumps({"connector": "doris", "diagnostic": variant,
                          "load_responses_in_logs": len(summaries),
                          "p50_ms": {name: median(row[name] for row in summaries) for name in measures}}),
              flush=True)


def port_open(port=5801):
    with socket.create_connection(("127.0.0.1", port), timeout=2):
        return True


def compare_source_transport():
    batch_size, csv_mode, direct = 40000, True, False
    for transport in ("tls", "plaintext"):
        for variant in ("reference", "candidate"):
            run_job(variant, 100000, "warm", batch_size, csv_mode, direct,
                    tag=f"_{transport}", source_transport=transport)
    for round_index in range(3):
        transports = ("tls", "plaintext") if round_index % 2 == 0 else ("plaintext", "tls")
        variants = ("candidate", "reference") if round_index % 2 == 0 else ("reference", "candidate")
        for transport in transports:
            for variant in variants:
                run_job(variant, ROW_COUNT, f"r{round_index + 1}", batch_size, csv_mode, direct,
                        tag=f"_{transport}", source_transport=transport)


def compare_writer_replicas():
    configurations = (("candidate", 1), ("candidate", 2), ("reference", 1))
    for variant, replicas in configurations:
        run_job(variant, 100000, "warm", 40000, True, tag=f"_w{replicas}",
                source_transport="tls", replicas=replicas)
    for round_index in range(3):
        order = configurations[round_index:] + configurations[:round_index]
        for variant, replicas in order:
            run_job(variant, ROW_COUNT, f"r{round_index + 1}", 40000, True, tag=f"_w{replicas}",
                    source_transport="tls", replicas=replicas)


def start_cluster(output, heap_flags="-Xms64m -Xmx512m"):
    return subprocess.Popen(
        ["bash", str(JAR_HOME / "bin/seatunnel-cluster.sh")],
        env=dict(os.environ, JAVA_TOOL_OPTIONS=f"{HEAP_FLAGS} {heap_flags}"),
        stdout=output, stderr=subprocess.STDOUT,
    )


def compare_rest_submission():
    server_log = ROOT / "cluster-rest.log"
    with server_log.open("w") as output:
        with start_cluster(output, "-Xms128m -Xmx768m") as server:
            try:
                wait_for(port_open)
                wait_for(lambda: port_open(8080))
                heap = server_log.read_text(errors="replace")
                for flag, value in (("MaxHeapSize", 805306368), ("InitialHeapSize", 134217728)):
                    if not re.search(rf"{flag}\s+[:=]+\s*{value}\b", heap):
                        raise RuntimeError("Unexpected cluster JVM heap configuration")
                for stage, rows, order in (
                    ("warm1", ROW_COUNT, ("reference", "candidate")),
                    ("warm2", ROW_COUNT, ("candidate", "reference")),
                    ("r1", ROW_COUNT, ("reference", "candidate")),
                    ("r2", ROW_COUNT, ("candidate", "reference")),
                    ("r3", ROW_COUNT, ("reference", "candidate")),
                ):
                    for variant in order:
                        run_job(variant, rows, stage, 40000, True, source_transport="tls",
                                jdbc_revision="open" if variant == "candidate" else None)
            finally:
                server.terminate()


def compare_jdbc_readers():
    jdbc_jar, = (JAR_HOME / "connectors").glob("connector-jdbc-*-2.12.15.jar")
    for round_index in range(3):
        revisions = ("current", "open") if round_index % 2 == 0 else ("open", "current")
        order = ("candidate", "reference") if round_index % 2 == 0 else ("reference", "candidate")
        for revision in revisions:
            shutil.copyfile(JAR_HOME / f"jdbc-{revision}.jar", jdbc_jar)
            tag = f"_{revision}"
            with (ROOT / f"cluster-{round_index}{tag}.log").open("w") as output:
                with start_cluster(output) as server:
                    try:
                        wait_for(port_open)
                        run_job("candidate", 100000, f"warm{round_index}", 40000, True,
                                tag=tag, source_transport="tls", jdbc_revision=revision)
                        for variant in order:
                            run_job(variant, ROW_COUNT, f"r{round_index + 1}", 40000, True,
                                    tag=tag, source_transport="tls", jdbc_revision=revision)
                    finally:
                        server.terminate()


def compare_submission_phases():
    alternative = "candidate" if BENCHMARK_MODE == "cli_compare" else "rest"
    with (ROOT / "cluster-submission.log").open("w") as output:
        with start_cluster(output, "-Xms128m -Xmx768m") as server:
            try:
                wait_for(port_open)
                wait_for(lambda: port_open(8080))
                for stage, order in (
                    ("warm1", ("cli", alternative, "reference")),
                    ("warm2", ("reference", alternative, "cli")),
                    ("r1", ("cli", alternative, "reference")),
                    ("r2", (alternative, "reference", "cli")),
                    ("r3", ("reference", "cli", alternative)),
                ):
                    for variant in order:
                        run_job(variant, ROW_COUNT, stage, 40000, True, source_transport="tls")
            finally:
                server.terminate()


def main():
    initialize()
    if BENCHMARK_MODE in ("submission_phases", "cli_compare"):
        compare_submission_phases()
        return
    if BENCHMARK_MODE == "rest_submission":
        compare_rest_submission()
        return
    if BENCHMARK_MODE == "jdbc_reader":
        compare_jdbc_readers()
        return
    server_log = ROOT / "cluster.log"
    with server_log.open("w") as output:
        with start_cluster(output) as server:
            try:
                wait_for(port_open)
                if BENCHMARK_MODE == "source_transport":
                    compare_source_transport()
                    return
                if BENCHMARK_MODE == "writer_replicas":
                    compare_writer_replicas()
                    return
                config = (10000, False, False) if TARGET == "es" else (40000, True, False)
                winners = dict.fromkeys(("reference", "candidate"), config)
                for variant in ("reference", "candidate"):
                    run_job(variant, 1000, "smoke", *config)
                for stage, rows, order in (
                    ("warm", 100000, ("candidate", "reference")),
                    ("profile", ROW_COUNT, ("reference", "candidate")),
                ):
                    for variant in order:
                        run_job(variant, rows, stage, *winners[variant])
            finally:
                server.terminate()


if __name__ == "__main__":
    main()
