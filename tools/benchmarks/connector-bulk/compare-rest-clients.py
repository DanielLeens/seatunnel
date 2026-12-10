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

"""Compare cold clients on one prestarted Zeta cluster and reconcile each target."""

import json
import os
import re
import subprocess
import sys
import time

from run import (
    CLASS_PATH,
    COLUMNS,
    DORIS_SCHEMA,
    FIXTURES,
    HEAP_FLAGS,
    JAR_HOME,
    ROOT,
    ROW_COUNT,
    initialize,
    port_open,
    run,
    seatunnel_command,
    sql,
    start_cluster,
    submission_phases,
    wait_for,
)

CLIENTS = ("java", "sdk", "python_rest", "shell_rest", "java_rest")
CLOCK_TICKS = os.sysconf("SC_CLK_TCK")


def cluster_cpu(pid):
    from pathlib import Path

    stat = Path(f"/proc/{pid}/stat").read_text()
    fields = stat[stat.rindex(")") + 2 :].split()
    return (int(fields[11]) + int(fields[12])) / CLOCK_TICKS


def command_for(variant, command):
    config = command[command.index("--config") + 1]
    if variant == "java":
        return command
    if variant == "java_rest":
        return ["bash", str(JAR_HOME / "bin/seatunnel-java-rest.sh"), config]
    if variant == "shell_rest":
        return ["bash", str(FIXTURES / "run-rest-client.sh"), config]
    return [sys.executable, str(FIXTURES / "run-rest-client.py"), variant, config]


def marker(log, pattern):
    values = re.findall(pattern, log, flags=re.MULTILINE)
    if len(values) != 1:
        raise RuntimeError(f"Expected one client timing marker for {pattern}")
    return int(values[0])


def measure(variant, stage, server_pid):
    name = f"bench_rest_{variant}_{stage}"
    sql(f"CREATE TABLE local_benchmark.{name} " + DORIS_SCHEMA, 9030)
    command = command_for(
        variant, seatunnel_command(name, ROW_COUNT, 40000, True, False, "tls", 1)
    )
    profile = ROOT / f"{name}.time"
    log_path = ROOT / f"{name}.log"
    server_log = JAR_HOME / "logs/seatunnel-engine-server.log"
    offset = server_log.stat().st_size
    env = dict(os.environ, JAVA_TOOL_OPTIONS=HEAP_FLAGS)
    with log_path.open("w") as output:
        cpu_start = cluster_cpu(server_pid)
        started_at = time.time()
        start = time.monotonic()
        result = subprocess.run(
            ["/usr/bin/time", "-o", str(profile), "-f", "%U %S %M", *command],
            env=env, stdout=output, stderr=subprocess.STDOUT, timeout=620,
        )
        elapsed = time.monotonic() - start
        engine_cpu = cluster_cpu(server_pid) - cpu_start
    log = log_path.read_text(errors="replace")
    if result.returncode:
        print("\n".join(log.splitlines()[-18:]), flush=True)
        raise RuntimeError(f"{variant} failed with exit code {result.returncode}")
    deadline = time.monotonic() + 2
    while True:
        with server_log.open("rb") as stream:
            stream.seek(offset)
            fresh_log = stream.read().decode(errors="replace")
        if " to FINISHED." in fresh_log or time.monotonic() >= deadline:
            break
        time.sleep(0.05)
    if any(signal in fresh_log for signal in (
        "Failed to flush batch data", "PUBLISH_TIMEOUT", "Publish Timeout"
    )):
        raise RuntimeError(f"{variant} hit a write retry or a visibility delay")
    if variant == "java":
        ack = marker(log, r"^BENCH_CLI rpc_end (\d+)$")
        polls = None
    else:
        ack = marker(log, r"^BENCH_REST_ACK (\d+)$")
        polls = marker(log, r"^BENCH_REST_POLLS (\d+)$")
    user_cpu, system_cpu, max_rss = profile.read_text().split()
    receipt = {
        "variant": variant,
        "stage": stage,
        "seconds": round(elapsed, 4),
        "submit_ack_ms": round(ack - started_at * 1000),
        "client_cpu_s": round(float(user_cpu) + float(system_cpu), 2),
        "client_max_rss_kib": int(max_rss),
        "engine_cpu_s": round(engine_cpu, 2),
        "status_polls": polls,
    }
    receipt.update(submission_phases(fresh_log, started_at, elapsed))

    run("java", "-Duser.timezone=UTC", "-Xmx256m", "-cp", CLASS_PATH, "OwnedDorisRangeVerifier",
        str(ROOT / "doris.properties"), str(ROOT / "mysql.properties"), f"local_benchmark.{name}",
        str(ROW_COUNT), str(ROOT / f"{name}.verified"))
    sql(f"DROP TABLE local_benchmark.{name} FORCE", 9030)
    receipt.update(exact_rows=ROW_COUNT, columns=len(COLUMNS))
    print(json.dumps(receipt), flush=True)
    with (ROOT / "results.jsonl").open("a") as output:
        output.write(json.dumps(receipt) + "\n")


def main():
    initialize()
    with (ROOT / "cluster-rest-clients.log").open("w") as output:
        with start_cluster(output, "-Xms128m -Xmx768m") as server:
            try:
                wait_for(port_open)
                wait_for(lambda: port_open(8080))
                for variant in CLIENTS:
                    measure(variant, "warm", server.pid)
                for index in range(3):
                    shift = index * 2
                    for variant in CLIENTS[shift:] + CLIENTS[:shift]:
                        measure(variant, f"r{index + 1}", server.pid)
            finally:
                server.terminate()


if __name__ == "__main__":
    main()
