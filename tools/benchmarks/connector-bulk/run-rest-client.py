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

"""Measure one SDK or standard-library REST operation from a fresh process."""

import re
import sys
import time
from pathlib import Path

BASE = "http://127.0.0.1:8080"
POLL_SECONDS = 0.2


def wait(submit, details):
    result = submit()
    job_id = result.get("jobId") if isinstance(result, dict) else None
    if not re.fullmatch(r"[0-9]+", str(job_id)):
        raise RuntimeError("Engine did not return a job ID")
    print(f"BENCH_REST_ACK {time.time_ns() // 1_000_000}", flush=True)
    deadline = time.monotonic() + 600
    polls = 0
    while time.monotonic() < deadline:
        info = details(job_id)
        polls += 1
        status = info.get("jobStatus")
        if status == "FINISHED":
            print(f"BENCH_REST_POLLS {polls}", flush=True)
            return
        if status in ("FAILED", "CANCELED", "UNKNOWABLE"):
            raise RuntimeError(f"Zeta job ended as {status}")
        time.sleep(POLL_SECONDS)
    raise TimeoutError("Zeta job did not finish")


def main():
    mode, config_path = sys.argv[1:]
    config = Path(config_path)
    if mode == "sdk":
        from seatunnel import SeaTunnelClient, SubmitJobQueryParams

        data = config.read_text(encoding="utf-8")
        with SeaTunnelClient(BASE) as client:
            wait(
                lambda: client.jobs.submit_job(data, SubmitJobQueryParams()),
                client.jobs.get_job_details,
            )
        return
    if mode != "python_rest":
        raise ValueError(mode)

    from seatunnel_cli.rest import request_json

    data = config.read_bytes()
    wait(
        lambda: request_json(
            f"{BASE}/submit-job?format=hocon", method="POST", data=data,
            headers={"Content-Type": "text/plain; charset=utf-8"}, timeout=30,
        ),
        lambda job_id: request_json(f"{BASE}/job-info/{job_id}", timeout=10),
    )


if __name__ == "__main__":
    main()
