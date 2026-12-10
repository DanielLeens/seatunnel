#!/usr/bin/env bash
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

set -euo pipefail
base=http://127.0.0.1:8080
response=$(curl --silent --show-error --fail --max-time 30 \
    -H 'Content-Type: text/plain; charset=utf-8' --data-binary "@$1" \
    "$base/submit-job?format=hocon")
job_id=$(jq -er '.jobId | select(type == "string" and test("^[0-9]+$"))' <<< "$response")
printf 'BENCH_REST_ACK %s\n' "$(date +%s%3N)"
deadline=$((SECONDS + 600))
polls=0
while (( SECONDS < deadline )); do
    info=$(curl --silent --show-error --fail --max-time 10 "$base/job-info/$job_id")
    status=$(jq -r '.jobStatus // ""' <<< "$info")
    polls=$((polls + 1))
    case "$status" in
        FINISHED) printf 'BENCH_REST_POLLS %s\n' "$polls"; exit 0 ;;
        FAILED|CANCELED|UNKNOWABLE) printf 'Zeta job ended as %s\n' "$status" >&2; exit 1 ;;
    esac
    sleep 0.2
done
printf 'Zeta job did not finish\n' >&2
exit 1
