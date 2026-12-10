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

"""Add timestamp markers to an isolated benchmark checkout."""

from pathlib import Path

STARTER = Path("seatunnel-core/seatunnel-starter/src/main")
STARTER_JAVA = STARTER / "java/org/apache/seatunnel/core/starter/seatunnel"
ENGINE = Path("seatunnel-engine")
CLIENT = ENGINE / "seatunnel-engine-client/src/main/java/org/apache/seatunnel/engine/client/job"
PARSER = ENGINE / "seatunnel-engine-core/src/main/java/org/apache/seatunnel/engine/core/parse"


def insert(path, anchor, addition, *, after=False):
    source = path.read_text()
    if source.count(anchor) != 1:
        raise ValueError(f"Expected a single instrumentation anchor in {path}: {anchor}")
    replacement = anchor + addition if after else addition + anchor
    path.write_text(source.replace(anchor, replacement))


def before(path, anchor, name):
    indent = anchor[: len(anchor) - len(anchor.lstrip(" "))]
    insert(
        path, anchor,
        f'{indent}System.err.println("BENCH_CLI {name} " + System.currentTimeMillis());\n',
    )


insert(
    STARTER / "bin/seatunnel.sh",
    'java ${JAVA_OPTS} -cp ${CLASS_PATH} ${APP_MAIN} "${args[@]}"',
    'printf "BENCH_CLI java_exec %s\\n" "$(date +%s%3N)" >&2\n',
)
before(STARTER_JAVA / "SeaTunnelClient.java", "        ClientCommandArgs clientCommandArgs =", "main")
before(STARTER_JAVA / "command/ClientExecuteCommand.java",
       "            engineClient = new SeaTunnelClient(clientConfig);", "connect_begin")
before(STARTER_JAVA / "command/ClientExecuteCommand.java",
       "            if (clientCommandArgs.isListJob()) {", "connect_end")

environment = CLIENT / "ClientJobExecutionEnvironment.java"
before(environment, "        LogicalDag logicalDag = getLogicalDag();", "prepare_begin")
before(environment, "        JobImmutableInformation jobImmutableInformation =", "prepare_end")

parser = PARSER / "MultipleTableJobConfigParser.java"
before(parser, "        List<URL> sourceConnectorJars = getConnectorJarList", "discovery_begin")
before(parser, '            log.info("start generating all sources.");', "source_begin")
before(parser, '            log.info("start generating all transforms.");', "source_end")
before(parser, '            log.info("start generating all sinks.");', "sink_begin")
before(parser, "            Set<URL> factoryUrls = getUsedFactoryUrls(sinkActions);", "sink_end")

proxy = CLIENT / "ClientJobProxy.java"
before(proxy, "        ClientMessage request =\n                SeaTunnelSubmitJobCodec.encodeRequest(", "encode_begin")
before(proxy, "        PassiveCompletableFuture<Void> submitJobFuture =", "rpc_begin")
before(proxy, '        LOGGER.info(\n                String.format(\n                        "Submit job finished', "rpc_end")
