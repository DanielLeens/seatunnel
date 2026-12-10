/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** Single-job REST submission probe using the same Java launcher as the native CLI. */
public final class BenchRestClient {

    private static final String BASE = "http://127.0.0.1:8080";

    private BenchRestClient() {}

    public static void main(String[] args) throws Exception {
        JsonObject response = request("/submit-job?format=hocon", Files.readAllBytes(Path.of(args[0])));
        String id = response.has("jobId") ? response.get("jobId").getAsString() : "";
        if (!id.matches("[0-9]+")) {
            throw new IllegalStateException("Engine did not return a job ID");
        }
        System.out.println("BENCH_REST_ACK " + System.currentTimeMillis());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(600);
        int polls = 0;
        while (System.nanoTime() < deadline) {
            JsonObject info = request("/job-info/" + id, null);
            polls++;
            String status = info.has("jobStatus") ? info.get("jobStatus").getAsString() : "";
            switch (status) {
                case "FINISHED":
                    System.out.println("BENCH_REST_POLLS " + polls);
                    return;
                case "FAILED":
                case "CANCELED":
                case "UNKNOWABLE":
                    throw new IllegalStateException("Zeta job ended as " + status);
                default:
                    Thread.sleep(200);
            }
        }
        throw new IllegalStateException("Zeta job did not finish");
    }

    private static JsonObject request(String path, byte[] body) throws Exception {
        HttpURLConnection connection =
                (HttpURLConnection) new URL(BASE + path).openConnection();
        connection.setConnectTimeout(10_000);
        connection.setReadTimeout(body == null ? 10_000 : 30_000);
        if (body != null) {
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "text/plain; charset=utf-8");
            connection.setFixedLengthStreamingMode(body.length);
            try (OutputStream output = connection.getOutputStream()) {
                output.write(body);
            }
        }
        try (InputStream input = connection.getInputStream()) {
            return JsonParser.parseString(new String(input.readAllBytes(), StandardCharsets.UTF_8))
                    .getAsJsonObject();
        }
    }
}
