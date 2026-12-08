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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Objects;
import java.util.Properties;

/**
 * Reconciles every cell of the fixed contiguous-ID fixture using bounded Doris ID ranges.
 *
 * <p>Uses the existing shared cell comparator unchanged. Whole-table counts and complete source-ID
 * coverage detect extra, missing and duplicate rows. No values are sampled, hashed or truncated;
 * range queries keep result sorting and JDBC buffers bounded on the small owned fixture.
 */
public class OwnedDorisRangeVerifier {
    /**
     * Reads target/source properties, a task-owned table, expected rows and a new result path.
     * Both JDBC connections are read-only in use; this helper executes SELECT statements only.
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            throw new IllegalArgumentException("target/source properties, table, rows, result required");
        }
        Properties target = AllJdbcAdmin.props(args[0]);
        Properties source = AllJdbcAdmin.props(args[1]);
        String table = args[2];
        long expected = Long.parseLong(args[3]);
        if (!table.matches("local_benchmark[.](smoke_full_(compare|st)|bench_[a-z0-9_]+)")
                || expected < 0 || expected > 1_000_000
                || !target.getProperty("url").startsWith("jdbc:mysql:")
                || !source.getProperty("url").startsWith("jdbc:mysql:")) {
            throw new IllegalArgumentException("Only the bounded owned MySQL-protocol fixture is allowed");
        }
        long checked = 0;
        try (Connection tc = AllJdbcAdmin.connect(target);
                Connection sc = AllJdbcAdmin.connect(source)) {
            requireDeclaredBinaryTextColumn(tc, table);
            if (count(tc, table) != expected) {
                throw new IllegalStateException("Target whole-table count differs before reconciliation");
            }
            try (Statement ss = sc.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
                    Statement ts = tc.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                ss.setFetchSize(Integer.MIN_VALUE);
                ts.setFetchSize(Integer.MIN_VALUE);
                try (ResultSet sr = ss.executeQuery("SELECT " + AllJdbcAdmin.columns(false).replace("time_value", "CAST(time_value AS CHAR) AS time_value")
                        + " FROM bench_source WHERE id<=" + expected + " ORDER BY id")) {
                    for (long lower = 0; lower < expected; lower += 5000) {
                        long upper = Math.min(expected, lower + 5000);
                        try (ResultSet tr = ts.executeQuery("SELECT " + AllJdbcAdmin.columns(true)
                                + " FROM " + table + " WHERE ID>" + lower + " AND ID<=" + upper
                                + " ORDER BY ID")) {
                            for (long id = lower + 1; id <= upper; id++) {
                                if (!sr.next() || sr.getLong(1) != id || !tr.next()) {
                                    throw new IllegalStateException("Missing/invalid fixture row id=" + id);
                                }
                                for (int column = 1; column <= 19; column++) {
                                    // TIME is deliberately transported into VARCHAR. Compare the entire
                                    // projected text; java.sql.Time would discard fractional digits.
                                    Object sourceValue = column == 14 ? sr.getString(column) : AllJdbcAdmin.cell(sr, column);
                                    // The declared binary transport is BASE64 text in VARCHAR(64).
                                    // Doris reports CHAR over this JDBC protocol, so do not encode
                                    // its already-encoded text as binary again.
                                    Object targetValue = column == 14 || column == 16
                                            ? tr.getString(column) : AllJdbcAdmin.cell(tr, column);
                                    if (!Objects.equals(sourceValue, targetValue)) {
                                        throw new IllegalStateException("Mismatch id=" + id
                                                + " column=" + AllJdbcAdmin.NAMES[column - 1]);
                                    }
                                }
                                checked++;
                            }
                            if (tr.next()) {
                                throw new IllegalStateException("Extra/duplicate row in target ID range");
                            }
                        }
                    }
                    if (sr.next()) {
                        throw new IllegalStateException("Unexpected source row after fixture range");
                    }
                }
            }
            if (checked != expected || count(tc, table) != expected) {
                throw new IllegalStateException("Final full row count changed");
            }
        }
        String result = "EXACT_MATCH rows=" + checked + " columns=19 range_size=5000 whole_table_count=true\n";
        Files.write(Path.of(args[4]), result.getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    }

    /**
     * Attests the owned logical schema instead of guessing transport semantics from JDBC CHAR.
     */
    private static void requireDeclaredBinaryTextColumn(Connection connection, String table) throws Exception {
        String[] name = table.split("[.]");
        String query = "SELECT DATA_TYPE,CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS"
                + " WHERE TABLE_SCHEMA='" + name[0] + "' AND TABLE_NAME='" + name[1]
                + "' AND COLUMN_NAME='binary_hex'";
        try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(query)) {
            if (!result.next() || !"varchar".equalsIgnoreCase(result.getString(1))
                    || result.getLong(2) != 64 || result.next()) {
                throw new IllegalStateException("Owned binary transport must be declared VARCHAR(64)");
            }
        }
    }

    private static long count(Connection connection, String table) throws Exception {
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT COUNT(*) FROM " + table)) {
            if (!result.next()) {
                throw new IllegalStateException("Whole-table count returned no row");
            }
            return result.getLong(1);
        }
    }
}
