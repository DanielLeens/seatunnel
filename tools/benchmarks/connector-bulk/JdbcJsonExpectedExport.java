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
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.StringJoiner;
import java.util.zip.GZIPOutputStream;

/** Exports the immutable JDBC source for exact JSON reconciliation outside timed jobs. */
public class JdbcJsonExpectedExport {
    public static void main(String[] args) throws Exception {
        Gson gson=new GsonBuilder().serializeNulls().disableHtmlEscaping().create();
        Path destination=Path.of(args[1]);
        if(!destination.getFileName().toString().equals("mysql-common-json-1000000.jsonl.gz"))throw new IllegalArgumentException("Wrong export filename");
        try(Connection c=AllJdbcAdmin.connect(AllJdbcAdmin.props(args[0]));
            Statement s=c.createStatement(ResultSet.TYPE_FORWARD_ONLY,ResultSet.CONCUR_READ_ONLY);
            BufferedWriter out=new BufferedWriter(new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(destination)),StandardCharsets.UTF_8))) {
            s.setFetchSize(Integer.MIN_VALUE);
            long count=0;
            StringJoiner columns=new StringJoiner(",");
            for(String name:AllJdbcAdmin.NAMES) {
                boolean date=name.equals("date_value")||name.equals("time_value")||name.equals("timestamp_value");
                columns.add(date?"CAST("+name+" AS CHAR) AS "+name:name);
            }
            String query="SELECT "+columns+" FROM bench_source ORDER BY id";
            try(ResultSet row=s.executeQuery(query)) {
                while(row.next()) {
                    if(row.getLong(1)!=++count)throw new IllegalStateException("Unexpected source ID");
                    Map<String,Object> values=new LinkedHashMap<>();
                    for(int i=1;i<=19;i++) {
                        Object value=null;
                        if(row.getObject(i)!=null) {
                            if(i<=8 && i!=5)value=row.getBigDecimal(i);
                            else if(i==16)value=Base64.getEncoder().encodeToString(row.getBytes(i));
                            else value=row.getString(i);
                        }
                        values.put(AllJdbcAdmin.NAMES[i-1],value);
                    }
                    out.write(gson.toJson(values));out.newLine();
                }
            }
            if(count!=1000000)throw new IllegalStateException("Expected exactly one million source rows");
            System.out.println("EXPECTED_JSON_EXPORTED rows="+count+" columns=19 decimal_dates_time_binary_declared_as_text=true");
        }
    }
}
