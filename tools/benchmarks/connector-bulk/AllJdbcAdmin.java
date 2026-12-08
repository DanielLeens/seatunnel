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
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.Base64;
import java.util.Locale;
import java.util.Properties;

final class AllJdbcAdmin {
    static final String[] NAMES="id small_value int_value big_value decimal_value float_value double_value boolean_value ascii_value unicode_value empty_value nullable_value date_value time_value timestamp_value binary_hex clob_value nclob_value json_text".split(" ");
    static Properties props(String path) throws Exception { Properties p=new Properties();try(Reader r=Files.newBufferedReader(Path.of(path))){p.load(r);}return p; }
    static Connection connect(Properties p) throws Exception {Class.forName(p.getProperty("driver", "com.mysql.cj.jdbc.Driver"));return DriverManager.getConnection(p.getProperty("url"),p.getProperty("user"),p.getProperty("password"));}
    static String columns(boolean upper){return upper?String.join(",",NAMES).toUpperCase(Locale.ROOT):String.join(",",NAMES);}
    static Object cell(ResultSet r,int i) throws Exception {
        Object v=r.getObject(i);if(v==null)return null;
        if(i==16){int t=r.getMetaData().getColumnType(i);if(t==Types.VARCHAR||t==Types.LONGVARCHAR)return r.getString(i);return Base64.getEncoder().encodeToString(r.getBytes(i));}
        if(i==13)return r.getDate(i).toLocalDate();
        if(i==14)return r.getTime(i).toLocalTime();
        if(i==15)return r.getTimestamp(i).toLocalDateTime();
        if(i<=8){if(v instanceof Boolean)return ((Boolean)v)?"1":"0";return new BigDecimal(r.getString(i)).stripTrailingZeros().toPlainString();}
        return r.getString(i);
    }
}
