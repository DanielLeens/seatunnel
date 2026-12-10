--
-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.
--

USE bench_local;
CREATE TABLE digits (n TINYINT NOT NULL PRIMARY KEY);
INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
CREATE TABLE bench_source (id BIGINT PRIMARY KEY, small_value SMALLINT, int_value INT, big_value BIGINT, decimal_value DECIMAL(20,4), float_value FLOAT, double_value DOUBLE, boolean_value BOOLEAN, ascii_value VARCHAR(256), unicode_value VARCHAR(256), empty_value VARCHAR(32), nullable_value VARCHAR(256), date_value DATE, time_value TIME, timestamp_value DATETIME(3), binary_hex VARBINARY(32), clob_value TEXT, nclob_value TEXT, json_text TEXT) CHARACTER SET utf8mb4;
INSERT INTO bench_source SELECT n+1, MOD(n,30000), MOD(n*17,2000000), n*12345, (n-500000)/10000.0, MOD(n,10000)/10.0, MOD(n,100000)/100.0, MOD(n,2), CONCAT('row-',n), CONCAT('数据-',MOD(n,10000),'🌊'), '', IF(MOD(n,7)=0,NULL,CONCAT('nullable-',n)), DATE_ADD('2020-01-01', INTERVAL MOD(n,2000) DAY), SEC_TO_TIME(MOD(n,86400)), TIMESTAMPADD(MICROSECOND,MOD(n,1000)*1000,TIMESTAMPADD(SECOND,MOD(n,31536000),'2023-01-01 00:00:00')), UNHEX(LPAD(HEX(n),16,'0')), CONCAT('text-',n,'-abcdefghijk'), CONCAT('中文内容-',n), CONCAT('{"id":',n+1,',"flag":',IF(MOD(n,2)=0,'true','false'),'}') FROM (SELECT a.n+10*b.n+100*c.n+1000*d.n+10000*e.n+100000*f.n n FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e CROSS JOIN digits f) rows_generated;
SELECT COUNT(*), MIN(id), MAX(id) FROM bench_source;
