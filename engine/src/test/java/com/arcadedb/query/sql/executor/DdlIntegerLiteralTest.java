/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.schema.LocalTimeSeriesType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The lexer's INTEGER_LITERAL accepts a hexadecimal literal (0x10) and an L suffix, which every expression reads; the clauses that take
 * a count or an id (BUCKETS, PAGESIZE, bucket:N, COMMIT RETRY ...) are decimal only (Issue12082SqlOctalLiteralTest pins it) but called
 * Integer.parseInt on the text: a NumberFormatException reported as "Error parsing SQL: For input string: "0x10"". A value beyond int
 * ended the same way. Both are parse errors that name the literal and what the clause takes.
 */
class DdlIntegerLiteralTest extends TestHelper {

  @Test
  void aHexadecimalOrSuffixedClauseValueIsRefusedWithAMessageThatSaysWhy() {
    for (final String sql : new String[] { "CREATE VERTEX TYPE H1 BUCKETS 0x2", "CREATE DOCUMENT TYPE H2 BUCKETS 2L", "SELECT FROM bucket:0x5", "COMMIT RETRY 0x2",
        "CREATE DOCUMENT TYPE H3 PAGESIZE 0X20000", "DROP BUCKET 0x10" })
      assertThatThrownBy(() -> database.command("sql", sql).close()).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("decimal number").hasMessageNotContaining("For input string");
    assertThat(database.getSchema().existsType("H1")).isFalse();
  }

  @Test
  void aValueBeyondIntIsAParsingErrorThatNamesTheLiteral() {
    assertThatThrownBy(() -> database.command("sql", "CREATE VERTEX TYPE H4 BUCKETS 4294967296").close()).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("out of range").hasMessageContaining("4294967296").hasMessageNotContaining("For input string");
    assertThatThrownBy(() -> database.command("sql", "CREATE DOCUMENT TYPE H5 PAGESIZE 99999999999999999999").close()).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("out of range").hasMessageNotContaining("For input string");
  }

  /**
   * One statement per clause family that reads the text of an INTEGER_LITERAL token: none of them may answer the
   * NumberFormatException message, whichever statement the clause belongs to.
   */
  @Test
  void everyClauseFamilyRefusesAHexadecimalOrSuffixedValueWithTheSameMessage() {
    for (final String sql : new String[] {
        // CREATE EDGE ... RETRY n WAIT ms: the builder wraps the error, the message has to survive the wrapping
        "CREATE EDGE E FROM #1:0 TO #2:0 RETRY 0x2",
        "CREATE EDGE E FROM #1:0 TO #2:0 RETRY 2 WAIT 5L",
        // materialized views
        "CREATE MATERIALIZED VIEW MV1 AS SELECT FROM V REFRESH EVERY 0x2 SECOND",
        "ALTER MATERIALIZED VIEW MV1 REFRESH EVERY 2L MINUTE",
        "CREATE MATERIALIZED VIEW MV2 AS SELECT FROM V BUCKETS 0x2",
        "CREATE MATERIALIZED VIEW MV3 AS SELECT FROM V PAGESIZE 65536L",
        // bucket ids
        "TRUNCATE BUCKET 0x10",
        "CHECK DATABASE BUCKET 0x1",
        "MOVE VERTEX #1:0 TO bucket:0x2",
        "INSERT INTO bucket:0x2 SET a = 1",
        "CREATE EDGE TYPE H7 BUCKETS 0x2",
        // time series intervals
        "CREATE TIMESERIES TYPE T1 TIMESTAMP ts FIELDS (value DOUBLE) RETENTION 0x10 DAYS",
        "CREATE TIMESERIES TYPE T2 TIMESTAMP ts FIELDS (value DOUBLE) COMPACTION_INTERVAL 1L HOURS",
        "ALTER TIMESERIES TYPE T3 ADD DOWNSAMPLING POLICY AFTER 0x7 DAYS GRANULARITY 1 HOURS",
        "ALTER TIMESERIES TYPE T3 ADD DOWNSAMPLING POLICY AFTER 7 DAYS GRANULARITY 0x1 HOURS",
        "ALTER TIMESERIES TYPE T3 ADD DOWNSAMPLING POLICY AFTER 1 HOURS GRANULARITY 1 DAYS OFFSET -8L HOURS" })
      assertThat(catchThrowable(() -> database.command("sql", sql).close())).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("decimal number").hasMessageNotContaining("For input string");
    for (final String type : new String[] { "H7", "T1", "T2", "MV1", "MV2", "MV3" })
      assertThat(database.getSchema().existsType(type)).as(type).isFalse();
  }

  @Test
  void anIntervalBeyondLongIsAParsingErrorThatNamesTheLiteral() {
    for (final String sql : new String[] {
        "CREATE TIMESERIES TYPE T4 TIMESTAMP ts FIELDS (value DOUBLE) RETENTION 99999999999999999999 DAYS",
        "CREATE TIMESERIES TYPE T5 TIMESTAMP ts FIELDS (value DOUBLE) COMPACTION_INTERVAL 99999999999999999999 HOURS",
        "ALTER TIMESERIES TYPE T6 ADD DOWNSAMPLING POLICY AFTER 99999999999999999999 DAYS GRANULARITY 1 HOURS",
        "CREATE EDGE E FROM #1:0 TO #2:0 RETRY 2 WAIT 99999999999999999999" })
      assertThat(catchThrowable(() -> database.command("sql", sql).close())).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("out of range").hasMessageContaining("99999999999999999999").hasMessageNotContaining("For input string");
  }

  @Test
  void aDecimalIntervalIsUnchanged() {
    database.command("sql", "CREATE TIMESERIES TYPE T7 TIMESTAMP ts FIELDS (value DOUBLE) RETENTION 010 DAYS COMPACTION_INTERVAL 02 HOURS").close();
    assertThat(database.getSchema().existsType("T7")).isTrue();
    final LocalTimeSeriesType type = (LocalTimeSeriesType) database.getSchema().getType("T7");
    assertThat(type.getRetentionMs()).isEqualTo(10L * 86_400_000L);
    assertThat(type.getCompactionBucketIntervalMs()).isEqualTo(2L * 3_600_000L);
  }

  @Test
  void aDecimalClauseValueIsUnchanged() {
    database.command("sql", "CREATE VERTEX TYPE H6 BUCKETS 03").close();
    assertThat(database.getSchema().getType("H6").getBuckets(false)).hasSize(3);
  }
}
