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
package com.arcadedb.engine.timeseries;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14123: a statement over a TIMESERIES type that the caller's input refuses is a client error. Each of these answered HTTP 500
 * as a plain command failure, an unknown column type as a raw {@link NullPointerException}.
 */
class TimeSeriesClientErrorIssue14123Test extends TestHelper {

  @Test
  void statementsTheCallersInputRefusesAreClientErrorsWithTheirMessage() {
    database.command("sql", "CREATE TIMESERIES TYPE T1 TIMESTAMP ts FIELDS (a DOUBLE) TAGS (h STRING)").close();
    database.transaction(() -> database.command("sql", "INSERT INTO T1 SET ts = 1000, a = 1.5, h = 'x'").close());
    database.command("sql", "CREATE DOCUMENT TYPE D1").close();
    database.command("sql", "CREATE PROPERTY D1.k STRING").close();
    database.command("sql", "CREATE INDEX ON D1 (k) NOTUNIQUE").close();
    final String indexName = database.getSchema().getType("D1").getAllIndexes(false).iterator().next().getName();

    final String[][] refusals = {
        { "CREATE TIMESERIES TYPE T2 TIMESTAMP ts FIELDS (a BOGUS)", "Unknown type 'BOGUS' for the column 'a'" },
        { "CREATE TIMESERIES TYPE T3 TIMESTAMP ts FIELDS (a DOUBLE) TAGS (h BOGUS)", "Unknown type 'BOGUS' for the column 'h'" },
        { "CREATE TIMESERIES TYPE T4 TIMESTAMP ts FIELDS (a BOGUS)", "Supported types: BOOLEAN, BYTE, SHORT, INTEGER, LONG" },
        { "CREATE TIMESERIES TYPE T5 TIMESTAMP ts FIELDS (a DOUBLE CODEC BOGUS)", "unknown codec 'BOGUS'" },
        { "INSERT INTO T1 SET ts = 2000, a = 'not a number'", "Cannot convert a value of type String to the DOUBLE column 'a'" },
        { "INSERT INTO T1 SET a = 1", "Cannot convert to timestamp" },
        { "INSERT INTO T1 SET ts = null, a = 1", "Cannot convert to timestamp" },
        { "INSERT INTO T1 SET ts = 11, zz = 1", "not a declared column" },
        { "UPDATE T1 SET a = 5", "cannot be updated once written" },
        { "DELETE FROM T1 WHERE a > 5", "Cannot DELETE from the TIMESERIES type 'T1'" },
        { "DELETE FROM T1 LIMIT 5", "Cannot apply a LIMIT to a DELETE" },
        { "DELETE FROM T1 RETURN BEFORE", "Cannot apply a RETURN BEFORE" },
        { "DELETE FROM (SELECT FROM T1)", "not a record" },
        { "SELECT FROM T1 WHERE ts > 'x'", "Cannot parse timestamp: 'x'" },
        { "SELECT FROM T1 WHERE ts BETWEEN 1 AND 'x'", "Cannot parse timestamp: 'x'" },
        { "DELETE FROM INDEX:`" + indexName + "` WHERE key = 'x' LIMIT 1", "Cannot apply a LIMIT on a delete from index" },
        { "DELETE FROM INDEX:`" + indexName + "` RETURN BEFORE WHERE key = 'x'", "Cannot apply a RETURN BEFORE" } };

    for (final String[] refusal : refusals) {
      final Throwable error = catchThrowable(() -> database.transaction(() -> database.command("sql", refusal[0]).close()));

      assertThat(error).as(refusal[0]).isNotNull();
      assertThat(error).as(refusal[0]).hasMessageContaining(refusal[1]);
      assertThat(error).as(refusal[0]).isNotInstanceOf(NullPointerException.class);
      assertThat(ErrorCategory.of(error)).as(refusal[0]).isEqualTo(ErrorCategory.VALIDATION);
      // classified by the refusal itself, not by whatever its cause happens to be
      assertThat(CauseChain.find(error, InvalidArgumentException.class)).as(refusal[0]).isNotNull();
    }

    // none of them touched the samples or left a type behind
    assertThat(database.getSchema().existsType("T2")).isFalse();
    assertThat(database.getSchema().existsType("T3")).isFalse();
    assertThat(database.getSchema().existsType("T4")).isFalse();
    assertThat(database.getSchema().existsType("T5")).isFalse();
    assertThat(database.query("sql", "SELECT count(*) AS c FROM T1").next().<Long>getProperty("c")).isEqualTo(1L);
  }
}
