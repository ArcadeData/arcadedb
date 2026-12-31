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
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied, see the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code CASE <expression> WHEN <value> THEN ...} compared the operand and the value with {@code Object.equals()}, so a LONG, a
 * DOUBLE or a DECIMAL property never matched the INTEGER literal of the same value ({@code CASE n WHEN 1} missed n = 1L although
 * {@code CASE WHEN n = 1} and {@code WHERE n = 1} match it), and a NULL operand matched {@code WHEN null} although {@code = null} is
 * never true and the reference says NULL comparisons return NULL, which is treated as false.
 */
class SQLSimpleCaseEqualityTest extends TestHelper {

  @BeforeEach
  void load() {
    final DocumentType t = database.getSchema().createDocumentType("T");
    t.createProperty("id", Type.INTEGER);
    t.createProperty("a", Type.INTEGER);
    t.createProperty("n", Type.LONG);
    t.createProperty("d", Type.DOUBLE);
    t.createProperty("p", Type.DECIMAL);
    t.createProperty("s", Type.STRING);
    database.transaction(() -> {
      database.newDocument("T").set("id", 0).set("a", 1).set("n", 1L).set("d", 1.0).set("p", new BigDecimal("1.00")).set("s", "x").save();
      database.newDocument("T").set("id", 1).set("a", 2).set("n", 2L).set("d", 2.5).set("p", new BigDecimal("2")).set("s", "").save();
      database.newDocument("T").set("id", 2).save();
      database.newDocument("T").set("id", 3).set("a", 3).set("n", 3L).set("d", 3.0).set("p", new BigDecimal("3.0")).set("s", "y").save();
    });
  }

  private List<Object> column(final String sql) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.<Object>getProperty("c"));
      }
    }
    return out;
  }

  private List<Object> simple(final String operand, final String value) {
    return column("select (case " + operand + " when " + value + " then 'hit' else 'miss' end) as c from T order by id");
  }

  private List<Object> searched(final String operand, final String value) {
    return column("select (case when " + operand + " = " + value + " then 'hit' else 'miss' end) as c from T order by id");
  }

  @Test
  void aLongPropertyMatchesTheIntegerLiteral() {
    assertThat(simple("n", "1")).containsExactly("hit", "miss", "miss", "miss");
    assertThat(simple("n", "3")).containsExactly("miss", "miss", "miss", "hit");
  }

  @Test
  void aDoublePropertyMatchesTheIntegerLiteral() {
    assertThat(simple("d", "1")).containsExactly("hit", "miss", "miss", "miss");
    assertThat(simple("d", "3")).containsExactly("miss", "miss", "miss", "hit");
    assertThat(simple("d", "2.5")).containsExactly("miss", "hit", "miss", "miss");
  }

  @Test
  void aDecimalPropertyMatchesTheIntegerLiteralWhateverItsScale() {
    assertThat(simple("p", "1")).containsExactly("hit", "miss", "miss", "miss");
    assertThat(simple("p", "2")).containsExactly("miss", "hit", "miss", "miss");
    assertThat(simple("p", "3")).containsExactly("miss", "miss", "miss", "hit");
  }

  @Test
  void anIntegerPropertyMatchesTheFloatingLiteralAndTheOtherNumericColumns() {
    assertThat(simple("a", "1.0")).containsExactly("hit", "miss", "miss", "miss");
    assertThat(simple("a", "n")).containsExactly("hit", "hit", "miss", "hit");
    assertThat(simple("a", "d")).containsExactly("hit", "miss", "miss", "hit");
  }

  @Test
  void theSimpleFormAnswersWhatTheSearchedFormAnswers() {
    for (final String operand : new String[] { "a", "n", "d", "p" })
      for (final String value : new String[] { "1", "1.0", "2", "3", "2.5", "null", "a", "n", "d", "p" })
        assertThat(simple(operand, value)).as("CASE %s WHEN %s", operand, value).isEqualTo(searched(operand, value));
    for (final String value : new String[] { "'x'", "''", "'y'", "null", "s" })
      assertThat(simple("s", value)).as("CASE s WHEN %s", value).isEqualTo(searched("s", value));
  }

  @Test
  void aNullOperandMatchesNothing() {
    assertThat(simple("s", "null")).containsExactly("miss", "miss", "miss", "miss");
    assertThat(simple("a", "null")).containsExactly("miss", "miss", "miss", "miss");
    assertThat(simple("null", "null")).containsExactly("miss", "miss", "miss", "miss");
    assertThat(column("select (case null when null then 'hit' end) as c from T order by id")).containsOnlyNulls();
  }

  @Test
  void aNullOperandFallsToTheLaterWhenAndTheElse() {
    assertThat(column("select (case a when null then 'null' when 1 then 'one' else 'other' end) as c from T order by id"))
        .containsExactly("one", "other", "other", "other");
  }

  @Test
  void stringsAndTheFirstMatchStillBehaveAsBefore() {
    assertThat(column("select (case s when 'x' then 1 when 'x' then 2 when '' then 3 else 4 end) as c from T order by id"))
        .containsExactly(1, 3, 4, 4);
  }
}
