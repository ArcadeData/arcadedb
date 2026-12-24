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
package com.arcadedb.query.sql.method.conversion;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SQLMethod;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;



import static org.assertj.core.api.Assertions.assertThat;

class SQLMethodAsStringTest {

  private SQLMethod method;

  @BeforeEach
  void setUp() {
    method = new SQLMethodAsString();
  }

  @Test
  void nulIsReturnedAsNull() {
    final Object result = method.execute(null, null, null, null);
    assertThat(result).isNull();
  }

  @Test
  void stringIsReturnedAsString() {
    final Object result = method.execute("a string", null, null, null);
    assertThat(result).isEqualTo("a string");
  }

  @Test
  void numberIsReturnedAsString() {
    Object result = method.execute(100, null, null, null);
    assertThat(result).isEqualTo("100");

    result = method.execute(100.0, null, null, null);
    assertThat(result).isEqualTo("100.0");
  }

  @Test
  void nonNumericArrayIsRenderedAsItsElementsNotAsTheJvmIdentity() {
    // Issue #7027: "[Ljava.lang.String;@7a8fa663" used to reach the client as data
    assertThat(method.execute(new String[] { "a", "b" }, null, null, null)).isEqualTo("[a, b]");
    assertThat(method.execute(new Object[] { "a", 1, null }, null, null, null)).isEqualTo("[a, 1, null]");
  }

  /**
   * Issue #12834: {@code asString()} on a list of numbers rendered it through the float vector formatter, so a list of integers,
   * longs or doubles came back as different numbers ({@code [1234567890123456].asString()} answered {@code [1.234568E15]}).
   */
  @Nested
  class NumberList extends TestHelper {
    // Regression: #12834
    @Test
    void aListOfLongsKeepsEveryDigit() {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.command("sql", "CREATE PROPERTY D.ids LIST OF LONG");
      database.transaction(() -> database.command("sql", "INSERT INTO D SET ids = [1234567890123456, 9007199254740993]"));

      assertThat(value("SELECT ids.asString() AS v FROM D")).isEqualTo("[1234567890123456, 9007199254740993]");
    }

    // Regression: #12834
    @Test
    void literalListsKeepTheirElementTypes() {
      assertThat(value("SELECT [16777217, 2].asString() AS v")).isEqualTo("[16777217, 2]");
      assertThat(value("SELECT [1, 2].asString() AS v")).isEqualTo("[1, 2]");
      assertThat(value("SELECT [0.1234567890123, 2.5].asString() AS v")).isEqualTo("[0.1234567890123, 2.5]");
      assertThat(value("SELECT [1, null].asString() AS v")).isEqualTo("[1, null]");
    }

    // Regression: #12834
    @Test
    void aStoredPrimitiveArrayOfLongsKeepsEveryDigit() {
      database.command("sql", "CREATE DOCUMENT TYPE E");
      database.command("sql", "CREATE PROPERTY E.ids ARRAY_OF_LONGS");
      database.transaction(() -> database.command("sql", "INSERT INTO E SET ids = [1234567890123456, 2]"));

      assertThat(value("SELECT ids.asString() AS v FROM E")).isEqualTo("[1234567890123456, 2]");
    }

    // Regression: #12834
    @Test
    void aStoredPrimitiveArrayOfDoublesKeepsEveryDigit() {
      database.command("sql", "CREATE DOCUMENT TYPE G");
      database.command("sql", "CREATE PROPERTY G.d ARRAY_OF_DOUBLES");
      database.transaction(() -> database.command("sql", "INSERT INTO G SET d = [0.1234567890123, 2.5]"));

      assertThat(value("SELECT d.asString() AS v FROM G")).isEqualTo("[0.1234567890123, 2.5]");
    }

    // Regression: #12834
    /** A list of Floats without a format renders its natural form, which is the text the COMPACT vector layout gives. */
    @Test
    void aStoredListOfFloatsRendersLikeTheCompactVectorLayout() {
      database.command("sql", "CREATE DOCUMENT TYPE F");
      database.command("sql", "CREATE PROPERTY F.l LIST OF FLOAT");
      database.transaction(() -> database.command("sql", "INSERT INTO F SET l = [0.5, 0.1, 3.0]"));

      assertThat(value("SELECT l.asString() AS v FROM F")).isEqualTo(value("SELECT l.asString('COMPACT') AS v FROM F"));
      assertThat(value("SELECT l.asString() AS v FROM F")).isEqualTo("[0.5, 0.1, 3.0]");
    }

    // Regression: #12834
    /** The vector use of the method is unchanged: floats, and any list with an explicit vector format. */
    @Test
    void vectorsAreStillFormatted() {
      database.command("sql", "CREATE DOCUMENT TYPE Emb");
      database.command("sql", "CREATE PROPERTY Emb.v ARRAY_OF_FLOATS");
      database.transaction(() -> database.command("sql", "INSERT INTO Emb SET v = [0.5, 0.25, 0.75]"));

      assertThat(value("SELECT v.asString() AS v FROM Emb")).isEqualTo("[0.5, 0.25, 0.75]");
      assertThat(value("SELECT v.asString('MATLAB') AS v FROM Emb")).isEqualTo("[0.5 0.25 0.75]");
      assertThat(value("SELECT [1.0, 2.0, 3.0].asString() AS v")).isEqualTo("[1.0, 2.0, 3.0]");
      assertThat(value("SELECT [1.0, 2.0, 3.0].asString('MATLAB') AS v")).isEqualTo("[1.0 2.0 3.0]");
      assertThat(value("SELECT [1, 2, 3].asString('NUMPY') AS v")).isEqualTo("1.0, 2.0, 3.0");
    }

    private Object value(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.next().getProperty("v");
      }
    }
  }
}
