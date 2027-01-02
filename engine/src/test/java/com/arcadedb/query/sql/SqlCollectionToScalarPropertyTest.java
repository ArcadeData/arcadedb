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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ErrorCategory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14619: SQL writes of a map or a list to a property declared STRING (#14485) or LINK (#14486). {@code A} and {@code B} stand for
 * the RIDs of two records.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SqlCollectionToScalarPropertyTest extends TestHelper {
  private RID a;
  private RID b;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Target").close();
    database.command("sql", "CREATE DOCUMENT TYPE Emb").close();
    database.command("sql", "CREATE DOCUMENT TYPE TL").close();
    database.command("sql", "CREATE PROPERTY TL.p LINK").close();
    database.command("sql", "CREATE PROPERTY TL.s STRING").close();
    database.transaction(() -> {
      a = database.newDocument("Target").set("n", 1).save().getIdentity();
      b = database.newDocument("Target").set("n", 2).save().getIdentity();
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "INSERT INTO TL SET p = [A, B]", "INSERT INTO TL SET p = {'anyKey': A}", "INSERT INTO TL SET p = {'a': A, 'b': B}",
      "INSERT INTO TL SET p = {}", "INSERT INTO TL SET p = [{'anyKey': A}]", "INSERT INTO TL SET p = (SELECT FROM Target)",
      "INSERT INTO TL CONTENT {\"p\": {\"x\": \"A\"}}", "INSERT INTO TL CONTENT {\"p\": [\"A\", \"B\"]}", "INSERT INTO TL (p) VALUES ([A, B])",
      "INSERT INTO TL SET s = {'a': 'x', 'b': [1, 2]}", "INSERT INTO TL SET s = {}", "INSERT INTO TL SET s = [{'a': 1}]",
      "INSERT INTO TL SET s = {'@type': 'Emb', 'x': 1}", "INSERT INTO TL CONTENT {\"s\": {\"a\": \"x\"}}" })
  void aValueThePropertyCannotHoldIsAClientErrorAndStoresNothing(final String statement) {
    assertRefused(statement);
    assertThat(database.countType("TL", false)).isZero();
  }

  @Test
  void anUpdateIsRefusedAsAnInsert() {
    database.transaction(() -> database.command("sql", sql("INSERT INTO TL SET p = A, s = 'before'")).close());

    assertRefused("UPDATE TL SET p = [A, B]");
    assertRefused("UPDATE TL SET p = {'anyKey': B}");
    assertRefused("UPDATE TL SET s = {'z': 1}");

    database.transaction(() -> {
      final var row = database.query("sql", "SELECT p, s FROM TL").next();
      assertThat(row.<Identifiable>getProperty("p").getIdentity()).isEqualTo(a);
      assertThat(row.<String>getProperty("s")).isEqualTo("before");
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "INSERT INTO TL SET p = A", "INSERT INTO TL SET p = [A]", "INSERT INTO TL SET p = {'@rid': A}",
      "INSERT INTO TL CONTENT {\"p\": {\"@rid\": \"A\"}}", "INSERT INTO TL SET p = (SELECT FROM Target WHERE n = 1)",
      "INSERT INTO TL SET p = (SELECT @rid AS x FROM Target WHERE n = 1)" })
  void aValueThatNamesOneRecordIsStoredAsTheLink(final String statement) {
    database.transaction(
        () -> assertThat(database.command("sql", sql(statement)).next().<Identifiable>getProperty("p").getIdentity()).isEqualTo(a));
  }

  @Test
  void noRecordIsNullAndAListKeepsItsText() {
    database.transaction(() -> {
      assertThat(database.command("sql", "INSERT INTO TL SET p = (SELECT FROM Target WHERE n = 9)").next().<Object>getProperty("p")).isNull();
      assertThat(database.command("sql", "INSERT INTO TL SET s = ['x', 'y']").next().<Object>getProperty("s")).isEqualTo("[x, y]");
    });
  }

  private void assertRefused(final String statement) {
    final Throwable error = catchThrowable(() -> database.transaction(() -> database.command("sql", sql(statement)).close()));
    assertThat(error).as(statement).isInstanceOf(IllegalArgumentException.class);
    assertThat(ErrorCategory.of(error)).as(statement).isNotEqualTo(ErrorCategory.SERVER);
  }

  private String sql(final String statement) {
    return statement.replaceAll("\\bA\\b", a.toString()).replaceAll("\\bB\\b", b.toString());
  }
}
