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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Statement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code CONTAINSKEY} and {@code CONTAINSVALUE} on maps and embedded documents: the operand is coerced to the key as a BY KEY
 * index converts it, and {@code CONTAINSVALUE (condition)} is evaluated on every map value, as {@code CONTAINS (condition)}
 * does on every list item (a map or a record is the current record, any other value is {@code @this}).
 */
class MapContainsOperatorTest extends TestHelper {

  // Regression: #14957
  @Test
  void conditionIsEvaluatedOnEveryMapValue() {
    createRecords(false);
    assertConditionForms();
  }

  // Regression: #14957
  @Test
  void conditionIsEvaluatedOnEveryMapValueWithByValueIndex() {
    createRecords(true);
    assertConditionForms();
  }

  // Regression: #14957
  @Test
  void parenthesizedValueIsStillAValue() {
    createRecords(false);
    assertThat(ids("m CONTAINSVALUE ('x')")).containsExactly(1);
    assertThat(ids("m CONTAINSVALUE (true)")).containsExactly(3);
    assertThat(ids("m CONTAINSVALUE 'x'")).containsExactly(1);
  }

  // Regression: #14957
  /** A map value that is a link is the record it points to, the shape whose verdicts are remembered (issue #13963). */
  @Test
  void conditionReadsTheRecordAMapValueLinksTo() {
    database.command("sql", "CREATE DOCUMENT TYPE Target");
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.m MAP");
    database.transaction(() -> {
      final RID red = database.newDocument("Target").set("name", "red").save().getIdentity();
      final RID blue = database.newDocument("Target").set("name", "blue").save().getIdentity();
      database.newDocument("M").set("id", 1, "m", Map.of("a", red)).save();
      database.newDocument("M").set("id", 2, "m", Map.of("a", blue)).save();
      database.newDocument("M").set("id", 3, "m", Map.of("a", red, "b", blue)).save();
    });

    assertThat(ids("m CONTAINSVALUE (name = 'red')")).containsExactly(1, 3);
    assertThat(ids("m CONTAINSVALUE (name = 'blue')")).containsExactly(2, 3);
    assertThat(ids("m CONTAINSVALUE (name = 'green')")).isEmpty();
    assertThat(ids("NOT (m CONTAINSVALUE (name = 'red'))")).containsExactly(2);
    assertThat(idsFromSubquery("m CONTAINSVALUE (name = 'red')")).containsExactly(1, 3);
  }

  // Regression: #14957
  /** The text a statement prints (plans, the statement cache key, a forwarded command) parses back to the condition form. */
  @Test
  void conditionFormSurvivesPrintingAndParsingBack() {
    createRecords(false);
    final String sql = "SELECT id FROM M WHERE m CONTAINSVALUE (@this = 'x') ORDER BY id";
    final Statement statement = ((DatabaseInternal) database).getStatementCache().get(sql);
    final String printed = statement.toString();

    assertThat(printed).contains("CONTAINSVALUE (");
    assertThat(collect(database.query("sql", printed))).containsExactly(1);
    assertThat(collect(database.query("sql", statement.copy().toString()))).containsExactly(1);
  }

  @BeforeEach
  void createTypes() {
    database.command("sql", "CREATE DOCUMENT TYPE Indexed");
    database.command("sql", "CREATE PROPERTY Indexed.m MAP");
    database.command("sql", "CREATE INDEX ON Indexed (m BY KEY) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Scanned");
    database.command("sql", "CREATE PROPERTY Scanned.m MAP");
    database.command("sql", "CREATE DOCUMENT TYPE Holder");
    database.command("sql", "CREATE DOCUMENT TYPE Inner");
    database.command("sql", "CREATE PROPERTY Holder.e EMBEDDED");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Indexed SET m = {'1': 'x', 'k': 'y'}");
      database.command("sql", "INSERT INTO Scanned SET m = {'1': 'x', 'k': 'y'}");
      database.command("sql", "INSERT INTO Holder SET name = 'n', e = {'@type': 'Inner', 'a': 1}");
    });
  }

  // Regression: #14948
  @Test
  void indexAndScanAgreeOnANumberOperand() {
    assertThat(database.query("sql", "EXPLAIN SELECT FROM Indexed WHERE m CONTAINSKEY 1").getExecutionPlan().get().prettyPrint(0, 2))
        .contains("FETCH FROM INDEX");

    assertAgree(1, 1);
    assertAgree(1L, 1);
    assertAgree("1", 1);
    assertAgree("k", 1);
    assertAgree(2, 0);
    assertAgree("z", 0);
  }

  // Regression: #14948
  @Test
  void containsKeyAnswersAsKeysContains() {
    assertThat(count("SELECT FROM Scanned WHERE m CONTAINSKEY 1")).isEqualTo(1);
    assertThat(count("SELECT FROM Scanned WHERE m.keys() CONTAINS 1")).isEqualTo(1);
    assertThat(count("SELECT FROM Scanned WHERE m CONTAINSKEY 2")).isZero();
    assertThat(count("SELECT FROM Scanned WHERE m.keys() CONTAINS 2")).isZero();
  }

  // Regression: #14948
  @Test
  void embeddedDocumentIsReadAsTheMapOfItsProperties() {
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSKEY 'a'")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e.keys() CONTAINS 'a'")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSKEY 'b'")).isZero();

    assertThat(count("SELECT FROM Holder WHERE e CONTAINSVALUE 1")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e.values() CONTAINS 1")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSVALUE 2")).isZero();

    // a sub-query row hands the embedded document on as it is
    assertThat(count("SELECT FROM (SELECT e FROM Holder) WHERE e CONTAINSKEY 'a'")).isEqualTo(1);
    assertThat(count("SELECT FROM (SELECT e FROM Holder) WHERE e CONTAINSVALUE 1")).isEqualTo(1);
  }

  // Regression: #14948
  @Test
  void thisRecordIsReadAsTheMapOfItsProperties() {
    assertThat(count("SELECT FROM Holder WHERE @this CONTAINSKEY 'name'")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE @this.keys() CONTAINS 'name'")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE @this CONTAINSKEY 'missing'")).isZero();
    // the metadata is no property, as keys() does not list it
    assertThat(count("SELECT FROM Holder WHERE @this CONTAINSKEY '@type'")).isZero();
    assertThat(count("SELECT FROM Holder WHERE @this.keys() CONTAINS '@type'")).isZero();

    assertThat(count("SELECT FROM Holder WHERE @this CONTAINSVALUE 'n'")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE @this.values() CONTAINS 'n'")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE @this CONTAINSVALUE 'Holder'")).isZero();
  }

  // Regression: #14948
  @Test
  void numberOperandOnAnEmbeddedDocumentFindsThePropertyNamedByItsText() {
    database.transaction(() -> database.command("sql", "INSERT INTO Holder SET name = 'm', e = {'@type': 'Inner', '7': 1}"));
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSKEY 7")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e.keys() CONTAINS 7")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSKEY 8")).isZero();
  }

  private void assertConditionForms() {
    assertThat(ids("m CONTAINSVALUE (@this = 'x')")).containsExactly(1);
    assertThat(ids("m CONTAINSVALUE (@this LIKE 'x')")).containsExactly(1);
    assertThat(ids("m CONTAINSVALUE (@this = 'z')")).isEmpty();
    assertThat(ids("m CONTAINSVALUE (@this = true)")).containsExactly(3);
    assertThat(ids("m CONTAINSVALUE (n = 1)")).containsExactly(2);
    assertThat(ids("NOT (m CONTAINSVALUE (@this = 'x'))")).containsExactly(2, 3);
    // the Result overload: the map comes from a subquery projection
    assertThat(idsFromSubquery("m CONTAINSVALUE (@this = 'x')")).containsExactly(1);
    assertThat(idsFromSubquery("m CONTAINSVALUE (@this = 'z')")).isEmpty();
    assertThat(idsFromSubquery("m CONTAINSVALUE (n = 2)")).containsExactly(2);
  }

  private void createRecords(final boolean index) {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.m MAP");
    if (index)
      database.command("sql", "CREATE INDEX ON M (m BY VALUE) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO M SET id = 1, m = {'a':'x','b':'y'}");
      database.command("sql", "INSERT INTO M SET id = 2, m = {'a':{'n':1},'b':{'n':2}}");
      database.command("sql", "INSERT INTO M SET id = 3, m = {'a':true,'b':null}");
    });
  }

  private List<Integer> ids(final String condition) {
    return collect(database.query("sql", "SELECT id FROM M WHERE " + condition + " ORDER BY id"));
  }

  private List<Integer> idsFromSubquery(final String condition) {
    return collect(database.query("sql", "SELECT id FROM (SELECT id, m FROM M) WHERE " + condition + " ORDER BY id"));
  }

  private static List<Integer> collect(final ResultSet rs) {
    final List<Integer> ids = new ArrayList<>();
    while (rs.hasNext())
      ids.add(rs.next().<Integer>getProperty("id"));
    return ids;
  }

  private void assertAgree(final Object operand, final long expected) {
    assertThat(count("SELECT FROM Indexed WHERE m CONTAINSKEY ?", operand)).as("indexed, operand %s", operand).isEqualTo(expected);
    assertThat(count("SELECT FROM Scanned WHERE m CONTAINSKEY ?", operand)).as("scan, operand %s", operand).isEqualTo(expected);
  }

  private long count(final String sql, final Object... args) {
    return database.query("sql", sql, args).stream().count();
  }
}
