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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14948: {@code CONTAINSKEY} tested its operand with {@code Map.containsKey()}, so {@code m CONTAINSKEY 1}
 * missed the STRING key {@code '1'} on a scan while the BY KEY index (which converts the operand to the key type) and
 * {@code m.keys() CONTAINS 1} found it. On an embedded document {@code CONTAINSKEY} and {@code CONTAINSVALUE} answered false where
 * {@code keys() CONTAINS} and {@code values() CONTAINS} answered true.
 */
class ContainsKeyCoercionIssue14948Test extends TestHelper {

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

  @Test
  void containsKeyAnswersAsKeysContains() {
    assertThat(count("SELECT FROM Scanned WHERE m CONTAINSKEY 1")).isEqualTo(1);
    assertThat(count("SELECT FROM Scanned WHERE m.keys() CONTAINS 1")).isEqualTo(1);
    assertThat(count("SELECT FROM Scanned WHERE m CONTAINSKEY 2")).isZero();
    assertThat(count("SELECT FROM Scanned WHERE m.keys() CONTAINS 2")).isZero();
  }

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

  @Test
  void numberOperandOnAnEmbeddedDocumentFindsThePropertyNamedByItsText() {
    database.transaction(() -> database.command("sql", "INSERT INTO Holder SET name = 'm', e = {'@type': 'Inner', '7': 1}"));
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSKEY 7")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e.keys() CONTAINS 7")).isEqualTo(1);
    assertThat(count("SELECT FROM Holder WHERE e CONTAINSKEY 8")).isZero();
  }

  private void assertAgree(final Object operand, final long expected) {
    assertThat(count("SELECT FROM Indexed WHERE m CONTAINSKEY ?", operand)).as("indexed, operand %s", operand).isEqualTo(expected);
    assertThat(count("SELECT FROM Scanned WHERE m CONTAINSKEY ?", operand)).as("scan, operand %s", operand).isEqualTo(expected);
  }

  private long count(final String sql, final Object... args) {
    return database.query("sql", sql, args).stream().count();
  }
}
