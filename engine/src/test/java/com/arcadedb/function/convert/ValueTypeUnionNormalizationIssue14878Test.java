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
package com.arcadedb.function.convert;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * valueType() of a list of lists normalizes the union of the element types the way Neo4j does (issue #14878): a member
 * that another member encapsulates is absorbed, and the members kept are ordered as Neo4j orders them. Every expected
 * value is the one Neo4j 5.26 answers.
 */
class ValueTypeUnionNormalizationIssue14878Test {
  private Database database;

  @BeforeEach
  void setUp(final TestInfo testInfo) {
    final DatabaseFactory factory = new DatabaseFactory(
        "./target/databases/testIssue14878-" + testInfo.getTestMethod().get().getName());
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  /** The type of an empty list, LIST&lt;NOTHING&gt;, is absorbed by any other list type. */
  @Test
  void theTypeOfAnEmptyListIsAbsorbedByAnotherList() {
    assertThat(valueType("[[1, 2], []]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[], [1, 2]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[null], []]")).isEqualTo("LIST<LIST<NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[{a: 1}], []]")).isEqualTo("LIST<LIST<MAP NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1], [1.5], []]")).isEqualTo("LIST<LIST<INTEGER NOT NULL> NOT NULL | LIST<FLOAT NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1], [], null]")).isEqualTo("LIST<LIST<INTEGER NOT NULL>> NOT NULL");
    // at any depth
    assertThat(valueType("[[[1]], []]")).isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[1]], [[]]]")).isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[]], []]")).isEqualTo("LIST<LIST<LIST<NOTHING> NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[[1]]], [[[]]]]")).isEqualTo("LIST<LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL> NOT NULL");
  }

  /** A list with a NOT NULL element type is absorbed by the same list with a nullable one, and so is a list of nulls. */
  @Test
  void aListOfNotNullElementsIsAbsorbedByAListOfNullableOnes() {
    assertThat(valueType("[[1], [1, null]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[1, null], [1]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[1], [1, null], [null]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[null], [1, null]]")).isEqualTo("LIST<LIST<INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[1], [1, null], null]")).isEqualTo("LIST<LIST<INTEGER>> NOT NULL");
    assertThat(valueType("[[{a: 1}], [{b: 1}, null]]")).isEqualTo("LIST<LIST<MAP> NOT NULL> NOT NULL");
  }

  /** A list whose element types are a subset of the ones of another list is absorbed by it. */
  @Test
  void aListOfFewerElementTypesIsAbsorbedByAListOfMore() {
    assertThat(valueType("[[1, 'a'], [1]]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1, 'a'], [1], ['a']]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1, 'a', null], [1]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[null], [1, 'a', null]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[1, null], [1, 'a', null]]")).isEqualTo("LIST<LIST<STRING | INTEGER> NOT NULL> NOT NULL");
    assertThat(valueType("[[1], [1, 'a'], null]")).isEqualTo("LIST<LIST<STRING NOT NULL | INTEGER NOT NULL>> NOT NULL");
  }

  /** The controls: neither member encapsulates the other, so both stay. */
  @Test
  void membersThatDoNotEncapsulateEachOtherStay() {
    assertThat(valueType("[[1], [null]]")).isEqualTo("LIST<LIST<NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1], [null], []]")).isEqualTo("LIST<LIST<NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[1]], [null]]")).isEqualTo("LIST<LIST<NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    // a list of lists is compared with the whole other list, not with its element type: Neo4j keeps both here
    assertThat(valueType("[[[1]], [[1, null]]]"))
        .isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER> NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[1]], [[1], null]]"))
        .isEqualTo("LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL>> NOT NULL> NOT NULL");
    // and drops one here, LIST<LIST<INTEGER>> against LIST<INTEGER | MAP>
    assertThat(valueType("[[[2]], [point({x: 1, y: 2})], [2, {a: 1}]]"))
        .isEqualTo("LIST<LIST<POINT NOT NULL> NOT NULL | LIST<INTEGER NOT NULL | MAP NOT NULL> NOT NULL> NOT NULL");
    // NOTHING is absorbed only by another list, not by a type of another kind
    assertThat(valueType("[[1, []]]")).isEqualTo("LIST<LIST<INTEGER NOT NULL | LIST<NOTHING> NOT NULL> NOT NULL> NOT NULL");
  }

  /** A list of one element type comes before a list of a union of them, whatever the types. */
  @Test
  void aListOfOneTypeComesBeforeAListOfAUnion() {
    assertThat(valueType("[[1, 'a'], [1, null]]"))
        .isEqualTo("LIST<LIST<INTEGER> NOT NULL | LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1, 'a'], [1.5, null]]"))
        .isEqualTo("LIST<LIST<FLOAT> NOT NULL | LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[1, 1.5], [1, null]]"))
        .isEqualTo("LIST<LIST<INTEGER> NOT NULL | LIST<INTEGER NOT NULL | FLOAT NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[1]], [[1, 'a']]]")).isEqualTo(
        "LIST<LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL | LIST<LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[[[1]], [['a']], [[1], ['a']]]")).isEqualTo(
        "LIST<LIST<LIST<STRING NOT NULL> NOT NULL> NOT NULL | LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL"
            + " | LIST<LIST<STRING NOT NULL> NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL> NOT NULL");
    assertThat(valueType("[date('2020-01-01'), [], 1, [2]]")).isEqualTo("LIST<INTEGER NOT NULL | DATE NOT NULL | LIST<INTEGER NOT NULL> NOT NULL> NOT NULL");
  }

  private String valueType(final String expression) {
    final ResultSet rs = database.query("cypher", "RETURN valueType(" + expression + ") AS v");
    assertThat(rs.hasNext()).as("no row for: %s", expression).isTrue();
    return (String) rs.next().getProperty("v");
  }
}
