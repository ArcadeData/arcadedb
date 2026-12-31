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

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * valueType() and {@code IS ::} on the values ArcadeDB holds natively (issue #15011). valueType() answered the Java class name
 * (BIGDECIMAL, DATABASERID, IMMUTABLEEMBEDDEDDOCUMENT) and {@code IS ::} matched no type, although the operators read a DECIMAL
 * as a number, an EMBEDDED document as a map and a LINK as the node it points to.
 */
class ValueTypeNativeValuesIssue15011Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE T");
      database.command("sql", "CREATE VERTEX TYPE Gone");
      database.command("sql", "CREATE EDGE TYPE E");
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.command("sql", "CREATE PROPERTY T.dec DECIMAL");
      database.command("sql", "CREATE PROPERTY T.whole DECIMAL");
      for (final String link : new String[] { "toNode", "toEdge", "toDoc", "toGone" })
        database.command("sql", "CREATE PROPERTY T." + link + " LINK");
      database.command("sql", "INSERT INTO T SET name = 'a', dec = 1.5, whole = 2, emb = {'@type':'D','x':1}");
      database.command("sql", "INSERT INTO D SET x = 2");
      database.command("sql", "INSERT INTO Gone SET x = 3");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM T) TO (SELECT FROM T)");
      database.command("sql", "UPDATE T SET toNode = (SELECT FROM T LIMIT 1), "
          + "toEdge = (SELECT FROM E LIMIT 1), toDoc = (SELECT FROM D LIMIT 1), toGone = (SELECT FROM Gone LIMIT 1)");
      database.command("sql", "DELETE FROM Gone");
    });
  }

  /** A DECIMAL is computed as a double by every operator, so it is a FLOAT, an integral one included. */
  @Test
  void decimalPropertyIsFloat() {
    assertThat(row("MATCH (n:T) RETURN n.dec + 1 AS sum").<Object>getProperty("sum")).isEqualTo(2.5);
    assertFloat("MATCH (n:T) WITH n.dec AS v", Map.of());
    assertFloat("MATCH (n:T) WITH n.whole AS v", Map.of());
  }

  /** A number a double cannot hold exactly reaches the query as a BigDecimal or a BigInteger: a FLOAT too. */
  @Test
  void bigNumberParameterIsFloat() {
    assertFloat("WITH $p AS v", Map.of("p", new BigDecimal("5E-324")));
    assertFloat("WITH $p AS v", Map.of("p", new BigDecimal("0.1000000000000000000001")));
    assertFloat("WITH $p AS v", Map.of("p", new BigInteger("12345678901234567890")));
    assertThat(row("WITH $p AS v RETURN valueType([v]) AS t", Map.of("p", BigDecimal.ONE)).<String>getProperty("t"))
        .isEqualTo("LIST<FLOAT NOT NULL> NOT NULL");
  }

  /** An EMBEDDED document is read as a map by keys() and by property access: a MAP, as it is inside a list. */
  @Test
  void embeddedDocumentIsMap() {
    final Result result = row("MATCH (n:T) RETURN valueType(n.emb) AS t, n.emb IS :: MAP AS map, n.emb IS :: NODE AS node");
    assertThat(result.<String>getProperty("t")).isEqualTo("MAP NOT NULL");
    assertThat(result.<Boolean>getProperty("map")).isTrue();
    assertThat(result.<Boolean>getProperty("node")).isFalse();
  }

  /** A LINK is the record it points to, as property access and equality read it; a link to nothing is ANY. */
  @Test
  void linkIsTheTypeOfItsRecord() {
    final Result result = row("MATCH (n:T) RETURN valueType(n.toNode) AS node, n.toNode IS :: NODE AS isNode, "
        + "valueType(n.toEdge) AS edge, n.toEdge IS :: RELATIONSHIP AS isEdge, n.toEdge IS :: NODE AS edgeIsNode, "
        + "valueType(n.toDoc) AS doc, n.toDoc IS :: MAP AS isDoc, valueType(n.toGone) AS gone, n.toGone IS :: NODE AS goneIsNode");
    assertThat(result.<String>getProperty("node")).isEqualTo("NODE NOT NULL");
    assertThat(result.<Boolean>getProperty("isNode")).isTrue();
    assertThat(result.<String>getProperty("edge")).isEqualTo("RELATIONSHIP NOT NULL");
    assertThat(result.<Boolean>getProperty("isEdge")).isTrue();
    assertThat(result.<Boolean>getProperty("edgeIsNode")).isFalse();
    assertThat(result.<String>getProperty("doc")).isEqualTo("MAP NOT NULL");
    assertThat(result.<Boolean>getProperty("isDoc")).isTrue();
    assertThat(result.<String>getProperty("gone")).isEqualTo("ANY NOT NULL");
    assertThat(result.<Boolean>getProperty("goneIsNode")).isFalse();
  }

  /** A value of a class the language has no type for is ANY, never the name of the Java class. */
  @Test
  void otherJavaClassIsAny() {
    assertThat(row("RETURN valueType($p) AS t", Map.of("p", UUID.randomUUID())).<String>getProperty("t")).isEqualTo("ANY NOT NULL");
  }

  /** valueType() names the value a FLOAT, and IS :: agrees: FLOAT, not INTEGER, not MAP. */
  private void assertFloat(final String with, final Map<String, Object> params) {
    final Result result = row(with + " RETURN valueType(v) AS t, v IS :: FLOAT AS isFloat, v IS :: INTEGER AS isInteger, "
        + "v IS :: MAP AS isMap", params);
    assertThat(result.<String>getProperty("t")).isEqualTo("FLOAT NOT NULL");
    assertThat(result.<Boolean>getProperty("isFloat")).isTrue();
    assertThat(result.<Boolean>getProperty("isInteger")).isFalse();
    assertThat(result.<Boolean>getProperty("isMap")).isFalse();
  }

  private Result row(final String query) {
    return row(query, Map.of());
  }

  private Result row(final String query, final Map<String, Object> params) {
    try (final ResultSet resultSet = database.query("opencypher", query, params)) {
      final Result result = resultSet.next();
      assertThat(resultSet.hasNext()).isFalse();
      return result;
    }
  }
}
