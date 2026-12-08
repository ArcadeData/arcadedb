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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.NumberUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Text written to a DECIMAL property is read within {@link NumberUtils#MAX_DECIMAL_SCALE} in either direction and
 * {@link NumberUtils#MAX_DECIMAL_TEXT_LENGTH} characters, whichever surface hands the text over: the Java API, a SQL literal, a SQL
 * parameter (what HTTP, Bolt, PostgreSQL and the remote client bind), a JSON document, and Cypher. Before the bound, {@code '1E-3000000'}
 * was stored as a dozen bytes and {@code d + 1} built a number of 3,000,001 digits (issue #14362).
 * <p>
 * The timeout is a hang detector only: the unbounded work grows faster than linearly with the scale.
 */
@Timeout(120)
class DecimalPropertyTextScaleBoundTest extends TestHelper {

  /** Just inside the bounds, in both directions: a scale of 2,000 and of -2,000. */
  private static final List<String> AT_THE_BOUND     = List.of("1E-" + NumberUtils.MAX_DECIMAL_SCALE, "1E+" + NumberUtils.MAX_DECIMAL_SCALE,
      "-1E-" + NumberUtils.MAX_DECIMAL_SCALE, "1E" + NumberUtils.MAX_DECIMAL_SCALE);
  /** One step past the bounds, in both directions, plus the text of the issue. */
  private static final List<String> BEYOND_THE_BOUND = List.of("1E-" + (NumberUtils.MAX_DECIMAL_SCALE + 1),
      "1E+" + (NumberUtils.MAX_DECIMAL_SCALE + 1), "-1E-" + (NumberUtils.MAX_DECIMAL_SCALE + 1), "1E-3000000");

  @BeforeEach
  void createType() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("Probe").createProperty("d", Type.DECIMAL);
      database.getSchema().createVertexType("ProbeVertex").createProperty("d", Type.DECIMAL);
    });
  }

  @Test
  void theReproductionOfTheIssueIsRefusedAtTheWrite() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Probe SET d = '1E-3000000'")))
        .hasRootCauseInstanceOf(NumberFormatException.class);
    assertThat(database.countType("Probe", false)).isZero();

    try (final ResultSet rs = database.query("sql", "SELECT d + 1 AS y FROM Probe")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void javaApiSet() {
    assertBoundary(text -> database.newDocument("Probe").set("d", text).save());
  }

  @Test
  void sqlInsertLiteral() {
    assertBoundary(text -> database.command("sql", "INSERT INTO Probe SET d = '" + text + "'"));
  }

  @Test
  void sqlInsertParameter() {
    assertBoundary(text -> database.command("sql", "INSERT INTO Probe SET d = :d", Map.of("d", text)));
  }

  @Test
  void sqlInsertContentJson() {
    assertBoundary(text -> database.command("sql", "INSERT INTO Probe CONTENT {\"d\": \"" + text + "\"}"));
  }

  @Test
  void sqlUpdateLiteral() {
    assertBoundary(text -> {
      final MutableDocument doc = database.newDocument("Probe").set("d", BigDecimal.ONE).save();
      database.command("sql", "UPDATE " + doc.getIdentity() + " SET d = '" + text + "'");
    });
  }

  @Test
  void cypherCreateParameter() {
    assertBoundary("ProbeVertex", text -> database.command("opencypher", "CREATE (:ProbeVertex {d: $d})", Map.of("d", text)));
  }

  @Test
  void cypherSetParameter() {
    assertBoundary("ProbeVertex", text -> {
      database.newVertex("ProbeVertex").set("d", BigDecimal.ONE).save();
      database.command("opencypher", "MATCH (p:ProbeVertex) SET p.d = $d", Map.of("d", text));
    });
  }

  @Test
  void textLengthIsBoundedEvenWhenTheScaleIsNot() {
    // leading zeros do not change the scale: the bound on the text is checked before any digit is parsed
    final String inBounds = "0.5";
    final String atLength = "0".repeat(NumberUtils.MAX_DECIMAL_TEXT_LENGTH - inBounds.length()) + inBounds;
    final String pastLength = "0" + atLength;
    assertThat(atLength).hasSize(NumberUtils.MAX_DECIMAL_TEXT_LENGTH);

    database.transaction(() -> database.command("sql", "INSERT INTO Probe SET d = :d", Map.of("d", atLength)));
    assertThat(stored()).isEqualByComparingTo("0.5");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Probe SET d = :d", Map.of("d", pastLength))))
        .as("%s characters", pastLength.length()).hasRootCauseInstanceOf(NumberFormatException.class);
    assertThat(database.countType("Probe", false)).isEqualTo(1);
  }

  @Test
  void aStoredDecimalBeyondTheBoundStaysReadableAndItsArithmeticIsRefused() {
    // a value that did not come from text (or that was stored before the bound): it is returned unchanged, and the operator is what
    // refuses to align it with a scale-0 operand
    final BigDecimal wide = new BigDecimal("1E-3000000");
    database.transaction(() -> database.newDocument("Probe").set("d", wide).save());

    assertThat(stored()).isEqualTo(wide);
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT d + 1 AS y FROM Probe")) {
        rs.next().getProperty("y");
      }
    }).isInstanceOf(ArithmeticErrorException.class);
  }

  private void assertBoundary(final Consumer<String> write) {
    assertBoundary("Probe", write);
  }

  /** Every text beyond the bound is refused and nothing is stored; every text at the bound is stored with the scale it was written with. */
  private void assertBoundary(final String typeName, final Consumer<String> write) {
    for (final String text : BEYOND_THE_BOUND)
      assertThatThrownBy(() -> database.transaction(() -> write.accept(text))).as(text).hasRootCauseInstanceOf(NumberFormatException.class);
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + typeName + " WHERE d <> 1")) {
      assertThat(rs.hasNext()).as("nothing beyond the bound is stored").isFalse();
    }

    for (final String text : AT_THE_BOUND) {
      database.transaction(() -> write.accept(text));
      final BigDecimal value = stored(typeName);
      assertThat(value).as(text).isEqualTo(new BigDecimal(text));
      assertThat(Math.abs(value.scale())).as(text).isEqualTo(NumberUtils.MAX_DECIMAL_SCALE);
      database.transaction(() -> database.command("sql", "DELETE FROM " + typeName));
    }
  }

  private BigDecimal stored() {
    return stored("Probe");
  }

  private BigDecimal stored(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT d FROM " + typeName)) {
      final Result row = rs.next();
      return row.getProperty("d");
    }
  }
}
