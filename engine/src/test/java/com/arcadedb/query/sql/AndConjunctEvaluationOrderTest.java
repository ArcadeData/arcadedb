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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The conjuncts of a SQL {@code AND} that only compare plain property reads for equality, or test them for null, are evaluated
 * before the others, whatever order the statement wrote them in (issue #13962): {@code costly(x) AND kind = 'keep'} no longer
 * pays the costly test for every row the equality rejects. Only conjuncts that are free of side effects and cannot throw move,
 * and the others keep the order they were written in, so a guard such as {@code x.toUpperCase() = 'A' AND risky(x)} still
 * guards.
 */
class AndConjunctEvaluationOrderTest extends TestHelper {
  private static final String PROBE   = "conjunctProbe";
  private static final String FRAGILE = "conjunctFragile";

  private final List<Object> probed = new ArrayList<>();

  @BeforeEach
  void createRowsAndFunctions() {
    database.getSchema().createDocumentType("Conj");
    database.getSchema().createDocumentType("ConjEmbedded");
    database.transaction(() -> {
      for (int i = 0; i < 10; i++) {
        final boolean keep = i % 5 == 0;
        final MutableDocument doc = database.newDocument("Conj").set("name", "n" + i).set("kind", keep ? "keep" : "drop");
        if (keep)
          doc.set("m", 1).set("m2", 5).set("flag", true);
        else {
          // an embedded document on the rows to drop, which has no order: "<" between two of them is refused
          doc.newEmbeddedDocument("ConjEmbedded", "m").set("a", i);
          doc.newEmbeddedDocument("ConjEmbedded", "m2").set("a", 0);
        }
        doc.save();
      }
    });

    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    // records every value it is called with and answers true
    sql.getFunctionFactory().register(new SQLFunctionAbstract(PROBE) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        probed.add(params[0]);
        return true;
      }

      @Override
      public String getSyntax() {
        return PROBE + "(<value>)";
      }
    });
    // true for 'keep', and throws for anything else: it stands for a test that is only safe on the rows a guard lets through
    sql.getFunctionFactory().register(new SQLFunctionAbstract(FRAGILE) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        if (!"keep".equals(params[0]))
          throw new IllegalStateException("reached a row the guard rejects: " + params[0]);
        return true;
      }

      @Override
      public String getSyntax() {
        return FRAGILE + "(<value>)";
      }
    });
  }

  @AfterEach
  void unregisterFunctions() {
    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    sql.getFunctionFactory().unregister(PROBE);
    sql.getFunctionFactory().unregister(FRAGILE);
  }

  @Test
  void anEqualityWrittenAfterAFunctionIsEvaluatedFirst() {
    assertThat(names("SELECT FROM Conj WHERE " + PROBE + "(name) = true AND kind = 'keep'")).containsExactlyInAnyOrder("n0", "n5");
    assertThat(probed).containsExactlyInAnyOrder("n0", "n5");
  }

  @Test
  void aParameterIsAsCheapAsALiteral() {
    assertThat(names("SELECT FROM Conj WHERE " + PROBE + "(name) = true AND kind = ?", "keep")).containsExactlyInAnyOrder("n0", "n5");
    assertThat(probed).containsExactlyInAnyOrder("n0", "n5");
  }

  @ParameterizedTest
  @ValueSource(strings = { "kind = 'keep'", "kind == 'keep'", "kind <> 'drop'", "kind != 'drop'", "'keep' = kind", "kind <=> 'keep'",
      "flag IS NOT NULL", "flag IS DEFINED", "NOT (flag IS NULL)", "NOT (flag IS NOT DEFINED)", "NOT (kind = 'drop')",
      "(kind = 'keep' OR name = 'none')", "(kind = 'keep' AND name <> 'none')", "@type = 'Conj' AND kind = 'keep'" })
  void everyCheapShapeIsEvaluatedFirst(final String cheap) {
    assertThat(names("SELECT FROM Conj WHERE " + FRAGILE + "(kind) = true AND " + cheap)).containsExactlyInAnyOrder("n0", "n5");
  }

  @Test
  void aConjunctThatIsNotCheapKeepsItsWrittenOrder() {
    // the method call guards the fragile test: neither moves, so the fragile test only sees the rows the guard lets through
    assertThat(names("SELECT FROM Conj WHERE kind.toUpperCase() = 'KEEP' AND " + FRAGILE + "(kind) = true")).containsExactlyInAnyOrder(
        "n0", "n5");
    // the cheap equality moves ahead of both, the other two keep their order
    assertThat(names("SELECT FROM Conj WHERE " + PROBE + "(name) = true AND kind.toUpperCase() = 'KEEP' AND " + FRAGILE
        + "(kind) = true AND name <> 'n5'")).containsExactly("n0");
    assertThat(probed).containsExactlyInAnyOrder("n0", "n1", "n2", "n3", "n4", "n6", "n7", "n8", "n9");
  }

  @Test
  void anOrderingComparisonIsNotMovedAheadOfItsGuard() {
    // "<" between two maps has no answer: it is refused on the rows to drop
    assertThatThrownBy(() -> names("SELECT FROM Conj WHERE m < m2")).isInstanceOf(CommandExecutionException.class);
    // so it cannot move ahead of the guard written before it
    assertThat(names("SELECT FROM Conj WHERE kind.toUpperCase() = 'KEEP' AND m < m2")).containsExactlyInAnyOrder("n0", "n5");
  }

  @Test
  void anUnknownConjunctDoesNotStopTheEvaluation() {
    // the cheap "absent = 1" is UNKNOWN on every row and evaluated first: the false the probe answers still decides the AND
    assertThat(names("SELECT FROM Conj WHERE NOT (" + PROBE + "(name) = false AND absent = 1)")).hasSize(10);
    assertThat(names("SELECT FROM Conj WHERE NOT (" + PROBE + "(name) = true AND absent = 1)")).isEmpty();
  }

  @Test
  void theMatchWhereEvaluatesTheCheapConjunctFirst() {
    try (final ResultSet result = database.query("sql",
        "MATCH {type: Conj, as: c, where: (" + PROBE + "(name) = true AND kind = 'keep')} RETURN c.name AS name")) {
      final List<Object> names = new ArrayList<>();
      while (result.hasNext())
        names.add(result.next().getProperty("name"));
      assertThat(names).containsExactlyInAnyOrder("n0", "n5");
    }
    assertThat(probed).containsExactlyInAnyOrder("n0", "n5");
  }

  @Test
  void theUpdateWhereEvaluatesTheCheapConjunctFirst() {
    database.transaction(() -> {
      try (final ResultSet result = database.command("sql",
          "UPDATE Conj SET touched = true WHERE " + FRAGILE + "(kind) = true AND kind = 'keep'")) {
        assertThat(result.next().<Long>getProperty("count")).isEqualTo(2L);
      }
    });
    assertThat(names("SELECT FROM Conj WHERE touched = true")).containsExactlyInAnyOrder("n0", "n5");
  }

  private List<Object> names(final String query, final Object... parameters) {
    final List<Object> names = new ArrayList<>();
    try (final ResultSet result = database.query("sql", query, parameters)) {
      while (result.hasNext())
        names.add(result.next().getProperty("name"));
    }
    return names;
  }
}
