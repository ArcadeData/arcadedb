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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The three-valued logic of the "does this row change the node" gate an ingest pipeline puts in front of its
 * {@code UNWIND $rows AS row MERGE ... FOREACH (_ IN CASE WHEN wrote THEN [1] ELSE [] END | SET ...)}: a null
 * comparison inside {@code any/all/none/single}, {@code coalesce} around a dynamic property read {@code n[k]}, and an
 * {@code OR} chain over missing properties and null row fields. Every expected value is the answer of Neo4j 5.26 on
 * the same nodes and rows, and each expression is checked as a value (RETURN) and as a filter (WHERE and WHERE NOT),
 * since a null must be dropped by both filters while the value path returns it.
 */
class CypherWriteGateNullLogicTest extends TestHelper {

  private static final String STALE     = "n.embedding IS NULL OR n.embedding_model IS NULL OR n.embedding_model <> row.model OR row.force = true";
  private static final String CHANGED   = "any(k IN keys(row.props) WHERE NOT coalesce(n[k] = row.props[k], false))";
  private static final String ANY_EQ    = "any(k IN keys(row.props) WHERE n[k] = row.props[k])";
  private static final String ALL_EQ    = "all(k IN keys(row.props) WHERE n[k] = row.props[k])";
  private static final String NONE_EQ   = "none(k IN keys(row.props) WHERE n[k] = row.props[k])";
  private static final String SINGLE_EQ = "single(k IN keys(row.props) WHERE n[k] = row.props[k])";
  private static final String WROTE     = "(" + STALE + ") OR (n.deleted IS NULL OR n.deleted <> false OR " + CHANGED + ")";

  @BeforeEach
  void createNodes() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Entity {normalized_name: 'a', name: 'a', score: 1, embedding: [0.1, 0.2], embedding_model: 'm1', deleted: false}), "
            + "(:Entity {normalized_name: 'b', name: 'b', score: 2.0, embedding_model: 'm2', deleted: true}), "
            + "(:Entity {normalized_name: 'c'})").close());
  }

  @Test
  void returnedValuesMatchNeo4j() {
    assertThat(values(STALE)).containsExactly(false, true, null, true, true, null, false);
    assertThat(values(CHANGED)).containsExactly(false, false, true, true, false, true, true);
    assertThat(values(ANY_EQ)).containsExactly(true, true, true, true, false, false, null);
    assertThat(values(ALL_EQ)).containsExactly(true, true, null, null, true, false, null);
    assertThat(values(NONE_EQ)).containsExactly(false, false, false, false, true, true, null);
    assertThat(values(SINGLE_EQ)).containsExactly(false, true, null, null, false, false, null);
    assertThat(values(WROTE)).containsExactly(false, true, true, true, true, true, true);
  }

  @Test
  void filtersDropTheNullRowsBothWays() {
    assertThat(filtered(STALE)).containsExactly(1, 3, 4);
    assertThat(filtered("NOT (" + STALE + ")")).containsExactly(0, 6);
    assertThat(filtered(CHANGED)).containsExactly(2, 3, 5, 6);
    assertThat(filtered("NOT " + CHANGED)).containsExactly(0, 1, 4);
    assertThat(filtered(ANY_EQ)).containsExactly(0, 1, 2, 3);
    assertThat(filtered("NOT " + ANY_EQ)).containsExactly(4, 5);
    assertThat(filtered(ALL_EQ)).containsExactly(0, 1, 4);
    assertThat(filtered("NOT " + ALL_EQ)).containsExactly(5);
    assertThat(filtered(NONE_EQ)).containsExactly(4, 5);
    assertThat(filtered("NOT " + NONE_EQ)).containsExactly(0, 1, 2, 3);
    assertThat(filtered(SINGLE_EQ)).containsExactly(1);
    assertThat(filtered("NOT " + SINGLE_EQ)).containsExactly(0, 4, 5);
    assertThat(filtered(WROTE)).containsExactly(1, 2, 3, 4, 5, 6);
    assertThat(filtered("NOT (" + WROTE + ")")).containsExactly(0);
  }

  private List<Object> values(final String expression) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND $rows AS row MATCH (n:Entity {normalized_name: row.norm}) RETURN row.i AS i, " + expression + " AS x ORDER BY i",
        Map.of("rows", rows()))) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("x"));
    }
    return values;
  }

  private List<Integer> filtered(final String predicate) {
    final List<Integer> indexes = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND $rows AS row MATCH (n:Entity {normalized_name: row.norm}) WITH n, row WHERE " + predicate + " RETURN row.i AS i ORDER BY i",
        Map.of("rows", rows()))) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        indexes.add(((Number) row.getProperty("i")).intValue());
      }
    }
    return indexes;
  }

  private static List<Map<String, Object>> rows() {
    return Arrays.asList(
        row(0, "a", "m1", false, props("name", "a", "score", 1.0)),
        row(1, "a", "m2", null, props("name", "a")),
        row(2, "a", "m1", null, props("name", null, "score", 1)),
        row(3, "b", "m2", false, props("score", 2, "missing", "x")),
        row(4, "c", null, true, props()),
        row(5, "a", null, null, props("score", 1.5)),
        row(6, "a", "m1", false, props("name", null)));
  }

  private static Map<String, Object> row(final int i, final String norm, final String model, final Boolean force,
      final Map<String, Object> props) {
    final Map<String, Object> row = new LinkedHashMap<>();
    row.put("i", i);
    row.put("norm", norm);
    row.put("model", model);
    row.put("force", force);
    row.put("props", props);
    return row;
  }

  private static Map<String, Object> props(final Object... keyValues) {
    final Map<String, Object> props = new LinkedHashMap<>();
    for (int k = 0; k < keyValues.length; k += 2)
      props.put((String) keyValues[k], keyValues[k + 1]);
    return props;
  }
}
