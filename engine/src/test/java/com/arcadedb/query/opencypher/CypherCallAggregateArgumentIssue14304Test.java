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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14304: an aggregating function in the arguments of a
 * procedure CALL, or in the {@code WHERE} after its {@code YIELD}, is refused before the statement runs, as Neo4j refuses it
 * (openCypher TCK Call1 [16]). The aggregate used to be evaluated over a single row, and the call answered rows that read as a
 * result.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherCallAggregateArgumentIssue14304Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2})"));
  }

  private List<Result> rows(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.stream().toList();
    }
  }

  @Test
  void anAggregateInTheArgumentsOfACallIsRefused() {
    for (final String query : List.of(
        "CALL apoc.text.join(['a'], toString(count(*))) YIELD value RETURN value",
        "MATCH (n:P) CALL apoc.text.join(['a'], toString(count(n))) YIELD value RETURN value",
        "UNWIND [1, 2] AS i CALL apoc.text.join([toString(sum(i))], ',') YIELD value RETURN value",
        "CALL apoc.text.join(['a'], toString(count(*)))"))
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");
  }

  @Test
  void anAggregateInTheWhereOfAYieldIsRefused() {
    for (final String query : List.of(
        "UNWIND [1, 2] AS i CALL db.labels() YIELD label WHERE count(label) > 0 RETURN label",
        "CALL db.labels() YIELD label WHERE size(collect(label)) > 0 RETURN label"))
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");
  }

  /** What the refusal asks for: the aggregate in a WITH before the CALL. A subquery expression stays legal in an argument. */
  @Test
  void anAggregateInAPrecedingWithIsAccepted() {
    assertThat(rows("MATCH (n:P) WITH count(n) AS c CALL apoc.text.join(['a', toString(c)], '-') YIELD value RETURN value"))
        .extracting(r -> r.getProperty("value")).containsExactly("a-2");
    assertThat(rows("CALL apoc.text.join(['a', toString(COUNT { MATCH (n:P) RETURN n })], '-') YIELD value RETURN value"))
        .extracting(r -> r.getProperty("value")).containsExactly("a-2");
    assertThat(rows("CALL db.labels() YIELD label WHERE label = 'P' RETURN label")).extracting(r -> r.getProperty("label"))
        .containsExactly("P");
  }
}
