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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.RID;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.TestHelper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The join of a node by the record id each left row names for it (#15778), against the rows the steps give for the same ids. */
class IdNestedLoopJoinTest extends TestHelper {
  private RID first;
  private RID second;
  private RID other;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE L");
    database.command("sql", "CREATE VERTEX TYPE M");
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.transaction(() -> {
      first = database.newVertex("L").set("k", 1).save().getIdentity();
      second = database.newVertex("L").set("k", 2).save().getIdentity();
      other = database.newVertex("M").set("k", 3).save().getIdentity();
    });
  }

  @Test
  void everyKindOfIdLooksUpTheRecordItNames() {
    final List<Object> ids = ids();
    // the record of a record id, of the text elementId() answers, of the number id() answers, and of the node itself
    assertThat(join(ids, List.of("L"), null)).containsExactly("0-1", "1-2", "2-1", "8-2");
    // without a label the vertex of another type is found too
    assertThat(join(ids, List.of(), null)).containsExactly("0-1", "1-2", "2-1", "7-3", "8-2");
  }

  /** The statement answers the rows of the steps: the WHERE above the join compares the id with the value, as their filter does. */
  @Test
  void theStatementAnswersTheRowsOfTheSteps() {
    for (final String label : List.of(":L", ""))
      for (final String where : List.of("id(n) = id", "id = id(n)", "elementId(n) = id", "id(n) = id AND n.k > 1")) {
        final String query = "UNWIND range(0, size($ids) - 1) AS i WITH i, $ids[i] AS id MATCH (n" + label + ") WHERE " + where
            + " RETURN i, n.k AS k";
        try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, Map.of("ids", ids()))) {
          assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(query).contains("IdNestedLoopJoin(n");
        }
        BothPaths.assertBothPathsAgree(database, query, Map.of("ids", ids()));
      }
  }

  @Test
  void theConjunctsOnTheNodeDecideItsRows() {
    final ComparisonExpression filter = new ComparisonExpression(new PropertyAccessExpression("n", "k"),
        ComparisonExpression.Operator.GREATER_THAN, new LiteralExpression(1, "1"));
    assertThat(join(List.of(first, second), List.of("L"), filter)).containsExactly("1-2");
  }

  @Test
  void aDocumentIsNoNode() {
    final RID[] document = new RID[1];
    database.transaction(() -> document[0] = database.newDocument("D").set("k", 9).save().getIdentity());
    assertThat(join(List.of(document[0], first), List.of(), null)).containsExactly("1-1");
  }

  private List<Object> ids() {
    final List<Object> ids = new ArrayList<>();
    ids.add(first);                                                   // a record id
    ids.add(second.toString());                                       // the text elementId() answers
    ids.add(IdFunction.encodeRidAsLong(first));                       // the number id() answers
    ids.add(null);                                                    // equals nothing
    ids.add(List.of(1));                                              // a value of another kind
    ids.add("not a record id");
    ids.add("#99:99");                                                // no bucket, no record
    ids.add(other);                                                   // a vertex of another label
    ids.add(database.lookupByRID(second, true));                      // the node itself
    return ids;
  }

  /** "position-k" for every row the join hands on, the input rows numbered by their position. */
  private List<String> join(final List<Object> ids, final List<String> labels, final ComparisonExpression filter) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < ids.size(); i++) {
      final Map<String, Object> row = new HashMap<>();
      row.put("i", i);
      row.put("id", ids.get(i));
      rows.add(row);
    }
    final ListRows left = new ListRows(1, rows);
    final IdNestedLoopJoin join = new IdNestedLoopJoin(left, "n", labels, false, new VariableExpression("id"), filter, 10, ids.size(),
        null);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = join.execute(context, 100)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        // the left side is never read ahead of the row being joined
        assertThat(left.pulled).isEqualTo((int) row.getProperty("i") + 1);
        out.add(row.getProperty("i") + "-" + ((Vertex) row.getProperty("n")).get("k"));
      }
    }
    return out;
  }
}
