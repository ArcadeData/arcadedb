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
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.FunctionCall;
import com.arcadedb.query.sql.parser.NamedParameter;
import com.arcadedb.query.sql.parser.PInteger;
import com.arcadedb.query.sql.parser.PositionalParameter;
import com.arcadedb.query.sql.parser.Rid;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.Statement;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A RID written as {@code #bucket:position} is a leaf of the walks of {@link SqlAstInspector} (issue #13269): modelhub scores a
 * batch of up to 5,000 chunks with {@code SELECT ... FROM [#b:p, ...]}, a statement too big for the statement cache that is parsed
 * afresh by every execution and then walked twice (its placeholders, the statements it nests), fifteen thousand nodes a walk. A RID
 * given as an expression ({@code {"@rid": ...}}) is not a literal and is walked like any other node.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SqlAstInspectorRidLiteralTest extends TestHelper {
  private static final int RIDS = 5000;

  private Statement parse(final String sql) {
    return new SQLAntlrParser(database).parseScript(sql).get(0);
  }

  private static String ridList(final int count) {
    final StringBuilder list = new StringBuilder("[");
    for (int i = 0; i < count; i++)
      list.append(i > 0 ? "," : "").append("#1:").append(i);
    return list.append("]").toString();
  }

  /** What a deep walk tests: {all nodes, Rid nodes, PInteger nodes}. */
  private static int[] walk(final Statement statement) {
    final int[] counts = new int[3];
    assertThat(SqlAstInspector.allNodesMatch(statement, node -> {
      ++counts[0];
      if (node instanceof Rid)
        ++counts[1];
      if (node instanceof PInteger)
        ++counts[2];
      return true;
    })).isTrue();
    return counts;
  }

  private static int countRidExpressions(final Statement statement) {
    final AtomicInteger count = new AtomicInteger();
    SqlAstInspector.allNodesMatch(statement, node -> {
      if (node instanceof Rid rid && rid.expression != null)
        count.incrementAndGet();
      return true;
    });
    return count.get();
  }

  @Test
  void aRidListIsOneNodeADeepWalkVisitsOncePerRidAndNotItsTwoNumbers() {
    final int[] one = walk(parse("SELECT FROM " + ridList(1) + " WHERE a = 1"));
    final int[] many = walk(parse("SELECT FROM " + ridList(RIDS) + " WHERE a = 1"));

    assertThat(one[1]).isEqualTo(1);
    assertThat(many[1]).isEqualTo(RIDS);
    // Each further RID costs exactly one tested node, itself: not its bucket and its position, which were two more of them
    assertThat(many[0] - one[0]).isEqualTo(RIDS - 1);
    // The numbers left are those of the statement's own condition, the same whatever the list in front of it
    assertThat(many[2]).isEqualTo(one[2]);
  }

  @Test
  void theRestOfTheStatementIsStillWalkedWhenItHasARidList() {
    final Statement statement = parse(
        "SELECT FROM " + ridList(RIDS) + " WHERE a = ? AND b = :named AND out('E').size() > 1 AND c IN (SELECT FROM V WHERE d = ?)");
    final List<Object> found = new ArrayList<>();
    SqlAstInspector.allNodesMatch(statement, node -> {
      if (node instanceof PositionalParameter || node instanceof NamedParameter || node instanceof FunctionCall
          || node instanceof SelectStatement)
        found.add(node);
      return true;
    });
    assertThat(found.stream().filter(PositionalParameter.class::isInstance).count()).isEqualTo(2);
    assertThat(found.stream().filter(NamedParameter.class::isInstance).count()).isEqualTo(1);
    assertThat(found.stream().filter(SelectStatement.class::isInstance).count()).isGreaterThanOrEqualTo(2);

    final List<Statement> nested = new ArrayList<>();
    assertThat(SqlAstInspector.forEachNestedStatement(statement, (inner, enclosing) -> {
      nested.add(inner);
      return true;
    })).isTrue();
    assertThat(nested).hasSize(1);
    assertThat(statement.isIdempotent()).isTrue();
    assertThat(SqlAstInspector.isParallelSafe(statement)).isTrue();
  }

  @Test
  void aRidGivenAsAnExpressionIsNotALeaf() {
    final Statement withParameter = parse("SELECT FROM [#1:0, #1:1, {\"@rid\": ?}]");
    // The statement does hold a RID built from an expression, and the placeholder is reachable only through it
    assertThat(countRidExpressions(withParameter)).isEqualTo(1);
    final AtomicInteger parameters = new AtomicInteger();
    SqlAstInspector.allNodesMatch(withParameter, node -> {
      if (node instanceof PositionalParameter)
        parameters.incrementAndGet();
      return true;
    });
    assertThat(parameters.get()).isEqualTo(1);

    final Statement withStatement = parse("SELECT FROM [#1:0, {\"@rid\": (SELECT @rid FROM V LIMIT 1)}]");
    assertThat(countRidExpressions(withStatement)).isEqualTo(1);
    final List<Statement> nested = new ArrayList<>();
    assertThat(SqlAstInspector.forEachNestedStatement(withStatement, (inner, enclosing) -> {
      nested.add(inner);
      return true;
    })).isTrue();
    assertThat(nested).hasSize(1);
    // A write nested in the expression of a RID is still seen by the read-only classification
    assertThat(parse("SELECT FROM [#1:0, {\"@rid\": (DELETE FROM V)}]").isIdempotent()).isFalse();
  }

  @Test
  void parameterNumbersOfAStatementWithARidListAreStillFound() {
    final Statement statement = parse("SELECT FROM " + ridList(50) + " WHERE a = ? AND b = ?");
    assertThat(SqlAstInspector.parameterNumbersSuffix(statement)).isEmpty();
    statement.checkPositionalParameterCount(2);
  }
}
