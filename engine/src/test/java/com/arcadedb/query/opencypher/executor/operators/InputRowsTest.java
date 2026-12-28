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

import com.arcadedb.TestHelper;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The leaf of the plan of a MATCH that starts from the nodes the clause before it bound (#15769): it hands the rows of that clause
 * to the operators above it, each row whose bound nodes are nodes of the labels the MATCH asks for.
 */
class InputRowsTest extends TestHelper {
  private static final int SEGMENT = 2;

  private Vertex a1;
  private Vertex a2;
  private Vertex b1;
  private Edge   r;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      final MutableVertex v1 = database.newVertex("A").set("id", 1).save();
      final MutableVertex v2 = database.newVertex("A").set("id", 2).save();
      final MutableVertex v3 = database.newVertex("B").set("id", 3).save();
      r = v1.newEdge("R", v3).save();
      a1 = v1;
      a2 = v2;
      b1 = v3;
    });
  }

  @Test
  void passesEveryValueOfARow() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a" }, new TargetLabels[] { TargetLabels.of(List.of("A")) }, 1);
    final BasicCommandContext context = context();
    InputRows.feed(context, SEGMENT, rows(row("a", a1, "x", 5, "s", "text", "e", r)));

    final List<Result> out = drain(input.execute(context, 100));
    assertThat(out).hasSize(1);
    assertThat(out.getFirst().getPropertyNames()).containsExactlyInAnyOrder("a", "x", "s", "e");
    assertThat(out.getFirst().<Object>getProperty("a")).isEqualTo(a1);
    assertThat(out.getFirst().<Object>getProperty("x")).isEqualTo(5);
    assertThat(out.getFirst().<Object>getProperty("s")).isEqualTo("text");
    assertThat(out.getFirst().<Object>getProperty("e")).isEqualTo(r);
  }

  @Test
  void dropsARowWhoseNodeIsNotANodeOfTheLabel() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a" }, new TargetLabels[] { TargetLabels.of(List.of("A")) }, 1);
    final BasicCommandContext context = context();
    InputRows.feed(context, SEGMENT, rows(
        row("a", null, "i", 1),
        row("a", Map.of("id", 1), "i", 2),
        row("a", r, "i", 3),
        row("a", 7, "i", 4),
        row("a", "a string", "i", 5),
        row("a", b1, "i", 6),
        row("i", 7),
        row("a", a2, "i", 8)));

    assertThat(ids(input.execute(context, 100), "i")).containsExactly(8);
  }

  @Test
  void aNodeWithNoLabelOnlyHasToBeANode() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a", "b" }, new TargetLabels[] { null, TargetLabels.of(List.of("B")) },
        1);
    final BasicCommandContext context = context();
    InputRows.feed(context, SEGMENT, rows(
        row("a", b1, "b", b1, "i", 1),
        row("a", r, "b", b1, "i", 2),
        row("a", a1, "b", a1, "i", 3),
        row("a", a1, "b", b1, "i", 4)));

    assertThat(ids(input.execute(context, 100), "i")).containsExactly(1, 4);
  }

  @Test
  void pullsFromItsSourceOnlyWhatItIsAskedFor() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a" }, new TargetLabels[] { null }, 1);
    final BasicCommandContext context = context();
    final CountingRows source = new CountingRows(List.of(row("a", a1), row("a", a2), row("a", b1)));
    InputRows.feed(context, SEGMENT, source);

    final ResultSet out = input.execute(context, 1);
    assertThat(source.pulled).isZero();
    assertThat(out.hasNext()).isTrue();
    assertThat(out.next().<Object>getProperty("a")).isEqualTo(a1);
    assertThat(source.pulled).isEqualTo(1);
  }

  @Test
  void closingItClosesTheSource() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a" }, new TargetLabels[] { null }, 1);
    final BasicCommandContext context = context();
    final CountingRows source = new CountingRows(List.of(row("a", a1)));
    InputRows.feed(context, SEGMENT, source);

    input.execute(context, 100).close();
    assertThat(source.closed).isTrue();
  }

  @Test
  void twoExecutionsOfOneOperatorDoNotSeeEachOthersRows() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a" }, new TargetLabels[] { null }, 1);
    final BasicCommandContext first = context();
    final BasicCommandContext second = context();
    InputRows.feed(first, SEGMENT, rows(row("a", a1, "i", 1), row("a", a1, "i", 2)));
    InputRows.feed(second, SEGMENT, rows(row("a", a2, "i", 10), row("a", a2, "i", 20)));

    final ResultSet one = input.execute(first, 100);
    final ResultSet two = input.execute(second, 100);
    final List<Integer> seen = new ArrayList<>();
    while (one.hasNext() || two.hasNext()) {
      if (one.hasNext())
        seen.add(one.next().<Integer>getProperty("i"));
      if (two.hasNext())
        seen.add(two.next().<Integer>getProperty("i"));
    }
    assertThat(seen).containsExactly(1, 10, 2, 20);
  }

  @Test
  void anotherSegmentReadsItsOwnRows() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a" }, new TargetLabels[] { null }, 1);
    final BasicCommandContext context = context();
    InputRows.feed(context, SEGMENT + 3, rows(row("a", a2, "i", 2)));
    InputRows.feed(context, SEGMENT, rows(row("a", a1, "i", 1)));

    assertThat(ids(input.execute(context, 100), "i")).containsExactly(1);
  }

  @Test
  void explainsTheNodesItBinds() {
    final InputRows input = new InputRows(SEGMENT, new String[] { "a", "b" }, new TargetLabels[] { TargetLabels.of(List.of("A")), null },
        1);
    assertThat(input.explain(0)).contains("InputRows").contains("a:A").contains("b");
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private static ResultInternal row(final Object... pairs) {
    final ResultInternal row = new ResultInternal();
    for (int i = 0; i < pairs.length; i += 2)
      row.setProperty((String) pairs[i], pairs[i + 1]);
    return row;
  }

  private static ResultSet rows(final Result... rows) {
    return new IteratorResultSet(List.of(rows).iterator());
  }

  private static List<Result> drain(final ResultSet resultSet) {
    final List<Result> out = new ArrayList<>();
    while (resultSet.hasNext())
      out.add(resultSet.next());
    resultSet.close();
    return out;
  }

  private static List<Integer> ids(final ResultSet resultSet, final String name) {
    final List<Integer> out = new ArrayList<>();
    for (final Result row : drain(resultSet))
      out.add(row.getProperty(name));
    return out;
  }

  /** A source that counts the rows taken from it and whether it was closed. */
  private static final class CountingRows implements ResultSet {
    private final Iterator<Result> rows;
    private       int              pulled;
    private       boolean          closed;

    private CountingRows(final List<Result> rows) {
      this.rows = rows.iterator();
    }

    @Override
    public boolean hasNext() {
      return rows.hasNext();
    }

    @Override
    public Result next() {
      pulled++;
      return rows.next();
    }

    @Override
    public void close() {
      closed = true;
    }
  }
}
