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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14500
 * <p>
 * A write clause reads a node it does not write as the earlier rows of the same clause left it, as Neo4j does: on the chain
 * 1 -> 2 -> 3 with every balance at 1, adding {@code a.bal} into {@code b.bal} in the order of {@code a.id} stores 1, 2, 3. It
 * stored 1, 2, 2: row 2 read node 2 as it was before row 1 wrote it.
 */
class Issue14500SetReadsEarlierRowWriteTest extends TestHelper {
  private static final String CHAIN = "MATCH (a:Acct)-[:NEXT]->(b:Acct) WITH a, b ORDER BY a.id ";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Acct {id: 1, bal: 1})-[:NEXT]->(:Acct {id: 2, bal: 1})-[:NEXT]->(:Acct {id: 3, bal: 1})").close());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SET b.bal = b.bal + a.bal",
      "SET b += {bal: b.bal + a.bal}",
      "SET b = {id: b.id, bal: b.bal + a.bal}",
      "FOREACH (ignored IN [1] | SET b.bal = b.bal + a.bal)",
      "MERGE (b)-[:X]->(:Log {id: b.id}) ON CREATE SET b.bal = b.bal + a.bal",
      "CALL { WITH a, b SET b.bal = b.bal + a.bal }" })
  void aWriteReadsWhatTheEarlierRowsWrote(final String write) {
    command(CHAIN + write);
    assertThat(balances()).containsExactly(1L, 2L, 3L);
  }

  @Test
  void mergeOnMatchSetReadsWhatTheEarlierRowsWrote() {
    command("MATCH (x:Acct) CREATE (x)-[:X]->(:Log {id: x.id})");
    command(CHAIN + "MERGE (b)-[:X]->(:Log {id: b.id}) ON MATCH SET b.bal = b.bal + a.bal");
    assertThat(balances()).containsExactly(1L, 2L, 3L);
  }

  /** The pattern of a MERGE reads a bound node as the earlier rows left it: row 2 merges a Log of 2, not of 1. */
  @Test
  void mergePatternPropertiesReadWhatTheEarlierRowsWrote() {
    command(CHAIN + "MERGE (b)-[:LOG]->(l:Log {v: a.bal}) ON CREATE SET b.bal = b.bal + a.bal");
    assertThat(balances()).containsExactly(1L, 2L, 3L);
    assertThat(logs("l.v")).containsExactly(1L, 2L);
  }

  /** A node the MERGE pattern reads through a map the row holds is read as the earlier rows left it, as the alias is. */
  @Test
  void mergePatternReadsAHeldMapAsTheEarlierRowsLeftIt() {
    command(CHAIN.replace("WITH a, b ", "WITH a, b, {n: a} AS held ")
        + "MERGE (b)-[:LOG]->(:Log {v: a.bal, nested: held.n.bal}) ON CREATE SET b.bal = b.bal + a.bal");
    assertThat(balances()).containsExactly(1L, 2L, 3L);
    assertThat(logs("l.v")).containsExactly(1L, 2L);
    assertThat(logs("l.nested")).containsExactly(1L, 2L);
  }

  /** A node an earlier row's ON CREATE moved to another type (a label write, #13655) and wrote is read with that write. */
  @Test
  void mergePatternReadsANodeAnEarlierRowRelabelledAndWrote() {
    command(CHAIN + "MERGE (b)-[:LOG]->(:Log {v: a.bal}) ON CREATE SET b.bal = b.bal + a.bal, b:Seen");
    assertThat(balances()).containsExactly(1L, 2L, 3L);
    assertThat(logs("l.v")).containsExactly(1L, 2L);
  }

  @Test
  void aNodeReadThroughAPathReadsWhatTheEarlierRowsWrote() {
    command("MATCH p = (a:Acct)-[:NEXT]->(b:Acct) WITH p, b ORDER BY nodes(p)[0].id SET b.bal = b.bal + nodes(p)[0].bal");
    assertThat(balances()).containsExactly(1L, 2L, 3L);
  }

  /** The row reads one value: what the SET of row 2 computed with is what row 2 returns. */
  @Test
  void theSetAndTheReturnOfARowReadTheSameValue() {
    final List<Long> readBySet = new ArrayList<>();
    final List<Long> returned = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          CHAIN + "SET b.bal = b.bal + a.bal, b.seen = a.bal RETURN a.bal AS returned, b.seen AS readBySet")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          readBySet.add(row.<Number>getProperty("readBySet").longValue());
          returned.add(row.<Number>getProperty("returned").longValue());
        }
      }
    });
    assertThat(readBySet).containsExactly(1L, 2L);
    assertThat(returned).containsExactly(1L, 2L);
  }

  /** Two nodes, each set from the other: the second row reads the first row's write (Neo4j stores 12 and 22). */
  @Test
  void twoNodesSetFromEachOther() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Pair {k: 1, v: 1}), (:Pair {k: 2, v: 2})").close());
    command("MATCH (a:Pair), (b:Pair) WHERE a <> b WITH a, b ORDER BY a.k SET a.v = b.v + 10");
    final List<Long> stored = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (x:Pair) RETURN x.v AS v ORDER BY x.k")) {
      while (rs.hasNext())
        stored.add(rs.next().<Number>getProperty("v").longValue());
    }
    assertThat(stored).containsExactly(12L, 22L);
  }

  /** The same two nodes in the other order: row 1 writes the second node, and row 2 reads that write, never the other way. */
  @Test
  void aRowReadsTheWritesOfTheRowsBeforeItNeverOfTheRowsAfterIt() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Pair {k: 1, v: 1}), (:Pair {k: 2, v: 2})").close());
    command("MATCH (a:Pair), (b:Pair) WHERE a <> b WITH a, b ORDER BY a.k DESC SET a.v = b.v + 10");
    final List<Long> stored = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (x:Pair) RETURN x.v AS v ORDER BY x.k")) {
      while (rs.hasNext())
        stored.add(rs.next().<Number>getProperty("v").longValue());
    }
    assertThat(stored).containsExactly(21L, 11L);
  }

  /** A node the row binds twice is one record: the alias the clause only reads is lined up as the one it writes. */
  @Test
  void aNodeBoundTwiceInARowReadsWhatTheEarlierRowsWrote() {
    command("MATCH (a:Acct)-[:NEXT]->(b:Acct) WITH a, b, b AS c ORDER BY a.id SET b.bal = c.bal + a.bal");
    assertThat(balances()).containsExactly(1L, 2L, 3L);
  }

  /** A MERGE that writes no property leaves the nodes it binds as they are and still creates what its pattern asks for. */
  @Test
  void aPlainMergeCreatesWhatItsPatternAsksFor() {
    command(CHAIN + "MERGE (b)-[:LOG]->(:Log {v: a.bal})");
    assertThat(balances()).containsExactly(1L, 1L, 1L);
    assertThat(logs("l.v")).containsExactly(1L, 1L);
  }

  /** A MERGE that writes, over rows that each carry their own map (the bulk-import shape), keeps every row's own map. */
  @Test
  void rowMapsOfAMergeThatWritesStayTheOnesOfTheirRows() {
    command("UNWIND [{id: 10, v: 1}, {id: 11, v: 2}, {id: 12, v: 3}] AS row MERGE (n:Item {id: row.id}) ON CREATE SET n.v = row.v");
    final List<Long> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Item) RETURN n.v AS v ORDER BY n.id")) {
      while (rs.hasNext())
        values.add(rs.next().<Number>getProperty("v").longValue());
    }
    assertThat(values).containsExactly(1L, 2L, 3L);
  }

  private void command(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private List<Long> logs(final String expression) {
    final List<Long> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (l:Log) RETURN " + expression + " AS v ORDER BY v")) {
      while (rs.hasNext())
        values.add(rs.next().<Number>getProperty("v").longValue());
    }
    return values;
  }

  private List<Long> balances() {
    final List<Long> balances = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (x:Acct) RETURN x.bal AS bal ORDER BY x.id")) {
      while (rs.hasNext())
        balances.add(rs.next().<Number>getProperty("bal").longValue());
    }
    return balances;
  }
}
