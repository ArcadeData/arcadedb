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
package com.arcadedb.query.opencypher.procedures.merge;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14168: {@code apoc.merge.relationship} is a {@code MERGE (a)-[r:TYPE {identProps}]->(b)}, so when several parallel
 * relationships between the two nodes match the identifying properties it answers every one of them, one row each, and applies
 * {@code onMatchProps} to every one. It answered the first match only, whichever the edge list happened to hold first.
 * <pre>
 *   (a:P {id: 1})-[:T {k: 1, z: 5}]-&gt;(b:P {id: 2}), (a)-[:T {k: 2}]-&gt;(b), (b)-[:U]-&gt;(a)
 * </pre>
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MergeRelationshipParallelMatchesTest {
  private static final String PAIR = "MATCH (a:P {id: 1}), (b:P {id: 2}) ";

  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-issue14168-merge-relationship-parallel");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id: 1}), (b:P {id: 2}), (a)-[:T {k: 1, z: 5}]->(b), (a)-[:T {k: 2}]->(b), (b)-[:U]->(a)").close());
  }

  @AfterEach
  void teardown() {
    if (database != null)
      database.drop();
  }

  @Test
  void everyMatchingRelationshipIsARowAndTakesOnMatchProps() {
    assertThat(merge("'T', {}, {c: 1}, b, {z: 0}")).containsExactlyInAnyOrder("k=1 z=0 c=null m=null", "k=2 z=0 c=null m=null");
    assertThat(stored()).containsExactlyInAnyOrder("k=1 z=0 c=null m=null", "k=2 z=0 c=null m=null");
  }

  @Test
  void onMatchPropsLeavesTheOtherPropertiesOfEachMatchAlone() {
    assertThat(merge("'T', {}, {c: 1}, b, {m: 1}")).containsExactlyInAnyOrder("k=1 z=5 c=null m=1", "k=2 z=null c=null m=1");
    assertThat(stored()).containsExactlyInAnyOrder("k=1 z=5 c=null m=1", "k=2 z=null c=null m=1");
  }

  @Test
  void aNullIdentifyingMapWithNoOnMatchPropsAnswersEveryMatchUnchanged() {
    assertThat(merge("'T', null, {c: 1}, b")).containsExactlyInAnyOrder("k=1 z=5 c=null m=null", "k=2 z=null c=null m=null");
    assertThat(stored()).containsExactlyInAnyOrder("k=1 z=5 c=null m=null", "k=2 z=null c=null m=null");
  }

  @Test
  void anIdentifyingMapThatSelectsOneOfTheParallelRelationshipsAnswersThatOne() {
    assertThat(merge("'T', {k: 1}, {c: 1}, b, {m: 1}")).containsExactly("k=1 z=5 c=null m=1");
    assertThat(stored()).containsExactlyInAnyOrder("k=1 z=5 c=null m=1", "k=2 z=null c=null m=null");
  }

  @Test
  void noMatchStillCreatesOneRelationship() {
    assertThat(merge("'T', {k: 9}, {c: 1}, b, {m: 1}")).containsExactly("k=9 z=null c=1 m=null");
    assertThat(stored()).hasSize(3);
  }

  @Test
  void theOppositeDirectionIsNotAMatch() {
    // (b)-[:U]->(a) exists, (a)-[:U]->(b) does not: the merge creates it
    assertThat(merge("'U', {}, {c: 1}, b, {m: 1}")).containsExactly("k=null z=null c=1 m=null");
  }

  private List<String> merge(final String arguments) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          PAIR + "CALL apoc.merge.relationship(a, " + arguments + ") YIELD rel RETURN rel.k AS k, rel.z AS z, rel.c AS c, rel.m AS m")) {
        while (rs.hasNext())
          rows.add(describe(rs.next()));
      }
    });
    return rows;
  }

  private List<String> stored() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (:P {id: 1})-[rel:T]->(:P {id: 2}) RETURN rel.k AS k, rel.z AS z, rel.c AS c, rel.m AS m")) {
      while (rs.hasNext())
        rows.add(describe(rs.next()));
    }
    return rows;
  }

  private static String describe(final Result row) {
    return "k=" + row.getProperty("k") + " z=" + row.getProperty("z") + " c=" + row.getProperty("c") + " m=" + row.getProperty("m");
  }
}
