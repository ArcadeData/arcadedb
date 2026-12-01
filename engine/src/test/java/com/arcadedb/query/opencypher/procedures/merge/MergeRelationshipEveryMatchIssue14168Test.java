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

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14168: {@code apoc.merge.relationship} is {@code MERGE (a)-[r:TYPE {identProps}]->(b)} with {@code ON CREATE SET} and
 * {@code ON MATCH SET}, so when several relationships of the type between the two nodes match the identifying properties it answers
 * every one of them, one row each, and applies {@code onMatchProps} to every one. Every expected answer is what APOC core 5.26.34 on
 * Neo4j 5.26.34 returned for the same statement over the same graph.
 */
class MergeRelationshipEveryMatchIssue14168Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id: 1}), (b:P {id: 2}), (a)-[:T {k: 1, z: 5}]->(b), (a)-[:T {k: 2}]->(b), (b)-[:U]->(a)"));
  }

  @Test
  void everyParallelRelationshipIsAnsweredAndGetsOnMatchProps() {
    assertThat(call("{}", "{c: 1}", "{z: 0}")).containsExactlyInAnyOrder("{k=1, z=0}", "{k=2, z=0}");
    // and the graph holds what the rows said
    assertThat(edges()).containsExactlyInAnyOrder("{k=1, z=0}", "{k=2, z=0}");
  }

  @Test
  void aNewPropertyOfOnMatchPropsLandsOnEveryMatchAndKeepsTheRest() {
    assertThat(call("{}", "{c: 1}", "{m: 1}")).containsExactlyInAnyOrder("{k=1, m=1, z=5}", "{k=2, m=1}");
    assertThat(edges()).containsExactlyInAnyOrder("{k=1, m=1, z=5}", "{k=2, m=1}");
  }

  @Test
  void aNullIdentifyingMapMatchesBothAndWritesNothing() {
    assertThat(call("null", "{c: 1}", null)).containsExactlyInAnyOrder("{k=1, z=5}", "{k=2}");
    assertThat(edges()).containsExactlyInAnyOrder("{k=1, z=5}", "{k=2}");
  }

  @Test
  void aPartialIdentifyingMapMatchesOnlyTheRelationshipsThatHaveIt() {
    assertThat(call("{k: 1}", "{c: 1}", "{m: 1}")).containsExactly("{k=1, m=1, z=5}");
    assertThat(edges()).containsExactlyInAnyOrder("{k=1, m=1, z=5}", "{k=2}");
  }

  @Test
  void noMatchCreatesOneRelationshipAndAnswersOneRow() {
    assertThat(call("{k: 9}", "{c: 1}", "{m: 1}")).containsExactly("{c=1, k=9}");
    assertThat(edges()).containsExactlyInAnyOrder("{k=1, z=5}", "{k=2}", "{c=1, k=9}");
  }

  @Test
  void aSingleMatchIsAnsweredOnceAsBefore() {
    assertThat(call("{k: 2}", "{c: 1}", "{m: 1}")).containsExactly("{k=2, m=1}");
    assertThat(edges()).containsExactlyInAnyOrder("{k=1, z=5}", "{k=2, m=1}");
  }

  @Test
  void theMergeFromTheOtherEndOnlySeesItsOwnDirection() {
    // the (b)-[:U]->(a) relationship is of another type and the (b)->(a) direction holds no T
    assertThat(callFrom("b", "a", "T", "{}", "{c: 1}", "{m: 1}")).containsExactly("{c=1}");
  }

  private List<String> call(final String ident, final String create, final String onMatch) {
    return callFrom("a", "b", "T", ident, create, onMatch);
  }

  private List<String> callFrom(final String from, final String to, final String type, final String ident, final String create,
      final String onMatch) {
    final String idFrom = from.equals("a") ? "1" : "2";
    final String idTo = to.equals("a") ? "1" : "2";
    final String tail = onMatch != null ? ", " + onMatch : "";
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:P {id: " + idFrom + "}), (b:P {id: " + idTo + "}) CALL apoc.merge.relationship(a, '" + type + "', " + ident + ", " + create + ", b" + tail
              + ") YIELD rel RETURN properties(rel) AS props")) {
        while (rs.hasNext())
          rows.add(sorted(rs.next()));
      }
    });
    return rows;
  }

  private List<String> edges() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (:P {id: 1})-[r:T]->(:P {id: 2}) RETURN properties(r) AS props")) {
      while (rs.hasNext())
        rows.add(sorted(rs.next()));
    }
    return rows;
  }

  private static String sorted(final Result row) {
    final Map<String, Object> props = row.getProperty("props");
    return new TreeMap<>(props).toString();
  }
}
