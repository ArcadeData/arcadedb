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
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #14949: the {@code types: [A, B]} item of a MATCH node was parsed and then ignored, so the node matched records
 * of every type. It restricts the node to the listed types and their sub types, wherever the node is bound.
 * <p>
 * Graph: P(k=1), Q(k=2), R(k=3), S(k=4) with S extending P, and 150 Many vertices (k=100..249); 1 -K-> 3, 1 -J-> 2, 1 -J-> 4.
 */
class Issue14949MatchTypesListTest extends TestHelper {
  private String qRid;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.getSchema().createVertexType("Q");
    database.getSchema().createVertexType("R");
    database.getSchema().createVertexType("S").addSuperType("P");
    database.getSchema().createVertexType("Many");
    database.getSchema().createEdgeType("K");
    database.getSchema().createEdgeType("J");
    database.transaction(() -> {
      final MutableVertex p = database.newVertex("P").set("k", 1).save();
      final MutableVertex q = database.newVertex("Q").set("k", 2).save();
      final MutableVertex r = database.newVertex("R").set("k", 3).save();
      final MutableVertex s = database.newVertex("S").set("k", 4).save();
      qRid = q.getIdentity().toString();
      p.newEdge("K", r).save();
      p.newEdge("J", q).save();
      p.newEdge("J", s).save();
      for (int i = 0; i < 150; i++)
        database.newVertex("Many").set("k", 100 + i).save();
    });
  }

  @Test
  void aRootIsRestrictedToTheListedTypesAndTheirSubTypes() {
    assertThat(rows("MATCH {types: [P, Q], as: x} RETURN x.k AS k")).containsExactly("1", "2", "4");
    assertThat(rows("MATCH {types: ['P', 'Q'], as: x} RETURN x.k AS k")).containsExactly("1", "2", "4");
    assertThat(rows("MATCH {types: [Q], as: x} RETURN x.k AS k")).containsExactly("2");
    assertThat(rows("MATCH {types: [P, S], as: x} RETURN x.k AS k")).containsExactly("1", "4");
    assertThat(rows("MATCH {types: [J, K], as: e} RETURN count(*) AS c")).containsExactly("3");
  }

  @Test
  void aRootOverThePrefetchThresholdIsRestrictedToo() {
    assertThat(rows("MATCH {types: [Many, Q], as: x} RETURN count(*) AS c")).containsExactly("151");
    assertThat(rows("MATCH {types: [Many, Q], as: x, where: (k > 240 OR k = 2)} RETURN count(*) AS c")).containsExactly("10");
  }

  @Test
  void anUnknownOrMissingTypeIsRefused() {
    assertThatThrownBy(() -> rows("MATCH {types: [NoSuchType], as: x} RETURN x")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("Type 'NoSuchType' not defined");
    assertThatThrownBy(() -> rows("MATCH {type: P, as: a}.out(){types: [Q, NoSuchType], as: b} RETURN b"))
        .isInstanceOf(SchemaException.class).hasMessageContaining("Type 'NoSuchType' not defined");
    assertThatThrownBy(() -> rows("MATCH {types: [], as: x} RETURN x")).isInstanceOf(CommandSQLParsingException.class);
  }

  @Test
  void aHopTargetIsRestricted() {
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out(){types: [Q], as: b} RETURN b.k AS b")).containsExactly("2");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out(){types: [Q, R], as: b} RETURN b.k AS b")).containsExactly("2", "3");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out(){types: [P], as: b} RETURN b.k AS b")).containsExactly("4");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.outE(){types: [J], as: e}.inV(){as: b} RETURN b.k AS b"))
        .containsExactly("2", "4");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.outE(){types: [J, K], as: e}.inV(){as: b} RETURN b.k AS b"))
        .containsExactly("2", "3", "4");
  }

  @Test
  void aListOnAnotherOccurrenceOfTheAliasApplies() {
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out(){as: b}, {as: b, types: [Q, R]} RETURN b.k AS b"))
        .containsExactly("2", "3");
    // rooted at the list, walked backwards
    assertThat(rows("MATCH {types: [Q, R], as: b}.in(){as: a} RETURN b.k AS b, a.k AS a")).containsExactly("2,1", "3,1");
    // the source of the hop is the cheaper root, so the hop is walked backwards to the list node: 4 is reached through J too, but is an S
    assertThat(rows("MATCH {types: [Many, Q], as: b}.in('J'){type: P, as: a, where: (k = 1)} RETURN b.k AS b")).containsExactly("2");
  }

  @Test
  void aTypeAndAListIntersect() {
    assertThat(rows("MATCH {type: P, types: [S, Q], as: x} RETURN x.k AS k")).containsExactly("4");
    assertThat(rows("MATCH {types: [P, Q], as: x}, {as: x, types: [Q, R]} RETURN x.k AS k")).containsExactly("2");
    assertThat(rows("MATCH {rid: " + qRid + ", types: [P, R], as: x} RETURN x.k AS k")).isEmpty();
    assertThat(rows("MATCH {rid: " + qRid + ", types: [Q, R], as: x} RETURN x.k AS k")).containsExactly("2");
  }

  @Test
  void aNotPatternIsRestricted() {
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out('J'){types: [Many, Q], as: b} RETURN a.k AS a")).isEmpty();
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out('K'){types: [Many, Q], as: b} RETURN a.k AS a"))
        .containsExactly("1");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out(){types: [Many], as: b} RETURN a.k AS a"))
        .containsExactly("1");
  }

  @Test
  void aNotPatternWithASingleTypeListOrNoAliasIsRestricted() {
    // a list of one type on a NOT item is planned as type: is
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out('J'){types: [Q], as: b} RETURN a.k AS a")).isEmpty();
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out('K'){types: [Q], as: b} RETURN a.k AS a"))
        .containsExactly("1");
    // the NOT node takes a default alias
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out('J'){types: [Many, Q]} RETURN a.k AS a")).isEmpty();
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}, NOT {as: a}.out('K'){types: [Many, Q]} RETURN a.k AS a"))
        .containsExactly("1");
  }

  @Test
  void aSingleTypeListAndANarrowerTypeOnTheSameAliasIntersect() {
    assertThat(rows("MATCH {types: [P], as: x}, {as: x, type: S} RETURN x.k AS k")).containsExactly("4");
    assertThat(rows("MATCH {type: S, as: x}, {as: x, types: [P]} RETURN x.k AS k")).containsExactly("4");
    assertThat(rows("MATCH {types: [P], as: x}, {as: x, types: [S]} RETURN x.k AS k")).containsExactly("4");
    assertThat(rows("MATCH {types: [Q], as: x}, {as: x, type: S} RETURN x.k AS k")).isEmpty();
  }

  @Test
  void theSameStatementAnswersTheSameWhenItRunsAgain() {
    // the planner rewrites the item on its own copy of the statement: a cached statement keeps its list
    for (int i = 0; i < 3; i++) {
      assertThat(rows("MATCH {types: [P, Q], as: x} RETURN x.k AS k")).containsExactly("1", "2", "4");
      assertThat(rows("MATCH {types: [Q], as: x} RETURN x.k AS k")).containsExactly("2");
      assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out(){types: [Q, R], as: b} RETURN b.k AS b")).containsExactly("2", "3");
    }
  }

  @Test
  void twoTypesWhoseNamesDifferOnlyByCaseAreBothListed() {
    // explicit bucket names: the default ones would differ only by case too, which a case-insensitive file system cannot hold
    database.getSchema().buildVertexType().withName("Cased").withBuckets(List.of(database.getSchema().createBucket("casedUpper")))
        .create();
    database.getSchema().buildVertexType().withName("cased").withBuckets(List.of(database.getSchema().createBucket("casedLower")))
        .create();
    database.transaction(() -> {
      database.newVertex("Cased").set("k", 500).save();
      database.newVertex("cased").set("k", 501).save();
    });
    assertThat(rows("MATCH {types: [Cased, cased], as: x} RETURN x.k AS k")).containsExactly("500", "501");
    assertThat(rows("MATCH {types: [Cased, cased, Q], as: x} RETURN x.k AS k")).containsExactly("2", "500", "501");
  }

  @Test
  void aListWithATypeThatHoldsLightEdgesAnswersThem() {
    // a light edge keeps no record (issue #14904): the record count of its type is 0 and no bucket holds it
    database.transaction(() -> {
      database.command("sql", "CREATE EDGE TYPE LightR LIGHTWEIGHT");
      database.command("sql", "CREATE EDGE TYPE LightS LIGHTWEIGHT");
      database.command("sql", "CREATE EDGE TYPE NoEdge");
      // NOT DECLARED LIGHTWEIGHT, BUT HOLDING A LIGHT EDGE ONLY
      database.command("sql", "CREATE EDGE TYPE LightP");
      database.command("sql", "CREATE EDGE LightR FROM (SELECT FROM P WHERE k = 1) TO (SELECT FROM Q)");
      database.command("sql", "CREATE EDGE LightS FROM (SELECT FROM P WHERE k = 1) TO (SELECT FROM R)");
      final MutableVertex p = database.query("sql", "SELECT FROM P WHERE k = 1").next().getVertex().get().modify();
      p.newLightEdge("LightP", database.iterateType("Q", false).next().asVertex());
    });
    // as a hop target
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.outE(){types: [LightR, LightS], as: e}.inV(){as: b} RETURN b.k AS b"))
        .containsExactly("2", "3");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.outE(){types: [LightR, NoEdge], as: e}.inV(){as: b} RETURN b.k AS b"))
        .containsExactly("2");
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.outE(){types: [LightP, NoEdge], as: e}.inV(){as: b} RETURN b.k AS b"))
        .containsExactly("2");
    // as the root, alone and next to a type whose edges keep a record: K is 1 -> 3
    assertThat(rows("MATCH {types: [LightR, LightS], as: e} RETURN e.@in.k AS k")).containsExactly("2", "3");
    assertThat(rows("MATCH {types: [LightR, K], as: e} RETURN e.@in.k AS k")).containsExactly("2", "3");
    assertThat(rows("MATCH {types: [K, LightS, LightR], as: e, where: (@in.k = 3)} RETURN e.@in.k AS k")).containsExactly("3", "3");
    assertThat(rows("MATCH {types: [LightR, LightS], as: e}.inV(){as: b} RETURN b.k AS b")).containsExactly("2", "3");
  }

  @Test
  void anOptionalAndARecursiveTargetAreRestricted() {
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out('K'){types: [Many, Q], as: b, optional: true} RETURN a.k AS a, b.k AS b"))
        .containsExactly("1,null");
    // depth 0 is 1 itself, a P but not an S
    assertThat(rows("MATCH {type: P, as: a, where: (k = 1)}.out(){types: [Q, S], as: b, while: ($depth < 2)} RETURN b.k AS b"))
        .containsExactly("2", "4");
  }

  private List<String> rows(final String match) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", match)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder sb = new StringBuilder();
        for (final String name : row.getPropertyNames()) {
          if (!sb.isEmpty())
            sb.append(',');
          sb.append((Object) row.getProperty(name));
        }
        out.add(sb.toString());
      }
    }
    out.sort(null);
    return out;
  }
}
