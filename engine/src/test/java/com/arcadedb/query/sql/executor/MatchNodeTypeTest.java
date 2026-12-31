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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The type constraint of a SQL MATCH node: the {@code types:} list, several types on one alias, and LIGHTWEIGHT edge types. Each nested class
 * holds its own graph.
 */
class MatchNodeTypeTest {

  /**
   * The {@code types: [A, B]} item of a MATCH node was parsed and then ignored, so the node matched records of every type. It restricts the node to
   * the listed types and their sub types, wherever the node is bound.
   * <p>
   * Graph: P(k=1), Q(k=2), R(k=3), S(k=4) with S extending P, and 150 Many vertices (k=100..249); 1 -K-> 3, 1 -J-> 2, 1 -J-> 4.
   */
  // Regression: #14949
  @Nested
  class TypesList extends TestHelper {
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

  /**
   * An alias typed with a type on one occurrence and with its super type on another was refused as "not in the same hierarchy". Both constraints
   * hold on the narrower type, so the alias takes that one. Two unrelated types, two buckets or two RIDs on one alias stay refused, as a statement
   * error (issue #13196).
   */
  // Regression: #14946
  @Nested
  class AliasTypedWithTypeAndSubType extends TestHelper {
    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.command("sqlscript", """
            CREATE VERTEX TYPE V1; CREATE VERTEX TYPE A1 EXTENDS V1; CREATE VERTEX TYPE B1 EXTENDS A1;
            CREATE EDGE TYPE K; CREATE DOCUMENT TYPE Doc;
            CREATE VERTEX V1 SET k = 1; CREATE VERTEX A1 SET k = 2; CREATE VERTEX B1 SET k = 3;
            CREATE EDGE K FROM (SELECT FROM V1 WHERE k = 1) TO (SELECT FROM A1 WHERE k = 2);
            CREATE EDGE K FROM (SELECT FROM V1 WHERE k = 1) TO (SELECT FROM B1 WHERE k = 3);
            """);
      });
    }

    @Test
    void superTypeThenSubType() {
      assertThat(ks("MATCH {type: V1, as: x}, {type: A1, as: x} RETURN x.k AS k ORDER BY k")).containsExactly(2, 3);
    }

    @Test
    void subTypeThenSuperType() {
      assertThat(ks("MATCH {type: A1, as: x}, {type: V1, as: x} RETURN x.k AS k ORDER BY k")).containsExactly(2, 3);
    }

    @Test
    void traversedAliasRetypedWithSuperType() {
      assertThat(ks("MATCH {type: V1, as: a}.out('K'){as: b, type: A1}, {as: b, type: V1} RETURN b.k AS k ORDER BY k"))
          .containsExactly(2, 3);
    }

    @Test
    void grandChildAndChild() {
      assertThat(ks("MATCH {type: V1, as: a}.out('K'){as: b, type: B1}, {as: b, type: A1} RETURN b.k AS k ORDER BY k"))
          .containsExactly(3);
      assertThat(ks("MATCH {type: B1, as: x}, {type: V1, as: x} RETURN x.k AS k ORDER BY k")).containsExactly(3);
    }

    /**
     * B1 gets more records than the MATCH prefetches, so the planner starts from {@code a} and reaches {@code b} by an item typed V1:
     * the narrower B1 of the other occurrence has to reject the A1 record (and, with while:, the V1 root) that walk also reaches.
     */
    @Test
    void walkedItemTypedWithSuperTypeKeepsTheNarrowerType() {
      database.transaction(() -> {
        for (int i = 10; i < 160; i++)
          database.newVertex("B1").set("k", i).save();
      });
      final String plain = "MATCH {type: V1, as: a, where: (k = 1)}.out('K'){as: b, type: V1}, {as: b, type: B1} RETURN b.k AS k ORDER BY k";
      final String recursive = "MATCH {type: V1, as: a, where: (k = 1)}.out('K'){as: b, type: V1, while: ($depth < 2)}, {as: b, type: B1} "
          + "RETURN b.k AS k ORDER BY k";
      // the case is only meaningful while b is reached by the forward walk from a, never fetched as a root of its own
      assertForwardWalkReachesB(plain);
      assertForwardWalkReachesB(recursive);
      assertThat(ks(plain)).containsExactly(3);
      assertThat(ks(recursive)).containsExactly(3);
      assertThat(ks("MATCH {type: V1, as: a}.out('K'){as: b}, {type: A1, as: a} RETURN a.k AS k")).isEmpty();
    }

    @Test
    void sameTypeTwice() {
      assertThat(ks("MATCH {type: A1, as: x}, {type: A1, as: x} RETURN x.k AS k ORDER BY k")).containsExactly(2, 3);
    }

    @Test
    void unrelatedTypesAreAStatementError() {
      assertThatThrownBy(() -> ks("MATCH {type: V1, as: x}, {type: Doc, as: x} RETURN x"))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("not in the same hierarchy");
    }

    @Test
    void twoRidsAreAStatementError() {
      assertThatThrownBy(() -> ks("MATCH {rid: #1:0, as: x}, {rid: #1:1, as: x} RETURN x"))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("cannot be of both RIDs");
    }

    @Test
    void twoBucketsAreAStatementError() {
      final String v1Bucket = database.getSchema().getType("V1").getBuckets(false).getFirst().getName();
      final String a1Bucket = database.getSchema().getType("A1").getBuckets(false).getFirst().getName();
      assertThatThrownBy(() -> ks("MATCH {bucket: " + v1Bucket + ", as: x}, {bucket: " + a1Bucket + ", as: x} RETURN x"))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("cannot be of both buckets");
    }

    private void assertForwardWalkReachesB(final String query) {
      try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
        final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
        assertThat(plan).contains("---->").doesNotContain("PREFETCH b").doesNotContain("<----");
      }
    }

    private List<Integer> ks(final String query) {
      final List<Integer> result = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext())
          result.add(rs.next().<Number>getProperty("k").intValue());
      }
      return result;
    }
  }

  /**
   * A MATCH node typed with a LIGHTWEIGHT edge type ({@code {type: R}}) emptied the whole result. A light edge keeps no record, so the type's record
   * count is 0, and the planner read that 0 as "no edge can match" and short-circuited to an empty plan.
   */
  // Regression: #14904
  @Nested
  class LightweightEdgeTypeAlias extends TestHelper {
    @BeforeEach
    void graph() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE A");
        database.command("sql", "CREATE VERTEX TYPE B");
        database.command("sql", "CREATE EDGE TYPE R LIGHTWEIGHT");
        database.command("sql", "CREATE EDGE TYPE H");
        // NOT DECLARED LIGHTWEIGHT, BUT HOLDING A LIGHT EDGE ONLY: ITS RECORD COUNT IS 0 TOO
        database.command("sql", "CREATE EDGE TYPE P");
        database.command("sql", "CREATE VERTEX A SET k = 1");
        database.command("sql", "CREATE VERTEX B SET k = 2");
        database.command("sql", "CREATE EDGE R FROM (SELECT FROM A) TO (SELECT FROM B)");
        database.command("sql", "CREATE EDGE H FROM (SELECT FROM A) TO (SELECT FROM B)");
        final MutableVertex a = database.iterateType("A", false).next().asVertex().modify();
        a.newLightEdge("P", database.iterateType("B", false).next().asVertex());
      });
    }

    @Test
    void edgeAliasTypedWithTheLightweightType() {
      assertThat(rows("MATCH {type: A, as: a}.outE('R'){type: R, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
          .containsExactly("1-2");
      assertThat(rows("MATCH {type: A, as: a}.outE(){type: R, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
          .containsExactly("1-2");
    }

    @Test
    void edgeAliasTypedWithALightEdgeOfANonLightweightType() {
      assertThat(rows("MATCH {type: A, as: a}.outE('P'){type: P, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
          .containsExactly("1-2");
    }

    @Test
    void lightweightTypeAsTheRoot() {
      assertThat(rows("MATCH {type: R, as: r} RETURN r.@out.k AS a, r.@in.k AS b")).containsExactly("1-2");
      assertThat(rows("MATCH {type: R, as: r, where: (true)} RETURN r.@out.k AS a, r.@in.k AS b")).containsExactly("1-2");
      assertThat(rows("MATCH {type: R, as: r}.inV(){as: b} RETURN r.@out.k AS a, b.k AS b")).containsExactly("1-2");
    }

    @Test
    void lightweightTypeInACartesianProduct() {
      assertThat(rows("MATCH {type: A, as: a}, {type: R, as: r} RETURN a.k AS a, r.@in.k AS b")).containsExactly("1-2");
    }

    @Test
    void answersLikeTheRegularEdgeType() {
      assertThat(rows("MATCH {type: A, as: a}.outE('R'){type: R, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
          .isEqualTo(rows("MATCH {type: A, as: a}.outE('H'){type: H, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"));
      assertThat(rows("MATCH {type: R, as: r} RETURN r.@out.k AS a, r.@in.k AS b"))
          .isEqualTo(rows("MATCH {type: H, as: r} RETURN r.@out.k AS a, r.@in.k AS b"));
    }

    @Test
    void aLightweightTypeIsNotPreferredAsTheRootOverALargeVertexType() {
      // MORE A VERTICES THAN THE PLANNER'S THRESHOLD, THE RANK AN UNKNOWN ESTIMATE TAKES: THE ROOT MUST STAY a, BECAUSE FETCHING
      // THE LIGHT EDGES OF R WALKS THE EDGE LISTS OF EVERY VERTEX
      database.transaction(() -> {
        for (int i = 0; i < 200; i++)
          database.newVertex("A").set("k", 100 + i).save();
      });
      final String query = "MATCH {type: A, as: a}.outE('R'){type: R, as: r} RETURN a.k AS a, r.@in.k AS b";
      try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("LIGHTWEIGHT EDGES");
      }
      assertThat(rows(query)).containsExactly("1-2");
    }

    @Test
    void anEmptyVertexTypeStillShortCircuits() {
      database.command("sql", "CREATE VERTEX TYPE Nothing");
      try (final ResultSet rs = database.query("sql", "EXPLAIN MATCH {type: A, as: a}-->{type: Nothing, as: n} RETURN a")) {
        assertThat(rs.getExecutionPlan().get().getSteps()).anyMatch(s -> s instanceof EmptyStep);
      }
    }

    private List<String> rows(final String query) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.getProperty("a") + "-" + r.getProperty("b"));
        }
      }
      out.sort(null);
      return out;
    }
  }
}
