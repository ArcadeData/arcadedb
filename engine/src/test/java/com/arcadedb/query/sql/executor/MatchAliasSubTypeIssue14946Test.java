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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14946: an alias of a SQL MATCH typed with a type on one occurrence and with its super type on another was refused as
 * "not in the same hierarchy". Both constraints hold on the narrower type, so the alias takes that one. Two unrelated types, two
 * buckets or two RIDs on one alias stay refused, as a statement error (issue #13196).
 */
class MatchAliasSubTypeIssue14946Test extends TestHelper {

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
