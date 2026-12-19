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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A MATCH whose mandatory node names a type (or a bucket) with no record is known to match nothing, and the planner answered at once with
 * an empty result, skipping the {@code RETURN}. A scalar aggregate has to answer its one row over an empty input ({@code count(*)} is 0), as
 * it does on a SELECT of the empty type and on a MATCH of a type that holds records but whose pattern matches none: the statement answered
 * no row only because the type happened to be empty.
 */
class MatchAggregateOverEmptyTypeTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("Empty").createProperty("k", Integer.class);
    database.getSchema().createVertexType("Full").createProperty("k", Integer.class);
    database.getSchema().createEdgeType("E");
    database.transaction(() -> database.newVertex("Full").set("k", 1).save());
  }

  @Test
  void countOfAnEmptyTypeIsZero() {
    assertThat(rows("MATCH {type: Empty, as: n} RETURN count(*) AS c")).containsExactly("0");
  }

  @Test
  void countOfAnEmptyTypeWithAWhere() {
    assertThat(rows("MATCH {type: Empty, as: n, where: (k <= 2)} RETURN count(*) AS c")).containsExactly("0");
  }

  @Test
  void countOfAnEmptyBucket() {
    assertThat(rows("MATCH {bucket: Empty_0, as: n} RETURN count(*) AS c")).containsExactly("0");
  }

  @Test
  void countWhenTheEmptyNodeIsTheEndOfAHop() {
    assertThat(rows("MATCH {type: Full, as: a}-E->{type: Empty, as: n} RETURN count(*) AS c")).containsExactly("0");
  }

  @Test
  void countWhenTheEmptyNodeIsInAnotherPattern() {
    assertThat(rows("MATCH {type: Full, as: a}, {type: Empty, as: n} RETURN count(*) AS c")).containsExactly("0");
  }

  @Test
  void severalAggregatesAnswerOneRow() {
    assertThat(rows("MATCH {type: Empty, as: n} RETURN count(*) AS c, max(n.k) AS m, sum(n.k) AS s")).containsExactly("0,null,null");
  }

  @Test
  void theSameAnswerAsATypeThatHoldsRecordsButWhoseWhereMatchesNone() {
    assertThat(rows("MATCH {type: Full, as: n, where: (k > 5)} RETURN count(*) AS c")).containsExactly("0");
    assertThat(rows("MATCH {type: Empty, as: n} RETURN count(*) AS c")).isEqualTo(rows("select count(*) as c from Empty"));
  }

  @Test
  void aProjectionOrAGroupedAggregateOverAnEmptyTypeStillAnswersNoRow() {
    assertThat(rows("MATCH {type: Empty, as: n} RETURN n.k AS k")).isEmpty();
    assertThat(rows("MATCH {type: Empty, as: n} RETURN n.k AS k, count(*) AS c GROUP BY k")).isEmpty();
    assertThat(rows("MATCH {type: Empty, as: n} RETURN $elements")).isEmpty();
    assertThat(rows("MATCH {type: Empty, as: n} RETURN $matches")).isEmpty();
  }

  @Test
  void aNegativeSkipIsStillRefusedOverAnEmptyType() {
    assertThatThrownBy(() -> rows("MATCH {type: Empty, as: n} RETURN n.k AS k SKIP -1"))//
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("negative SKIP");
  }

  @Test
  void anOrderByPositionIsResolvedOverAnEmptyType() {
    assertThat(rows("MATCH {type: Empty, as: n} RETURN n.k AS k ORDER BY 1")).isEmpty();
    assertThat(rows("MATCH {type: Empty, as: n} RETURN count(*) AS c ORDER BY 1")).containsExactly("0");
  }

  /**
   * The RETURN is planned over the empty input too, so a RETURN the planner refuses over a type with records is refused the same way over
   * an empty one, instead of answering no row because the type happened to be empty.
   */
  @Test
  void aReturnRefusedOverATypeWithRecordsIsRefusedOverAnEmptyTypeToo() {
    for (final String type : new String[] { "Full", "Empty" }) {
      assertThatThrownBy(() -> rows("MATCH {type: " + type + ", as: n} RETURN $elements GROUP BY n"))//
          .as(type).isExactlyInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Cannot execute GROUP BY");
      assertThatThrownBy(() -> rows("MATCH {type: " + type + ", as: n} RETURN $elements ORDER BY 1"))//
          .as(type).isInstanceOf(CommandExecutionException.class).hasMessageContaining("ORDER BY position 1");
      assertThatThrownBy(() -> rows("MATCH {type: " + type + ", as: n} RETURN n.k AS k ORDER BY 2"))//
          .as(type).isInstanceOf(CommandExecutionException.class).hasMessageContaining("ORDER BY position 2");
    }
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
