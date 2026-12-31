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
package com.arcadedb.postgres;

import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Which placeholders of a statement are the count of a LIMIT, SKIP or OFFSET, and so a bigint (see {@link PostgresRowLimitParameterIT}). */
class PostgresRowLimitPlaceholderTest {
  @Test
  void onlyTheOperandOfARowLimitIsTaken() {
    assertThat(rowLimits("SELECT a FROM t LIMIT $1")).containsExactlyInAnyOrder(1);
    assertThat(rowLimits("select a from t limit\n  $2 offset $1")).containsExactlyInAnyOrder(1, 2);
    assertThat(rowLimits("SELECT a FROM t SKIP $3 LIMIT $4")).containsExactlyInAnyOrder(3, 4);
    assertThat(rowLimits("SELECT a FROM t WHERE a = $1 AND b > $2")).isEmpty();
    assertThat(rowLimits("SELECT a FROM t WHERE a = $1 LIMIT $2")).isEqualTo(Set.of(2));
    assertThat(rowLimits("SELECT 'LIMIT $1' AS a, $2 AS b")).as("inside a literal").isEmpty();
    assertThat(rowLimits("SELECT a FROM t -- LIMIT $1\nWHERE a = $2")).as("inside a comment").isEmpty();
    assertThat(rowLimits("SELECT a FROM t WHERE nolimit $1")).as("a name ending in limit").isEmpty();
    assertThat(rowLimits("SELECT a FROM t LIMIT 5")).isEmpty();
  }

  @Test
  void aCommentBetweenTheKeywordAndTheOperandIsSkipped() {
    assertThat(rowLimits("SELECT a FROM t LIMIT /* count */ $1")).containsExactly(1);
    assertThat(rowLimits("SELECT a FROM t LIMIT -- count\n$1 OFFSET /* x */ /* y */ $2"))
        .containsExactlyInAnyOrder(1, 2);
  }

  @Test
  void aKeywordInsideACommentIsNoKeyword() {
    assertThat(rowLimits("SELECT -- LIMIT\n$1 AS value")).isEmpty();
    assertThat(rowLimits("SELECT /* LIMIT */ $1 AS value")).isEmpty();
    assertThat(rowLimits("SELECT a FROM t LIMIT 5 -- OFFSET\nWHERE a = $1")).isEmpty();
    assertThat(rowLimits("SELECT a FROM t LIMIT (1) + $1")).isEmpty();
  }

  /** The SQL:2008 spelling of LIMIT the engine takes too: its count is the operand of FIRST / NEXT only right after FETCH. */
  @Test
  void theCountOfFetchFirstIsTaken() {
    assertThat(rowLimits("SELECT a FROM t OFFSET $1 ROWS FETCH FIRST $2 ROWS ONLY")).containsExactlyInAnyOrder(1, 2);
    assertThat(rowLimits("SELECT a FROM t fetch /* page */ next $1 row only")).containsExactly(1);
    assertThat(rowLimits("SELECT first $1, next $2 FROM t")).as("FIRST and NEXT with no FETCH before them").isEmpty();
    assertThat(rowLimits("SELECT a FROM t WHERE fetch = first + $1")).isEmpty();
    assertThat(rowLimits("SELECT fetch, first $1 FROM t")).as("FETCH is not the token right before FIRST").isEmpty();
  }

  /** The set is indexed by the placeholder number, which the statement text chooses: one no Bind can supply is left out of it. */
  @Test
  void aPlaceholderNoBindCanSupplyIsLeftOut() {
    assertThat(rowLimits("SELECT a FROM t LIMIT $" + PostgresNetworkExecutor.MAX_STATEMENT_PARAMETERS)).containsExactly(
        PostgresNetworkExecutor.MAX_STATEMENT_PARAMETERS);
    assertThat(rowLimits("SELECT a FROM t LIMIT $" + (PostgresNetworkExecutor.MAX_STATEMENT_PARAMETERS + 1))).isEmpty();
    assertThat(rowLimits("SELECT a FROM t LIMIT $99999999999999999999 OFFSET $1")).containsExactly(1);
  }

  private static Set<Integer> rowLimits(final String query) {
    return PostgresNetworkExecutor.rowLimitPlaceholders(query).stream().boxed().collect(Collectors.toSet());
  }
}
