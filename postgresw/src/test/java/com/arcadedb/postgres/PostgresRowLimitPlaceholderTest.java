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

import static org.assertj.core.api.Assertions.assertThat;

/** Which placeholders of a statement are the count of a LIMIT, SKIP or OFFSET, and so a bigint (see {@link PostgresRowLimitParameterIT}). */
class PostgresRowLimitPlaceholderTest {
  @Test
  void onlyTheOperandOfARowLimitIsTaken() {
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t LIMIT $1")).containsExactlyInAnyOrder(1);
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("select a from t limit\n  $2 offset $1")).containsExactlyInAnyOrder(1, 2);
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t SKIP $3 LIMIT $4")).containsExactlyInAnyOrder(3, 4);
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t WHERE a = $1 AND b > $2")).isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t WHERE a = $1 LIMIT $2")).isEqualTo(Set.of(2));
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT 'LIMIT $1' AS a, $2 AS b")).as("inside a literal").isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t -- LIMIT $1\nWHERE a = $2")).as("inside a comment").isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t WHERE nolimit $1")).as("a name ending in limit").isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t LIMIT 5")).isEmpty();
  }

  @Test
  void aCommentBetweenTheKeywordAndTheOperandIsSkipped() {
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t LIMIT /* count */ $1")).containsExactly(1);
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t LIMIT -- count\n$1 OFFSET /* x */ /* y */ $2"))
        .containsExactlyInAnyOrder(1, 2);
  }

  @Test
  void aKeywordInsideACommentIsNoKeyword() {
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT -- LIMIT\n$1 AS value")).isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT /* LIMIT */ $1 AS value")).isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t LIMIT 5 -- OFFSET\nWHERE a = $1")).isEmpty();
    assertThat(PostgresNetworkExecutor.rowLimitPlaceholders("SELECT a FROM t LIMIT (1) + $1")).isEmpty();
  }
}
