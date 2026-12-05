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
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13840: {@code DISTINCT}, {@code count(DISTINCT ...)}, {@code collect(DISTINCT ...)}, grouping keys and {@code UNION} kept a FLOAT and
 * an INTEGER of the same value apart when the magnitude is above 2^53, although {@code =} reports them equal and Neo4j merges them. The key of
 * an integral double was its {@code long} only up to 2^53; every double from there up to 2^63 is an exact integer, so it is the {@code long}
 * of that value too.
 * <p>
 * 2^63 itself is not a {@code long}: {@code (long) 2^63} saturates to {@code Long.MAX_VALUE}, and {@code =} says the two differ (the exact
 * answer, unlike Neo4j's), so they stay two keys.
 */
class CypherDistinctNumericBeyond2Pow53Issue13840Test extends TestHelper {
  private static final String BILLION_BILLION = "1000000000000000000";

  @Test
  void aFloatAndAnIntegerOfTheSameValueAreOneValueToEveryDuplicateElimination() {
    assertThat(scalar("RETURN 1e18 = " + BILLION_BILLION + " AS v")).isEqualTo(true);

    assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [" + BILLION_BILLION + ", 1e18] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(rows("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN DISTINCT x")).hasSize(1);
    assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x WITH DISTINCT x RETURN count(*) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN size(collect(DISTINCT x)) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN sum(DISTINCT x) AS v")).isEqualTo(1e18);

    final List<Result> groups = rows("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN x, count(*) AS c");
    assertThat(groups).hasSize(1);
    assertThat((Object) groups.getFirst().getProperty("c")).isEqualTo(2L);

    assertThat(rows("RETURN 1e18 AS x UNION RETURN " + BILLION_BILLION + " AS x")).hasSize(1);
    assertThat(rows("RETURN 1e18 AS x UNION ALL RETURN " + BILLION_BILLION + " AS x")).hasSize(2);
  }

  @Test
  void theSameHoldsInsideListsAndMaps() {
    assertThat(scalar("UNWIND [[1e18], [" + BILLION_BILLION + "]] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [{a: 1e18}, {a: " + BILLION_BILLION + "}] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
  }

  @Test
  void storedValuesGroupLikeLiterals() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:N {v: 1e18}), (:N {v: " + BILLION_BILLION + "}), (:N {v: 1000000000000000001})"));

    assertThat(scalar("MATCH (n:N) RETURN count(DISTINCT n.v) AS v")).isEqualTo(2L);
    assertThat(rows("MATCH (n:N) RETURN n.v AS v, count(*) AS c")).hasSize(2);
    assertThat(rows("MATCH (n:N) RETURN DISTINCT n.v AS v")).hasSize(2);
  }

  @Test
  void theBoundariesOfTheRangeOfALong() {
    // the first doubles above the 2^53 cap, a power of two inside the range and both ends of the long range
    assertThat(scalar("UNWIND [9007199254740994.0, 9007199254740994] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [4611686018427387904.0, 4611686018427387904] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [-4611686018427387904.0, -4611686018427387904] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [-9223372036854775808.0, -9223372036854775808] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);

    // a long next to the double is not that double: the neighbours stay apart
    assertThat(scalar("UNWIND [4611686018427387904.0, 4611686018427387904, 4611686018427387905] AS x RETURN count(DISTINCT x) AS v"))
        .isEqualTo(2L);
    assertThat(scalar("UNWIND [1e18, 1000000000000000001] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
  }

  @Test
  void twoToTheSixtyThreeIsNotTheLargestLong() {
    // = is exact here: 2^63 is not Long.MAX_VALUE, so they are two values to DISTINCT as well
    assertThat(scalar("RETURN 9223372036854775807 = 9.223372036854775807E18 AS v")).isEqualTo(false);
    assertThat(scalar("UNWIND [9223372036854775807, 9.223372036854775807E18] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
    // beyond the range of a long a double is its own key
    assertThat(scalar("UNWIND [1e19, 1e19] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    assertThat(scalar("UNWIND [1e19, 2e19] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
    assertThat(scalar("UNWIND [-1e19, -1e19] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
  }

  @Test
  void theKeysOfTheTwoRepresentationsAreEqual() {
    assertThat(DistinctNumericKey.canonicalize(1e18)).isEqualTo(DistinctNumericKey.canonicalize(1_000_000_000_000_000_000L));
    assertThat(DistinctNumericKey.canonicalize(-0x1p63)).isEqualTo(DistinctNumericKey.canonicalize(Long.MIN_VALUE));
    assertThat(DistinctNumericKey.canonicalize(0x1p63)).isNotEqualTo(DistinctNumericKey.canonicalize(Long.MAX_VALUE));
    assertThat(DistinctNumericKey.canonicalize(1e300)).isEqualTo(DistinctNumericKey.canonicalize(1e300));
  }

  private Object scalar(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      final Result row = resultSet.next();
      return row.getProperty("v");
    }
  }

  private List<Result> rows(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      return resultSet.stream().toList();
    }
  }
}
