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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13761: an indexed openCypher {@code count(*)} reads the range once. The deciding pass and the sequential
 * execution used to each call {@link PhysicalOrderRidFetcher#start}.
 */
class CypherRangeReadOnceIssue13761Test extends TestHelper {
  private static final int VERTICES = 400;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.a INTEGER");
    database.command("sql", "CREATE PROPERTY V.b INTEGER");
    database.command("sql", "CREATE INDEX ON V (a) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        database.newVertex("V").set("a", i, "b", i).save();
    });
  }

  @Test
  void anIndexedCountReadsTheRangeOnce() {
    final int[] starts = new int[1];
    PhysicalOrderRidFetcher.countedStarts.set(starts);
    try (final ResultSet rs = database.query("opencypher", "MATCH (v:V) WHERE v.a < 20 RETURN count(*) AS c")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat((Object) rs.next().getProperty("c")).isEqualTo(20L);
      assertThat(rs.hasNext()).isFalse();
    } finally {
      PhysicalOrderRidFetcher.countedStarts.remove();
    }
    assertThat(starts[0]).isEqualTo(1);

    try (final ResultSet rs = database.query("opencypher", "PROFILE MATCH (v:V) WHERE v.a < 20 RETURN count(*) AS c")) {
      while (rs.hasNext())
        rs.next();
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("served in physical order").doesNotContain("[parallel]");
    }
  }
}
