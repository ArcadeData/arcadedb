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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14095: the hop bounds of a variable-length relationship and of a quantified path pattern are 64-bit integers in Cypher, but were
 * read with {@code Integer.parseInt}: {@code [*1..9223372036854775807]}, the usual spelling of "no upper bound" for a query
 * builder, failed the whole statement with a {@code NumberFormatException}. A bound past the int range is now read as
 * {@code Integer.MAX_VALUE}: no path is that long, so a maximum of that size is unbounded and a minimum of that size matches
 * nothing.
 */
class CypherHopBoundBeyondIntIssue14095Test {
  private static final String LONG_MAX = "9223372036854775807";
  private static final String PAST_INT = "2147483648";

  private Database database;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/cypher-hop-bound-beyond-int").create();
    database.command("opencypher", "CREATE (:A)-[:T]->(:B)-[:T]->(:C)").close();
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  private long count(final String pattern) {
    try (final ResultSet rs = database.query("opencypher", "MATCH " + pattern + " RETURN count(*) AS c")) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  @Test
  void maximumSpelledAsTheLargestLongIsUnbounded() {
    assertThat(count("(a:A)-[*1.." + LONG_MAX + "]->(b)")).isEqualTo(2);
    assertThat(count("(a:A)-[*.." + LONG_MAX + "]->(b)")).isEqualTo(2);
    assertThat(count("(a:A)-[*0.." + PAST_INT + "]->(b)")).isEqualTo(3);
  }

  @Test
  void minimumAndExactLengthPastTheIntRangeMatchNothing() {
    assertThat(count("(a:A)-[*" + PAST_INT + "]->(b)")).isZero();
    assertThat(count("(a:A)-[*" + PAST_INT + "..]->(b)")).isZero();
    assertThat(count("(a:A)-[*" + LONG_MAX + "]->(b)")).isZero();
    assertThat(count("(a:A)-[*" + LONG_MAX + ".." + LONG_MAX + "]->(b)")).isZero();
  }

  @Test
  void boundsInsideTheIntRangeAreUnchanged() {
    assertThat(count("(a:A)-[*1..2147483647]->(b)")).isEqualTo(2);
    assertThat(count("(a:A)-[*2]->(b)")).isEqualTo(1);
    assertThat(count("(a:A)-[*3..]->(b)")).isZero();
  }

  @Test
  void quantifiedPathBoundsPastTheIntRange() {
    assertThat(count("(a:A)((x)-->(y)){1," + LONG_MAX + "}(z)")).isEqualTo(2);
    assertThat(count("(a:A)((x)-->(y)){" + PAST_INT + ",}(z)")).isZero();
  }
}
