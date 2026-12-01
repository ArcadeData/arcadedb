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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index lookup of a value the key type cannot hold matches nothing, as the same predicate does without the index (#10541). The
 * check held only the scalar key classes, so on an index with at least one entry a LINK, BINARY, DURATION or ARRAY_OF_* key raised
 * ClassCastException or IllegalArgumentException for a string, a number, a boolean or a list. {@code p} is indexed, {@code q} holds the
 * same value and is not.
 */
class IndexLookupOfAnotherKindTest extends TestHelper {
  private RID target;

  @BeforeEach
  void fixture() {
    database.command("sql", "CREATE DOCUMENT TYPE Target");
    for (final String[] type : new String[][] { { "Links", "LINK" }, { "Blobs", "BINARY" }, { "Spans", "DURATION" }, { "Ints", "ARRAY_OF_INTEGERS" },
        { "Doubles", "ARRAY_OF_DOUBLES" } }) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type[0]);
      database.command("sql", "CREATE PROPERTY " + type[0] + ".p " + type[1]);
      database.command("sql", "CREATE PROPERTY " + type[0] + ".q " + type[1]);
      database.command("sql", "CREATE INDEX ON " + type[0] + " (p) NOTUNIQUE");
    }
    database.transaction(() -> {
      target = database.newDocument("Target").set("n", 1).save().getIdentity();
      database.newDocument("Links").set("p", target).set("q", target).save();
      database.newDocument("Blobs").set("p", new byte[] { 1, 2 }).set("q", new byte[] { 1, 2 }).save();
      database.command("sql", "INSERT INTO Spans SET p = 'PT1H', q = 'PT1H'");
      database.newDocument("Ints").set("p", new int[] { 1, 2 }).set("q", new int[] { 1, 2 }).save();
      database.newDocument("Doubles").set("p", new double[] { 1.5 }).set("q", new double[] { 1.5 }).save();
    });
  }

  @Test
  void aValueOfAnotherKindMatchesNothingThroughTheIndexAsWithoutIt() {
    final Object[] strangers = { "junk", 5, 1.5, true, List.of("x"), Map.of("a", 1), new java.util.Date(0) };
    for (final String type : new String[] { "Links", "Blobs", "Spans", "Ints", "Doubles" })
      for (final Object value : strangers)
        for (final String predicate : new String[] { "= :v", "> :v", "< :v", ">= :v", "<= :v", "IN [:v]" }) {
          final String message = type + " p " + predicate + " with " + value.getClass().getSimpleName();
          if (!predicate.startsWith("=") && !predicate.startsWith("IN")) {
            // the scan orders a value of another kind against a key by a rule of its own: for a range only the absence of an error is pinned
            count("SELECT FROM " + type + " WHERE p " + predicate, value);
            continue;
          }
          assertThat(count("SELECT FROM " + type + " WHERE p " + predicate, value)).as(message)
              .isEqualTo(count("SELECT FROM " + type + " WHERE q " + predicate, value));
        }
  }

  @Test
  void theValuesTheKeyIsReadFromStillMatch() {
    assertThat(count("SELECT FROM Links WHERE p = :v", target)).isEqualTo(1);
    assertThat(count("SELECT FROM Links WHERE p = :v", target.toString())).isEqualTo(1);
    assertThat(count("SELECT FROM Links WHERE p IN [:v]", target)).isEqualTo(1);
    assertThat(count("SELECT FROM Blobs WHERE p = :v", new byte[] { 1, 2 })).isEqualTo(1);
    assertThat(count("SELECT FROM Blobs WHERE p = :v", new byte[] { 1, 3 })).isZero();
    assertThat(count("SELECT FROM Spans WHERE p = :v", "PT1H")).isEqualTo(1);
    assertThat(count("SELECT FROM Spans WHERE p = :v", "PT60M")).isEqualTo(1);
    assertThat(count("SELECT FROM Spans WHERE p = :v", "PT2H")).isZero();
    assertThat(count("SELECT FROM Ints WHERE p = :v", new int[] { 1, 2 })).isEqualTo(1);
    assertThat(count("SELECT FROM Ints WHERE p = :v", List.of(1, 2))).isEqualTo(1);
    assertThat(count("SELECT FROM Doubles WHERE p = :v", new double[] { 1.5 })).isEqualTo(1);
  }

  @Test
  void openCypherAnswersTheSameForADuration() {
    database.command("sql", "CREATE VERTEX TYPE Stay");
    database.command("sql", "CREATE PROPERTY Stay.p DURATION");
    database.command("sql", "CREATE INDEX ON Stay (p) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO Stay SET p = 'PT1H'"));

    for (final Object stranger : new Object[] { 5, "junk", true })
      try (final ResultSet result = database.query("opencypher", "MATCH (n:Stay) WHERE n.p = $v RETURN n", Map.of("v", stranger))) {
        assertThat(result.hasNext()).as("stranger %s", stranger).isFalse();
      }
  }

  private long count(final String sql, final Object value) {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("v", value);
    long count = 0;
    try (final ResultSet result = database.query("sql", sql, parameters)) {
      while (result.hasNext()) {
        result.next();
        ++count;
      }
    }
    return count;
  }
}
