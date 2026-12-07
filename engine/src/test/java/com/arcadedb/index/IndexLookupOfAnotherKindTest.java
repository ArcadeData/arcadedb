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
import com.arcadedb.serializer.json.JSONArray;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index lookup of a value the key type cannot hold matches nothing, as the same predicate does without the index (#10541). The
 * check held only the scalar key classes, so on an index with at least one entry a LINK, BINARY, DURATION or ARRAY_OF_* key raised
 * ClassCastException or IllegalArgumentException for a string, a number, a boolean or a list (#14255). {@code p} is indexed,
 * {@code q} holds the same value and is not. LINK, BINARY and DURATION exist twice: with an LSM index, and prefixed with {@code H} with a
 * hash index, which goes through the same check (a hash index takes no ARRAY_OF_* key).
 */
class IndexLookupOfAnotherKindTest extends TestHelper {
  private static final String[][] TYPES = { { "Links", "LINK" }, { "Blobs", "BINARY" }, { "Spans", "DURATION" },
      { "Shorts", "ARRAY_OF_SHORTS" }, { "Ints", "ARRAY_OF_INTEGERS" }, { "Longs", "ARRAY_OF_LONGS" }, { "Floats", "ARRAY_OF_FLOATS" },
      { "Doubles", "ARRAY_OF_DOUBLES" } };
  private static final String[] PREFIXES = { "", "H" };
  private static final int       HASH_TYPES = 3;

  private RID target;

  @BeforeEach
  void fixture() {
    database.command("sql", "CREATE DOCUMENT TYPE Target");
    for (final String prefix : PREFIXES)
      for (final String[] type : types(prefix)) {
        final String name = prefix + type[0];
        database.command("sql", "CREATE DOCUMENT TYPE " + name);
        database.command("sql", "CREATE PROPERTY " + name + ".p " + type[1]);
        database.command("sql", "CREATE PROPERTY " + name + ".q " + type[1]);
        database.command("sql", "CREATE INDEX ON " + name + " (p) " + (prefix.isEmpty() ? "NOTUNIQUE" : "NOTUNIQUE_HASH"));
      }
    database.transaction(() -> {
      target = database.newDocument("Target").set("n", 1).save().getIdentity();
      for (final String prefix : PREFIXES) {
        database.newDocument(prefix + "Links").set("p", target).set("q", target).save();
        database.newDocument(prefix + "Blobs").set("p", new byte[] { 1, 2 }).set("q", new byte[] { 1, 2 }).save();
        database.command("sql", "INSERT INTO " + prefix + "Spans SET p = 'PT1H', q = 'PT1H'");
        if (!prefix.isEmpty())
          continue;
        database.newDocument(prefix + "Shorts").set("p", new short[] { 1, 2 }).set("q", new short[] { 1, 2 }).save();
        database.newDocument(prefix + "Ints").set("p", new int[] { 1, 2 }).set("q", new int[] { 1, 2 }).save();
        database.newDocument(prefix + "Longs").set("p", new long[] { 1, 2 }).set("q", new long[] { 1, 2 }).save();
        database.newDocument(prefix + "Floats").set("p", new float[] { 1.5F }).set("q", new float[] { 1.5F }).save();
        database.newDocument(prefix + "Doubles").set("p", new double[] { 1.5 }).set("q", new double[] { 1.5 }).save();
      }
    });
  }

  @Test
  void aValueOfAnotherKindMatchesNothingThroughTheIndexAsWithoutIt() {
    final Object[] strangers = { "junk", 5, 1.5, true, List.of("x"), Map.of("a", 1), new Date(0) };
    for (final String prefix : PREFIXES)
      for (final String[] t : types(prefix))
        for (final Object value : strangers)
          for (final String predicate : new String[] { "= :v", "> :v", "< :v", ">= :v", "<= :v", "IN [:v]" }) {
            final String type = prefix + t[0];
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
    for (final String prefix : PREFIXES) {
      assertThat(count("SELECT FROM " + prefix + "Links WHERE p = :v", target)).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Links WHERE p = :v", target.toString())).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Links WHERE p IN [:v]", target)).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Blobs WHERE p = :v", new byte[] { 1, 2 })).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Blobs WHERE p = :v", new byte[] { 1, 3 })).as(prefix).isZero();
      assertThat(count("SELECT FROM " + prefix + "Spans WHERE p = :v", "PT1H")).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Spans WHERE p = :v", "PT60M")).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Spans WHERE p = :v", "PT2H")).as(prefix).isZero();
      if (!prefix.isEmpty())
        continue;
      assertThat(count("SELECT FROM " + prefix + "Shorts WHERE p = :v", new short[] { 1, 2 })).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Ints WHERE p = :v", new int[] { 1, 2 })).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Longs WHERE p = :v", new long[] { 1, 2 })).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Floats WHERE p = :v", new float[] { 1.5F })).as(prefix).isEqualTo(1);
      assertThat(count("SELECT FROM " + prefix + "Doubles WHERE p = :v", new double[] { 1.5 })).as(prefix).isEqualTo(1);
    }
  }

  /**
   * The other forms the key conversion reads a LINK, a BINARY and an ARRAY_OF_* key from: an element of a subquery, a list of numbers
   * and a JSON array. Through the index they answer what the scan answers.
   */
  @Test
  void theOtherFormsOfAKeyAnswerAsWithoutTheIndex() {
    for (final String prefix : PREFIXES) {
      for (final String sql : new String[] { "SELECT FROM %sLinks WHERE %s IN (SELECT FROM Target)",
          "SELECT FROM %sLinks WHERE %s = (SELECT FROM Target)", "SELECT FROM %sLinks WHERE %s IN (SELECT @rid FROM Target)" })
        assertThat(count(sql.formatted(prefix, "p"), null)).as(sql + " " + prefix).isEqualTo(count(sql.formatted(prefix, "q"), null));

      final Object[][] operands = { { "Blobs", List.of(1, 2) }, { "Blobs", List.of(1, 3) }, { "Blobs", new JSONArray(List.of(1, 2)) },
          { "Blobs", List.of(1, 300) }, { "Blobs", List.of(1.5) }, { "Blobs", new Integer[] { 1, 2 } }, { "Shorts", List.of(1, 2) },
          { "Shorts", List.of(1, 100_000) }, { "Ints", List.of(1L << 40) }, { "Ints", List.of(1.5, 2) }, { "Ints", List.of(1.0, 2.0) },
          { "Ints", new double[] { 1.5, 2 } }, { "Longs", new float[] { 1.5F, 2 } }, { "Blobs", List.of(1.5, 2) }, { "Blobs", List.of(1.0, 2.0) }, { "Floats", List.of(1e300) },
          { "Ints", List.of(1, 2) }, { "Ints", new JSONArray(List.of(1, 2)) }, { "Ints", new Integer[] { 1, 2 } },
          { "Longs", List.of(1L, 2L) }, { "Longs", new JSONArray(List.of(1, 2)) }, { "Floats", List.of(1.5F) },
          { "Doubles", List.of(1.5) }, { "Doubles", new JSONArray(List.of(1.5)) } };
      for (final Object[] operand : operands) {
        if (!prefix.isEmpty() && !"Blobs".equals(operand[0]))
          continue;
        final String type = prefix + operand[0];
        final String message = type + " = " + operand[1] + " (" + operand[1].getClass().getSimpleName() + ")";
        assertThat(count("SELECT FROM " + type + " WHERE p = :v", operand[1])).as(message)
            .isEqualTo(count("SELECT FROM " + type + " WHERE q = :v", operand[1]));
      }
    }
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

  private static String[][] types(final String prefix) {
    return prefix.isEmpty() ? TYPES : Arrays.copyOf(TYPES, HASH_TYPES);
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
