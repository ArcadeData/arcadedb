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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14658 (tracked by #15380): a numeric property compared with a DATETIME reads the number as epoch milliseconds on the scan
 * (issue #10560), so {@code v = date(100)} matches the record holding 100 whatever the numeric type is. The index answered it only
 * for a LONG key, the one numeric conversion that reads a date, and found nothing for BYTE, SHORT, INTEGER, FLOAT, DOUBLE and
 * DECIMAL keys. The LONG key matched by truncating the datetime to its millisecond, so a datetime with a fraction of a millisecond
 * matched there while the exact comparison of the scan does not.
 * <p>
 * The guarantee is the differential: one type with an index and one identical type without, every numeric property type, every
 * predicate shape and datetime operands that fall on a key, between two keys, below every key and past the range of the narrow
 * types. The scan answers are asserted too, so the differential cannot pass by both sides answering nothing.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class NumericKeyDateTimeOperandTest extends TestHelper {
  private static final List<String> NUMERIC_TYPES = List.of("BYTE", "SHORT", "INTEGER", "LONG", "FLOAT", "DOUBLE", "DECIMAL");

  /** Datetime operands against the stored keys 100 (id 1) and 120 (id 2), read as epoch milliseconds by the scan. */
  private static final Map<String, Object> OPERANDS = new LinkedHashMap<>();

  static {
    OPERANDS.put("LocalDateTime 100ms", LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100_000_000));
    OPERANDS.put("Date 120ms", new Date(120));
    OPERANDS.put("LocalDateTime 50ms", LocalDateTime.of(1970, 1, 1, 0, 0, 0, 50_000_000));
    // between 100 and 101 milliseconds: no key equals it, 100 is below it and 120 above it
    OPERANDS.put("LocalDateTime 100ms+500ns", LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100_000_500));
    // past the range of a BYTE, a SHORT and an INTEGER key: above every key they can hold
    OPERANDS.put("LocalDateTime 2020", LocalDateTime.of(2020, 1, 1, 0, 0));
  }

  private static final List<String> SQL_PREDICATES = List.of("v = :x", "v IN [:x]", "v IN [:x, 120]", "v > :x", "v >= :x", "v < :x",
      "v <= :x", "v BETWEEN :x AND 1000", "v BETWEEN 0 AND :x", "v > :x AND v < 1000");

  private static final List<String> CYPHER_PREDICATES = List.of("n.v = $x", "n.v IN [$x]", "n.v > $x", "n.v >= $x", "n.v < $x",
      "n.v <= $x");

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "NOTUNIQUE", "UNIQUE", "NOTUNIQUE_HASH" })
  void aDateTimeOperandAnswersWithTheIndexAsWithoutIt(final String indexKind) {
    createTypes(indexKind);

    final List<String> differences = new ArrayList<>();
    for (final String type : NUMERIC_TYPES)
      for (final Map.Entry<String, Object> operand : OPERANDS.entrySet()) {
        final Map<String, Object> parameters = Map.of("x", operand.getValue());
        for (final String predicate : SQL_PREDICATES) {
          // a HASH index answers no range, the planner reads the type instead: nothing to compare there
          if (indexKind.endsWith("_HASH") && !predicate.startsWith("v = ") && !predicate.startsWith("v IN "))
            continue;
          compare(differences, "sql", type, predicate, operand.getKey(), parameters, "SELECT id FROM %s WHERE " + predicate);
        }
        for (final String predicate : CYPHER_PREDICATES)
          compare(differences, "opencypher", type, predicate, operand.getKey(), parameters,
              "MATCH (n:%s) WHERE " + predicate + " RETURN n.id AS id");
      }

    assertThat(differences).as("cases where the indexed type and the one without the index answer differently on %s "
        + "(language | type | predicate | operand | with the index | without the index)", indexKind).isEmpty();
  }

  /** What the scan answers, the rule of #10560 that the index has to follow: the number is a count of epoch milliseconds, exactly. */
  @Test
  void theScanReadsTheNumberAsExactEpochMilliseconds() {
    createTypes("NOTUNIQUE");

    for (final String type : NUMERIC_TYPES) {
      for (final String prefix : new String[] { "I_", "N_" }) {
        final String target = prefix + type;
        assertThat(sql("SELECT id FROM " + target + " WHERE v = date(100)", Map.of())).as("%s = date(100)", target).isEqualTo("rows [1]");
        assertThat(sql("SELECT id FROM " + target + " WHERE v IN [date(100)]", Map.of())).as("%s IN [date(100)]", target)
            .isEqualTo("rows [1]");
        assertThat(sql("SELECT id FROM " + target + " WHERE v > date(50)", Map.of())).as("%s > date(50)", target).isEqualTo("rows [1, 2]");
        assertThat(sql("SELECT id FROM " + target + " WHERE v <= date(100)", Map.of())).as("%s <= date(100)", target).isEqualTo("rows [1]");
        assertThat(sql("SELECT id FROM " + target + " WHERE v = '1970-01-01 00:00:00.100'.asDateTime()", Map.of()))
            .as("%s = '1970-01-01 00:00:00.100'.asDateTime()", target).isEqualTo("rows [1]");

        final Object between = OPERANDS.get("LocalDateTime 100ms+500ns");
        assertThat(sql("SELECT id FROM " + target + " WHERE v = :x", Map.of("x", between))).as("%s = 100ms+500ns", target)
            .isEqualTo("rows []");
        assertThat(sql("SELECT id FROM " + target + " WHERE v < :x", Map.of("x", between))).as("%s < 100ms+500ns", target)
            .isEqualTo("rows [1]");
        assertThat(sql("SELECT id FROM " + target + " WHERE v > :x", Map.of("x", between))).as("%s > 100ms+500ns", target)
            .isEqualTo("rows [2]");

        final Object far = OPERANDS.get("LocalDateTime 2020");
        assertThat(sql("SELECT id FROM " + target + " WHERE v < :x", Map.of("x", far))).as("%s < 2020", target).isEqualTo("rows [1, 2]");
        assertThat(sql("SELECT id FROM " + target + " WHERE v >= :x", Map.of("x", far))).as("%s >= 2020", target).isEqualTo("rows []");
      }
    }
  }

  /**
   * A fractional key against a datetime with a fraction of a millisecond: the datetime reads as the exact decimal 100.000500, which a
   * FLOAT or DOUBLE key cannot hold, while the scan compares the binary value of the key with it exactly. The index has to answer as
   * the scan does, also through the index target ({@code FROM index:...}), where the key is the only thing there is to compare.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "NOTUNIQUE", "UNIQUE" })
  void aFractionalKeyAnswersAgainstASubMillisecondDateTimeAsTheScanDoes(final String indexKind) {
    final List<String> types = List.of("FLOAT", "DOUBLE", "DECIMAL");
    for (final String type : types) {
      for (final String prefix : new String[] { "I_", "N_" }) {
        database.command("sql", "CREATE VERTEX TYPE " + prefix + type).close();
        database.command("sql", "CREATE PROPERTY " + prefix + type + ".id INTEGER").close();
        database.command("sql", "CREATE PROPERTY " + prefix + type + ".v " + type).close();
      }
      database.command("sql", "CREATE INDEX ON I_" + type + " (v) " + indexKind).close();
      database.transaction(() -> {
        for (final String prefix : new String[] { "I_", "N_" }) {
          database.command("sql", "INSERT INTO " + prefix + type + " SET id = 1, v = 100").close();
          database.command("sql", "INSERT INTO " + prefix + type + " SET id = 2, v = 100.0005").close();
          database.command("sql", "INSERT INTO " + prefix + type + " SET id = 3, v = 101").close();
        }
      });
    }

    final List<String> differences = new ArrayList<>();
    for (final Object operand : new Object[] { LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100_000_500),
        LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100_000_499) }) {
      final Map<String, Object> parameters = Map.of("x", operand);
      for (final String type : types) {
        for (final String predicate : SQL_PREDICATES)
          compare(differences, "sql", type, predicate, operand.toString(), parameters, "SELECT id FROM %s WHERE " + predicate);

        // the index target: the same predicates on the key, against the scan of the type without the index
        final String index = "index:`I_" + type + "[v]`";
        for (final String[] keyed : new String[][] { { "key = :x", "v = :x" }, { "key > :x", "v > :x" }, { "key >= :x", "v >= :x" },
            { "key < :x", "v < :x" }, { "key <= :x", "v <= :x" }, { "key BETWEEN :x AND 1000", "v BETWEEN :x AND 1000" },
            { "key BETWEEN 0 AND :x", "v BETWEEN 0 AND :x" } }) {
          final String indexed = run("sql", "SELECT rid.id AS id FROM " + index + " WHERE " + keyed[0], parameters);
          final String scanned = run("sql", "SELECT id FROM N_" + type + " WHERE " + keyed[1], parameters);
          if (!indexed.equals(scanned))
            differences.add("index target | " + type + " | " + keyed[0] + " | " + operand + " | " + indexed + " | " + scanned);
        }
      }
    }

    assertThat(differences).as("cases where the index and the scan answer differently on %s "
        + "(language | type | predicate | operand | with the index | without the index)", indexKind).isEmpty();
  }

  /** The differential is worth something only if the indexed types are read through their index. */
  @Test
  void theIndexedTypesAreReadThroughTheirIndex() {
    createTypes("NOTUNIQUE");

    for (final String type : NUMERIC_TYPES)
      for (final String predicate : new String[] { "v = date(100)", "v > date(50)", "v IN [date(100)]" })
        try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM I_" + type + " WHERE " + predicate)) {
          assertThat(rs.next().<String>getProperty("executionPlanAsString")).as("plan of %s on %s", predicate, type)
              .contains("FETCH FROM INDEX");
        }
  }

  private void createTypes(final String indexKind) {
    for (final String type : NUMERIC_TYPES) {
      for (final String prefix : new String[] { "I_", "N_" }) {
        database.command("sql", "CREATE VERTEX TYPE " + prefix + type).close();
        database.command("sql", "CREATE PROPERTY " + prefix + type + ".id INTEGER").close();
        database.command("sql", "CREATE PROPERTY " + prefix + type + ".v " + type).close();
      }
      database.command("sql", "CREATE INDEX ON I_" + type + " (v) " + indexKind).close();
      database.transaction(() -> {
        for (final String prefix : new String[] { "I_", "N_" }) {
          database.command("sql", "INSERT INTO " + prefix + type + " SET id = 1, v = 100").close();
          database.command("sql", "INSERT INTO " + prefix + type + " SET id = 2, v = 120").close();
        }
      });
    }
  }

  private void compare(final List<String> differences, final String language, final String type, final String predicate,
      final String operand, final Map<String, Object> parameters, final String template) {
    final String indexed = run(language, String.format(template, "I_" + type), parameters);
    final String scanned = run(language, String.format(template, "N_" + type), parameters);
    if (!indexed.equals(scanned))
      differences.add(language + " | " + type + " | " + predicate + " | " + operand + " | " + indexed + " | " + scanned);
  }

  private String sql(final String query, final Map<String, Object> parameters) {
    return run("sql", query, parameters);
  }

  /** The ids the query answers, sorted, or the class of the exception at the bottom of what it threw. */
  private String run(final String language, final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query(language, query, parameters)) {
      final List<String> ids = new ArrayList<>();
      while (rs.hasNext())
        ids.add(String.valueOf(rs.next().<Object>getProperty("id")));
      Collections.sort(ids);
      return "rows " + ids;
    } catch (final Throwable e) {
      Throwable root = e;
      while (root.getCause() != null)
        root = root.getCause();
      return root.getClass().getSimpleName();
    }
  }
}
