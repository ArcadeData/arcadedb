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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13816: a stored localdatetime was equal to a zoned datetime with the same wall clock, while Neo4j 5.26 keeps
 * the two temporal types apart: a localdatetime never equals a datetime. The stored value was read as an instant in UTC
 * and compared by instant, so a filter on a timestamp column matched rows Neo4j does not match.
 */
class Issue13816LocalDateTimeVsZonedDateTimeTest {

  private static final String LOCAL = "localdatetime('2024-01-15T12:30:45')";
  private static final String ZONED = "datetime('2024-01-15T12:30:45')";

  /** The query helpers every nested class below uses. */
  abstract static class Queries extends TestHelper {
    protected Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Result r = rs.next();
        return r.getProperty("v");
      }
    }

    protected long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Result r = rs.next();
        return ((Number) r.getProperty("c")).longValue();
      }
    }

    protected List<String> names(final String query) {
      final List<String> names = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          names.add(r.getProperty("name"));
        }
      }
      return names;
    }
  }

  @Nested
  class StoredValues extends Queries {

    @Test
    void aStoredLocalDateTimeNeverEqualsAZonedDateTime() {
      database.getSchema().createVertexType("Event");
      database.transaction(() -> {
        database.newVertex("Event").set("name", "local", "at", LocalDateTime.of(2024, 1, 15, 12, 30, 45)).save();
        database.newVertex("Event").set("name", "zoned", "at", ZonedDateTime.of(2024, 1, 15, 12, 30, 45, 0, ZoneOffset.UTC)).save();
      });

      // Neo4j 5.26: a localdatetime and a datetime are two types, never equal
      assertThat(count("MATCH (e:Event) WHERE e.at = " + ZONED + " RETURN count(e) AS c")).isEqualTo(1);
      assertThat(count("MATCH (e:Event) WHERE e.at = " + LOCAL + " RETURN count(e) AS c")).isEqualTo(1);
      assertThat(names("MATCH (e:Event) WHERE e.at = " + ZONED + " RETURN e.name AS name")).containsExactly("zoned");
      assertThat(names("MATCH (e:Event) WHERE e.at = " + LOCAL + " RETURN e.name AS name")).containsExactly("local");

      // The two stored values against each other
      assertThat(single("MATCH (e:Event) WHERE e.name = 'local' WITH e.at AS at MATCH (f:Event) WHERE f.name = 'zoned' "
          + "RETURN at = f.at AS v")).isEqualTo(false);

      // A local datetime and a zoned datetime are not comparable either: the row of the local datetime is filtered out
      assertThat(count("MATCH (e:Event) WHERE e.at < datetime('2024-01-16T12:30:45') RETURN count(e) AS c")).isEqualTo(1);
    }

    @Test
    void aLocalDateTimeOfTheQueryStillNeverEqualsAZonedDateTime() {
      assertThat(single("RETURN " + LOCAL + " = " + ZONED + " AS v")).isEqualTo(false);
      assertThat(single("RETURN " + LOCAL + " <> " + ZONED + " AS v")).isEqualTo(true);
      assertThat(single("RETURN " + LOCAL + " = " + LOCAL + " AS v")).isEqualTo(true);
    }
  }

  @Nested
  class DeclaredDateTimeColumn extends Queries {

    @Test
    void aDeclaredDateTimeColumnStillComparesByInstant() {
      database.getSchema().createVertexType("Event").createProperty("at", Type.DATETIME);
      database.transaction(() -> {
        database.newVertex("Event").set("name", "a", "at", LocalDateTime.of(2024, 1, 1, 12, 0)).save();
        database.newVertex("Event").set("name", "b", "at", LocalDateTime.of(2024, 1, 1, 14, 0)).save();
      });

      // A DATETIME column holds an instant: it still meets a zoned datetime as one (issue #10200)
      assertThat(names("MATCH (e:Event) WHERE e.at > datetime('2024-01-01T13:00Z') RETURN e.name AS name")).containsExactly("b");
      assertThat(names("MATCH (e:Event) WHERE e.at = datetime('2024-01-01T13:00+01:00') RETURN e.name AS name")).containsExactly("a");
      assertThat(names("MATCH (e:Event) WHERE e.at = localdatetime('2024-01-01T14:00') RETURN e.name AS name")).containsExactly("b");
    }
  }
}
