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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An {@link OffsetDateTime} parameter finds through an index the record it finds without one when
 * {@code arcadedb.dateTimeImplementation} is a {@link java.util.Date} or a {@link java.util.Calendar}.
 */
class OffsetDateTimeAsDateKeyTest extends TestHelper {

  @AfterEach
  void resetImplementation() {
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.reset();
  }

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({ "java.util.Date, NOTUNIQUE", "java.util.Date, NOTUNIQUE_HASH", "java.util.Calendar, NOTUNIQUE",
      "java.util.Calendar, NOTUNIQUE_HASH" })
  void anOffsetDateTimeFindsTheRecordThroughTheIndex(final String implementation, final String index) throws Exception {
    final Class<?> javaClass = Class.forName(implementation);
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(javaClass);
    ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(javaClass);
    for (final String name : List.of("Indexed", "Plain")) {
      database.command("sql", "CREATE DOCUMENT TYPE " + name).close();
      database.command("sql", "CREATE PROPERTY " + name + ".v DATETIME").close();
    }
    database.command("sql", "CREATE INDEX ON Indexed (v) " + index).close();
    database.transaction(() -> {
      for (final String name : List.of("Indexed", "Plain"))
        database.command("sql", "INSERT INTO " + name + " SET v = ?", LocalDateTime.parse("2026-01-01T10:00:00.123")).close();
    });

    final OffsetDateTime sameInstant = OffsetDateTime.parse("2026-01-01T05:00:00.123-05:00");
    for (final String condition : List.of("v = ?", "v >= ?", "v <= ?", "v IN [?]")) {
      assertThat(count("Plain", condition, sameInstant)).as("no index: " + condition).isOne();
      assertThat(count("Indexed", condition, sameInstant)).as("index: " + condition).isOne();
    }
  }

  private long count(final String name, final String condition, final Object value) {
    try (final ResultSet rows = database.query("sql", "SELECT count(@rid) AS n FROM " + name + " WHERE " + condition, value)) {
      return rows.next().<Long>getProperty("n");
    }
  }
}
