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
package com.arcadedb.function.sql.math;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The condition of {@code eval()} is text parsed while the statement runs, so the statement around it never lists what the text
 * holds. A condition reads: it answers a value and may hold a query, but a statement of it that writes is refused, and nothing is
 * written.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SQLFunctionEvalReadOnlyConditionTest extends TestHelper {

  @BeforeEach
  void createItems() {
    database.getSchema().createDocumentType("Item");
    database.transaction(() -> {
      database.newDocument("Item").set("n", 1).save();
      database.newDocument("Item").set("n", 2).save();
    });
    // THE ROUTES THAT ANSWER A QUERY RUN IT INSIDE A TRANSACTION OF THEIR OWN: WITHOUT ONE A WRITE IS NOT ALLOWED TO START
    database.begin();
  }

  private long count(final String type) {
    return database.countType(type, true);
  }

  @Test
  void aConditionThatInsertsIsRefusedOnTheQueryPath() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT eval('(INSERT INTO Item SET n = 3) IS NOT NULL') AS v")) {
        rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot contain a statement that writes");
    assertThat(count("Item")).isEqualTo(2);
  }

  @Test
  void aConditionThatUpdatesOrDeletesIsRefusedOnTheQueryPath() {
    for (final String statement : new String[] { "UPDATE Item SET n = 9", "DELETE FROM Item", "TRUNCATE TYPE Item UNSAFE" })
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT eval('(" + statement + ") IS NOT NULL') AS v")) {
          rs.next();
        }
      }).as(statement).isInstanceOf(CommandSQLParsingException.class);

    assertThat(count("Item")).isEqualTo(2);
    try (final ResultSet rs = database.query("sql", "SELECT FROM Item WHERE n = 9")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void aConditionThatWritesIsRefusedPerRecordToo() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT n, eval('(DELETE FROM Item WHERE n = 1) IS NOT NULL') AS v FROM Item")) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class);
    assertThat(count("Item")).isEqualTo(2);
  }

  @Test
  void aConditionThatWritesIsRefusedOnTheCommandPathToo() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT eval('(DELETE FROM Item) IS NOT NULL') AS v")) {
        rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class);
    assertThat(count("Item")).isEqualTo(2);
  }

  @Test
  void aWriteNestedInAQueryOfTheConditionIsRefused() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT eval('(SELECT FROM (DELETE FROM Item)) IS NOT NULL') AS v")) {
        rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class);
    assertThat(count("Item")).isEqualTo(2);
  }

  @Test
  void aConditionThatWritesIsRefusedFromOpenCypherToo() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher", "RETURN sql.eval('(DELETE FROM Item) IS NOT NULL') AS v")) {
        rs.next();
      }
    }).hasMessageContaining("cannot contain a statement that writes");
    assertThat(count("Item")).isEqualTo(2);
  }

  @Test
  void aConditionThatOnlyReadsIsAnswered() {
    try (final ResultSet rs = database.query("sql", "SELECT eval('(SELECT count(*) AS c FROM Item) IS NOT NULL') AS v")) {
      assertThat(rs.next().<Boolean>getProperty("v")).isTrue();
    }
    try (final ResultSet rs = database.query("sql", "SELECT n, eval('n > 1') AS v FROM Item ORDER BY n")) {
      assertThat(rs.next().<Boolean>getProperty("v")).isFalse();
      assertThat(rs.next().<Boolean>getProperty("v")).isTrue();
    }
    assertThat(count("Item")).isEqualTo(2);
  }
}
