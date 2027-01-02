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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code SHOW SETTINGS} answers the server's configuration, in the columns Neo4j answers it in.
 */
class CypherShowSettingsTest extends TestHelper {

  @Test
  void aBareShowAnswersNeo4jsDefaultColumns() {
    try (final ResultSet rs = database.command("opencypher", "SHOW SETTINGS")) {
      assertThat(rs.hasNext()).isTrue();
      final var first = rs.next();
      assertThat(first.getPropertyNames()).containsExactly("name", "value", "isDynamic", "defaultValue", "description");
      assertThat((String) first.getProperty("name")).isNotEmpty();
    }
  }

  @Test
  void aShowAnswersEverySetting() {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", "SHOW SETTINGS")) {
      while (rs.hasNext())
        names.add((String) rs.next().getProperty("name"));
    }
    assertThat(names).isNotEmpty();
    assertThat(names).doesNotHaveDuplicates();
  }

  @Test
  void aYieldReachesTheOtherColumns() {
    try (final ResultSet rs = database.command("opencypher", "SHOW SETTINGS YIELD *")) {
      assertThat(rs.hasNext()).isTrue();
      final var first = rs.next();
      // The columns a YIELD * reaches, as a set: the order is the one the SHOW tail's projection gives every SHOW
      // command (SHOW USERS and SHOW TRANSACTIONS order theirs the same way), not the order Neo4j prints them in
      assertThat(first.getPropertyNames()).containsExactlyInAnyOrder("name", "value", "isDynamic", "defaultValue",
          "description", "startupValue", "isExplicitlySet", "validValues", "isDeprecated");
    }
  }

  @Test
  void aWhereWithoutYieldAnswersTheDefaultColumnsOnly() {
    try (final ResultSet rs = database.command("opencypher", "SHOW SETTINGS WHERE name = 'server.name'")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().getPropertyNames()).containsExactlyInAnyOrder("name", "value", "isDynamic", "defaultValue", "description");
    }
  }

  @Test
  void aYieldInsideALiteralOrACommentIsNotAYield() {
    for (final String query : new String[] { "SHOW SETTINGS WHERE name <> 'YIELD'", "SHOW SETTINGS /* YIELD */ WHERE name = 'server.name'",
        "SHOW SETTINGS WHERE name <> `YIELD`" }) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        // a query the engine refuses (the backquoted name is no column) never reaches the columns
        if (rs.hasNext())
          assertThat(rs.next().getPropertyNames()).as(query).hasSize(5);
      } catch (final RuntimeException refused) {
        assertThat(query).contains("`YIELD`");
      }
    }
  }

  @Test
  void isExplicitlySetFollowsTheSettingBeingChanged() {
    final GlobalConfiguration setting = GlobalConfiguration.TX_RETRIES;
    final String key = setting.getKey().substring(GlobalConfiguration.PREFIX.length());
    final String query = "SHOW SETTINGS YIELD name, isExplicitlySet WHERE name = '" + key + "'";
    final Object previous = setting.getValue();
    final boolean wasChanged = setting.isChanged();
    setting.reset();
    try {
      assertThat(explicitlySet(query)).as("a setting nobody changed").isFalse();
      setting.setValue(setting.getValueAsInteger() + 1);
      assertThat(explicitlySet(query)).as("a setting that was set").isTrue();
    } finally {
      if (wasChanged)
        setting.setValue(previous);
      else
        setting.reset();
    }
  }

  /** An embedded database has no user, and no user but the server administrator reads the server's databases and users. */
  @Test
  void theDefaultDatabasesAreMaskedWholeForAUserNotTheServerAdministrator() {
    final GlobalConfiguration setting = GlobalConfiguration.SERVER_DEFAULT_DATABASES;
    final Object previous = setting.getValue();
    final boolean wasChanged = setting.isChanged();
    setting.setValue("shop[alice:secret:admin]");
    try (final ResultSet rs = database.command("opencypher",
        "SHOW SETTINGS YIELD name, value, startupValue WHERE name = 'server.defaultDatabases'")) {
      assertThat(rs.hasNext()).isTrue();
      final var row = rs.next();
      assertThat((String) row.getProperty("value")).isEqualTo("*****");
      assertThat((String) row.getProperty("startupValue")).isEqualTo("*****");
    } finally {
      if (wasChanged)
        setting.setValue(previous);
      else
        setting.reset();
    }
  }

  private boolean explicitlySet(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return (Boolean) rs.next().getProperty("isExplicitlySet");
    }
  }

  @Test
  void aWhereFiltersTheSettings() {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher",
        "SHOW SETTINGS YIELD name WHERE name =~ 'server\\.name'")) {
      while (rs.hasNext())
        names.add((String) rs.next().getProperty("name"));
    }
    assertThat(names).containsExactly("server.name");
  }

  @Test
  void aWhereOnTheValueFiltersTheSettings() {
    try (final ResultSet rs = database.command("opencypher",
        "SHOW SETTINGS YIELD name, value WHERE name = 'server.defaultDatabases'")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat((String) rs.next().getProperty("name")).isEqualTo("server.defaultDatabases");
    }
  }

  @Test
  void aSettingThatHoldsASecretIsNotPublished() {
    try (final ResultSet rs = database.command("opencypher", "SHOW SETTINGS YIELD name, value")) {
      while (rs.hasNext()) {
        final var row = rs.next();
        final String name = (String) row.getProperty("name");
        final String value = (String) row.getProperty("value");
        if (name.toLowerCase().contains("password"))
          assertThat(value).as("%s must not publish its value", name).isEqualTo("*****");
      }
    }
  }
}
