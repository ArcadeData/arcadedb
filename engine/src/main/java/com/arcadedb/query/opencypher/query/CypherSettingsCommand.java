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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.ast.CypherAdminStatement;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.LocalSourceAccess;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * {@code SHOW SETTINGS} - the server's configuration, in the columns Neo4j answers it in.
 * <p>
 * The columns are Neo4j's: {@code name}, {@code value}, {@code startupValue}, {@code description}, {@code isDynamic},
 * {@code isExplicitlySet}, {@code defaultValue}, {@code validValues} and {@code isDeprecated}. A bare SHOW answers the
 * default ones - {@code name} and {@code value} - and a YIELD reaches the others, the same rule {@code SHOW TRANSACTIONS}
 * follows.
 * <p>
 * The settings are the server's, not the database's: a client written for Neo4j reads a server setting through this
 * statement - the neo4j JDBC driver reads the Bolt thread-pool size with it - so a server that has the setting to answer
 * with must answer it the way Neo4j does, in the columns a Neo4j client expects.
 * <p>
 * A setting whose value is a secret is published the way the server's own configuration dump publishes it, so reading the
 * settings cannot leak what the dump would not. Every user may run it, but {@code server.defaultDatabases} reads as
 * {@code "*****"} for anyone but the server administrator, as the server's own settings dump publishes it: it names the
 * server's databases, their users and groups.
 */
final class CypherSettingsCommand {
  /** The columns a bare {@code SHOW SETTINGS} answers, in Neo4j's order. */
  static final List<String> SHOW_DEFAULT_COLUMNS = List.of("name", "value", "isDynamic", "defaultValue", "description");
  /** Every column a YIELD reaches, in Neo4j's order. */
  static final List<String> SHOW_ALL_COLUMNS = List.of("name", "value", "isDynamic", "defaultValue", "description",
      "startupValue", "isExplicitlySet", "validValues", "isDeprecated");

  private final DatabaseInternal    database;
  private final String              query;
  private final Map<String, Object> parameters;

  CypherSettingsCommand(final DatabaseInternal database, final String query, final Map<String, Object> parameters) {
    this.database = database;
    this.query = query;
    this.parameters = parameters;
  }

  ResultSet execute(final CypherAdminStatement statement) {
    final InternalResultSet resultSet = new InternalResultSet();

    // A bare SHOW, or one with only a WHERE, answers Neo4j's default columns; YIELD reaches every column
    final boolean yielded = ShowCommandTail.hasYield(query);
    final List<String> columns = yielded ? SHOW_ALL_COLUMNS : SHOW_DEFAULT_COLUMNS;

    final SecurityDatabaseUser user = LocalSourceAccess.currentUser(database);
    final boolean administrator = user != null && user.isServerAdministrator();

    final List<List<Object>> rows = new ArrayList<>();
    for (final GlobalConfiguration setting : GlobalConfiguration.values()) {
      final List<Object> all = allColumns(setting, administrator);
      rows.add(yielded ? all : all.subList(0, SHOW_DEFAULT_COLUMNS.size()));
    }

    final ShowCommandTail.Table table = ShowCommandTail.apply(database, query, columns, rows, parameters);
    for (final List<Object> row : table.rows()) {
      final ResultInternal result = new ResultInternal();
      for (int i = 0; i < table.fields().size(); i++)
        result.setProperty(table.fields().get(i), i < row.size() ? row.get(i) : null);
      resultSet.add(result);
    }
    return resultSet;
  }

  /**
   * One row per setting, in the columns Neo4j answers it in. The name is the setting's key without the
   * {@code arcadedb.} prefix the engine declares it with, so a client that filters on a name finds the setting it is
   * looking for by the name it knows.
   */
  private static List<Object> allColumns(final GlobalConfiguration setting, final boolean administrator) {
    final String name = setting.getKey();
    final String key = name.startsWith(GlobalConfiguration.PREFIX) ? name.substring(GlobalConfiguration.PREFIX.length()) : name;

    // The value is published the way the server's own configuration dump publishes it, so a setting that holds a secret
    // reads as "*****" here rather than handing the secret out to a reader of the settings.
    final String published = String.valueOf(publishable(setting, setting.getValue(), administrator));
    final String publishedDefault = String.valueOf(publishable(setting, setting.getDefValue(), administrator));
    final String description = setting.getDescription() != null ? setting.getDescription() : "";
    final String validValues = setting.getAllowed() != null ?
        String.join(", ", setting.getAllowed().stream().map(String::valueOf).toList()) : "";

    return Arrays.asList(key,
        published,
        Boolean.FALSE,
        publishedDefault,
        description,
        published,
        setting.isChanged(),
        validValues,
        Boolean.FALSE);
  }

  /** The value as the server publishes it to this user: the same rule as {@code ServerControlPlane.publishableSettingValue}. */
  private static Object publishable(final GlobalConfiguration setting, final Object value, final boolean administrator) {
    if (setting == GlobalConfiguration.SERVER_DEFAULT_DATABASES && !administrator && value != null && !value.toString().isEmpty())
      return "*****";
    return setting.publishableValue(value);
  }
}
