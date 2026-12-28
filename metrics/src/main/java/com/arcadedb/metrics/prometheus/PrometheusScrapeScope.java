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
package com.arcadedb.metrics.prometheus;

import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.HashMap;
import java.util.Map;
import java.util.logging.Level;

/**
 * Reduces a scrape in the Prometheus text format to what one user may see: a series labelled with a database ({@code db} or
 * {@code database}) is kept only when the user may access that database, and one also labelled with a type only when it may
 * read that type. Series with no database label, the figures of the server and of the JVM, are kept as they are. A database
 * that is not open is never opened: its types cannot be asked, so its typed series are left out. One instance per scrape.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PrometheusScrapeScope {
  /** The {@code type} label of this meter is the kind of statement, not a schema type. */
  private static final String STATEMENT_METER_PREFIX = "arcadedb_query_duration";
  /** The database label of the series every database shares. */
  private static final String SHARED_DATABASE        = "*";
  /** The meters of the time series reads, where {@value #EXPRESSION_TYPE} stands for a read whose types are not one. */
  private static final String TIMESERIES_METER_PREFIX = "arcadedb_timeseries_read";
  private static final String EXPRESSION_TYPE         = "(expression)";

  private final ArcadeDBServer       server;
  private final ServerSecurityUser   user;
  // Asked once per type of each database: a scrape repeats the same labels on many series
  private final Map<String, Map<String, Boolean>> answers = new HashMap<>();

  PrometheusScrapeScope(final ArcadeDBServer server, final ServerSecurityUser user) {
    this.server = server;
    this.user = user;
  }

  String apply(final String scrape) {
    final StringBuilder kept = new StringBuilder(scrape.length());
    final int length = scrape.length();
    for (int begin = 0; begin < length; ) {
      int end = scrape.indexOf('\n', begin);
      end = end < 0 ? length : end + 1;
      if (isVisible(scrape, begin, end))
        kept.append(scrape, begin, end);
      begin = end;
    }
    return kept.toString();
  }

  /** One line: {@code name{label="value",...} number}. A comment names a metric and no label value. */
  private boolean isVisible(final String scrape, final int begin, final int end) {
    if (scrape.charAt(begin) == '#')
      return true;

    int position = begin;
    while (position < end && scrape.charAt(position) != '{' && scrape.charAt(position) != ' ')
      ++position;
    if (position >= end || scrape.charAt(position) != '{')
      return true;

    final int nameEnd = position;
    String database = null;
    String type = null;
    ++position;
    while (position < end && scrape.charAt(position) != '}') {
      final int equals = scrape.indexOf("=\"", position);
      if (equals < 0 || equals >= end)
        // not a line this can read: left out rather than guessed at
        return false;
      final String label = scrape.substring(position, equals);

      final StringBuilder value = new StringBuilder();
      for (position = equals + 2; position < end && scrape.charAt(position) != '"'; ++position) {
        char c = scrape.charAt(position);
        if (c == '\\' && position + 1 < end) {
          c = scrape.charAt(++position);
          if (c == 'n')
            c = '\n';
        }
        value.append(c);
      }
      if (position >= end)
        return false;

      if (label.equals("db") || label.equals("database"))
        database = value.toString();
      else if (label.equals("type"))
        type = value.toString();

      ++position;
      if (position < end && scrape.charAt(position) == ',')
        ++position;
    }

    if (database == null || database.equals(SHARED_DATABASE))
      return true;
    if (scrape.startsWith(STATEMENT_METER_PREFIX, begin) && nameEnd - begin >= STATEMENT_METER_PREFIX.length())
      type = null;

    if (!user.canAccessToDatabase(database))
      // the values a route with no database, or one past the tag budget, is counted under name no database. "unknown",
      // counted for a name no database has, stays out: it would tell a name that exists from one that does not
      return (database.equals("none") || database.equals("other")) && !server.isDatabaseAvailable(database);

    if (type == null || type.equals(EXPRESSION_TYPE) && scrape.startsWith(TIMESERIES_METER_PREFIX, begin)
        || database.equals("other") && !server.isDatabaseAvailable(database))
      return true;
    return isTypeVisible(database, type);
  }

  private boolean isTypeVisible(final String databaseName, final String typeName) {
    // one map per database: no character can join the two names into one key, as a name may hold any
    return answers.computeIfAbsent(databaseName, k -> new HashMap<>())
        .computeIfAbsent(typeName, k -> canReadType(databaseName, k));
  }

  private boolean canReadType(final String databaseName, final String typeName) {
    // asked first: getDatabase() of a database that is not registered waits for the lock an open takes
    if (!server.existsDatabase(databaseName))
      return false;
    try {
      final ServerDatabase database = server.getDatabase(databaseName, false, false);
      final SecurityDatabaseUser databaseUser = user.getDatabaseUser(database);
      final DocumentType type = database.getSchema().getTypeOrNull(typeName);
      // the series of a type that is gone are left out: the grants it had cannot be asked any more
      return type != null && SecurityHelper.canAccessType(databaseUser, type, SecurityDatabaseUser.ACCESS.READ_RECORD);
    } catch (final RuntimeException e) {
      // closed or dropped under this scrape
      LogManager.instance().log(this, Level.FINE, "Cannot resolve the types of database '%s': %s", null, databaseName,
          e.getMessage());
      return false;
    }
  }
}
