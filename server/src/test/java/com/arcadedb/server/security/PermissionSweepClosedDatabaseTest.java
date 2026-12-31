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
package com.arcadedb.server.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The permission sweep ({@link ServerSecurity#refreshAllDatabasePermissions()}) refreshes the databases that are open and opens none
 * (issue #16322). A database that is registered but closed stays closed, and enforces the groups in force when it is opened again.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class PermissionSweepClosedDatabaseTest extends BaseGraphServerTest {
  private static final String GROUP = "sweepClosedGroup";
  private static final String USER  = "sweepclosedalice";

  @Test
  void theSweepLeavesARegisteredButClosedDatabaseClosed() {
    final ArcadeDBServer server = getServer(0);
    final ServerSecurity security = server.getSecurity();
    final DatabaseInternal embedded = server.getDatabaseForOperator(getDatabaseName()).getEmbedded();
    try {
      // closed behind the registry's back, as a shutdown loop or a snapshot swap leaves it
      embedded.close();
      assertThat(server.getDatabaseNames()).as("still registered").contains(getDatabaseName());

      final PermissionRefreshMetrics.Snapshot before = security.getPermissionRefreshStats();
      security.refreshAllDatabasePermissions();
      final PermissionRefreshMetrics.Snapshot after = security.getPermissionRefreshStats();

      assertThat(embedded.isOpen()).isFalse();
      assertThatThrownBy(() -> server.getDatabase(getDatabaseName(), false, false))
          .as("the sweep opened no new instance of the database either").isInstanceOf(DatabaseNotAvailableException.class);
      assertThat(after.sweepsCompleted()).isEqualTo(before.sweepsCompleted() + 1);
      assertThat(after.databaseRefreshFailures()).as("a database that is not open has nothing to refresh, it is no failure")
          .isEqualTo(before.databaseRefreshFailures());
      assertThat(after.databasesRefreshed()).as("and it is not counted as refreshed").isEqualTo(before.databasesRefreshed());
    } finally {
      server.getDatabaseForOperator(getDatabaseName());
    }
  }

  @Test
  void aDatabaseOpenedAfterTheSweepSkippedItEnforcesTheGroupsInForce() {
    final ArcadeDBServer server = getServer(0);
    final ServerSecurity security = server.getSecurity();
    final ServerDatabase database = server.getDatabaseForOperator(getDatabaseName());
    try {
      final ServerSecurityDatabaseUser cached = cachedUserGrantedUpdateSchema(security, database);

      database.getEmbedded().close();
      security.saveGroup(getDatabaseName(), GROUP, groupWith(new JSONArray()));
      security.refreshAllDatabasePermissions();
      assertThatThrownBy(() -> server.getDatabase(getDatabaseName(), false, false)).isInstanceOf(DatabaseNotAvailableException.class);

      server.getDatabaseForOperator(getDatabaseName());

      assertThat(cached.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA))
          .as("the grant revoked while the database was closed is not in force once it is open").isFalse();
    } finally {
      cleanUp(server, security);
    }
  }

  /** The server registers an instance that something else opened without opening it again: that path derives the permissions too. */
  @Test
  void aDatabaseTheServerFindsAlreadyOpenEnforcesTheGroupsInForce() {
    final ArcadeDBServer server = getServer(0);
    final ServerSecurity security = server.getSecurity();
    final ServerDatabase database = server.getDatabaseForOperator(getDatabaseName());
    try {
      final ServerSecurityDatabaseUser cached = cachedUserGrantedUpdateSchema(security, database);

      final String path = database.getDatabasePath();
      database.getEmbedded().close();
      security.saveGroup(getDatabaseName(), GROUP, groupWith(new JSONArray()));
      security.refreshAllDatabasePermissions();

      // opened by host code, with no security manager: nothing refreshes the permissions here
      final Database opened = new DatabaseFactory(path).open();
      assertThat(cached.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).as("still the grants cached before the close").isTrue();

      assertThat(server.getDatabaseForOperator(getDatabaseName()).getEmbedded()).as("the server reused the open instance").isSameAs(opened);

      assertThat(cached.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA))
          .as("the grant revoked while the database was closed is not in force once the server serves it").isFalse();
    } finally {
      cleanUp(server, security);
    }
  }

  private ServerSecurityDatabaseUser cachedUserGrantedUpdateSchema(final ServerSecurity security, final ServerDatabase database) {
    security.saveGroup(getDatabaseName(), GROUP, groupWith(new JSONArray().put("updateSchema")));
    final ServerSecurityUser user = security.createUser(new JSONObject().put("name", USER)
        .put("password", security.encodePassword("sweepclosed-password"))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
    final ServerSecurityDatabaseUser cached = user.getDatabaseUser(database);
    assertThat(cached.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();
    return cached;
  }

  private void cleanUp(final ArcadeDBServer server, final ServerSecurity security) {
    if (security.existsUser(USER))
      security.dropUser(USER);
    security.deleteGroup(getDatabaseName(), GROUP);
    server.getDatabaseForOperator(getDatabaseName());
  }

  private static JSONObject groupWith(final JSONArray databaseAccess) {
    return new JSONObject().put("access", databaseAccess).put("resultSetLimit", -1L).put("readTimeout", -1L)
        .put("types", new JSONObject().put("*", new JSONObject().put("access",
            new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord"))));
  }
}
