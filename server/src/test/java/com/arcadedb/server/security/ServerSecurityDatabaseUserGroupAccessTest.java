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

import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Issue #14077: a group whose database-level {@code access} names an access the engine does not know was accepted,
 * listed back as a valid group and only failed when it was used: the permission map built from it looked the name up
 * and dereferenced the missing answer, so every request of every member of the group died with a
 * NullPointerException instead of being denied.
 * <p>
 * The group configuration does not only come from the route that creates a group: a hand-edited
 * {@code server-groups.json} carries the same document, so the place that builds the permission map has to survive a
 * name it does not know. The route refuses such a name before it is stored (see {@code ServerControlPlane.saveGroup});
 * here the safe direction is to deny the access.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ServerSecurityDatabaseUserGroupAccessTest {

  @Test
  void unknownDatabaseAccessNameDoesNotBreakThePermissionMap() {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser("testdb", "testuser", new String[] { "readers" });

    final JSONObject groups = new JSONObject()
        .put("readers", new JSONObject().put("access", new JSONArray().put("read")));

    assertThatCode(() -> user.updateDatabaseConfiguration(groups)).doesNotThrowAnyException();
  }

  @Test
  void unknownDatabaseAccessNameGrantsNothing() {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser("testdb", "testuser", new String[] { "readers" });

    final JSONObject groups = new JSONObject()
        .put("readers", new JSONObject().put("access", new JSONArray().put("read")));

    user.updateDatabaseConfiguration(groups);

    for (final SecurityDatabaseUser.DATABASE_ACCESS access : SecurityDatabaseUser.DATABASE_ACCESS.values())
      assertThat(user.requestAccessOnDatabase(access)).isFalse();
  }

  /**
   * An element that is not a string at all is the same hand-editing mistake: it grants nothing and does not take the
   * accesses written next to it down with it.
   */
  @Test
  void nonStringDatabaseAccessElementGrantsNothingAndKeepsTheOthers() {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser("testdb", "testuser", new String[] { "writers" });

    final JSONObject groups = new JSONObject(
        "{\"writers\":{\"access\":[null,5,{\"name\":\"updateSecurity\"},[\"updateSecurity\"],\"updateSchema\"]}}");

    assertThatCode(() -> user.updateDatabaseConfiguration(groups)).doesNotThrowAnyException();

    assertThat(user.requestAccessOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();
    assertThat(user.requestAccessOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY)).isFalse();
    assertThat(user.requestAccessOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS)).isFalse();
  }

  @Test
  void knownDatabaseAccessNameIsGranted() {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser("testdb", "testuser", new String[] { "writers" });

    final JSONObject groups = new JSONObject()
        .put("writers", new JSONObject().put("access", new JSONArray().put("updateSchema")));

    user.updateDatabaseConfiguration(groups);

    assertThat(user.requestAccessOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();
    assertThat(user.requestAccessOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY)).isFalse();
  }
}
