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

import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The database-level access ({@code updateSecurity}, {@code updateSchema}, {@code updateDatabaseSettings}) of a user in several
 * groups is what the groups grant together, like the per-type access and unlike the limits, which keep the most restrictive value.
 * It used to be the array of the LAST group of the user that defines one, so the same two groups gave a different answer
 * depending on the order they were listed in.
 */
class ServerSecurityDatabaseUserGroupAccessTest {
  private static JSONObject groups() {
    return new JSONObject()
        .put("schema", new JSONObject().put("access", new JSONArray(new String[] { "updateSchema" })))
        .put("security", new JSONObject().put("access", new JSONArray(new String[] { "updateSecurity" })))
        .put("readonly", new JSONObject().put("access", new JSONArray()))
        .put("undefined", new JSONObject().put("resultSetLimit", 10))
        .put("*", new JSONObject().put("access", new JSONArray(new String[] { "updateDatabaseSettings" })));
  }

  private static ServerSecurityDatabaseUser user(final String... memberOf) {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser("db", "alice", memberOf);
    user.updateDatabaseConfiguration(groups());
    return user;
  }

  @Test
  void aGroupWithoutAccessDoesNotTakeAwayWhatAnotherGrants() {
    for (final String[] memberOf : new String[][] { { "schema", "readonly" }, { "readonly", "schema" } })
      assertThat(user(memberOf).requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA))
          .as("member of " + String.join(", ", memberOf)).isTrue();
  }

  @Test
  void theAccessOfSeveralGroupsAddsUp() {
    for (final String[] memberOf : new String[][] { { "schema", "security" }, { "security", "schema" } }) {
      final ServerSecurityDatabaseUser user = user(memberOf);
      assertThat(user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).as("schema, member of " + String.join(", ", memberOf)).isTrue();
      assertThat(user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SECURITY)).as("security, member of " + String.join(", ", memberOf)).isTrue();
      assertThat(user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS)).isFalse();
    }
  }

  @Test
  void theDefaultGroupAppliesOnlyWhenNoGroupOfTheUserSaysWhatItGrants() {
    // 'undefined' has no access list: the default group's is used
    assertThat(user("undefined").requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS)).isTrue();
    // 'readonly' says it grants nothing: the default group's is not added
    assertThat(user("readonly").requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS)).isFalse();
    assertThat(user("readonly", "undefined").requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS)).isFalse();
  }

  @Test
  void aSingleGroupIsUnchanged() {
    final ServerSecurityDatabaseUser user = user("security");
    assertThat(user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SECURITY)).isTrue();
    assertThat(user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isFalse();
  }
}
