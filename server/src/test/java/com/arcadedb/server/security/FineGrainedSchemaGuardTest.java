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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Per-type rules are keyed by the type name and follow the buckets of the type, so a rename or a detach that left the access as it
 * was but dropped the rules would lift them: both are refused while the rules are not carried over.
 */
class FineGrainedSchemaGuardTest extends BaseGraphServerTest {
  private static final String GROUP = "schemaGuardGroup";
  private static final String TYPE  = "GuardedDoc";

  private static final JSONArray ALL_ACCESS = new JSONArray().put("createRecord").put("readRecord").put("updateRecord")
      .put("deleteRecord");

  private static JSONObject denySecret() {
    return new JSONObject().put("effect", "deny").put("action", "readRecord")
        .put("where", new JSONObject().put("property", "secret").put("operator", "=").put("value", true));
  }

  private JSONObject original;

  private DatabaseInternal database() {
    return (DatabaseInternal) getServerDatabase(0, getDatabaseName());
  }

  /**
   * The only groups of the database are the default one and a group that allows the type everything and every other name the
   * same: the two entries differ only by the rules. The groups the fixture brings are put back afterwards.
   */
  private void isolateGroup(final JSONArray privileges) {
    final JSONObject guarded = new JSONObject().put("access", ALL_ACCESS);
    if (privileges != null)
      guarded.put("privileges", privileges);
    final JSONObject live = ServerSecurityTestAccess.databaseGroups(getServer(0).getSecurity(), getDatabaseName());
    if (original == null)
      original = new JSONObject(live.toString());
    for (final String name : new ArrayList<>(live.keySet()))
      live.remove(name);
    live.put(GROUP, new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put(TYPE, guarded).put("*", new JSONObject().put("access", ALL_ACCESS))));
    live.put("*", new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", new JSONObject().put("access", ALL_ACCESS))));
  }

  @BeforeEach
  void createType() {
    database().getSchema().createDocumentType(TYPE);
  }

  @AfterEach
  void dropType() {
    if (original != null) {
      final JSONObject live = ServerSecurityTestAccess.databaseGroups(getServer(0).getSecurity(), getDatabaseName());
      for (final String name : new ArrayList<>(live.keySet()))
        live.remove(name);
      for (final String name : original.keySet())
        live.put(name, original.get(name));
    }
    database().command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
  }

  @Test
  void aTypeCannotBeRenamedToANameThatCarriesNoRules() {
    isolateGroup(new JSONArray().put(denySecret()));

    assertThatThrownBy(() -> getServer(0).getSecurity().checkTypeRename(database(), TYPE, "GuardedDocRenamed"))
        .isInstanceOf(SecurityException.class).hasMessageContaining(GROUP);
  }

  @Test
  void aTypeWithNoRulesCanStillBeRenamedToANameOfTheSameAccess() {
    isolateGroup(null);

    assertThatCode(() -> getServer(0).getSecurity().checkTypeRename(database(), TYPE, "GuardedDocRenamed")).doesNotThrowAnyException();
  }

  @Test
  void aBucketCannotBeDetachedFromATypeThatCarriesRules() {
    isolateGroup(new JSONArray().put(denySecret()));

    assertThatThrownBy(() -> getServer(0).getSecurity().checkBucketDetach(database(), TYPE + "_0", TYPE))
        .isInstanceOf(SecurityException.class).hasMessageContaining(GROUP);
  }

  @Test
  void aBucketCanBeDetachedFromATypeThatCarriesNoRules() {
    isolateGroup(null);

    assertThatCode(() -> getServer(0).getSecurity().checkBucketDetach(database(), TYPE + "_0", TYPE)).doesNotThrowAnyException();
  }
}
