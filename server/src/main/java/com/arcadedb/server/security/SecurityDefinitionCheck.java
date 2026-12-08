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

import java.util.Arrays;
import java.util.Collection;
import java.util.List;

/**
 * Shape checks of the permission documents a caller hands to the security endpoints: the {@code types} of the group definitions of
 * {@code POST /api/v1/server/groups}, the per-database group lists of {@code POST/PUT /api/v1/server/users} and the
 * {@code permissions} of an API token.
 * <p>
 * They are shape checks, not semantic ones: a type or a group that does not exist yet is allowed, because it may be created
 * later. What is refused is what the permission evaluator cannot read: an access verb outside the ones the engine defines, an
 * access list that is not a list of strings, a group list holding anything but names. Such a document was stored as it came
 * and then failed every request evaluated against it ({@link NullPointerException}, {@link ArrayStoreException} or a
 * {@code JSONException} that the HTTP layer reports as an "Invalid JSON payload" of a request that was well formed).
 * <p>
 * Every method returns the complaint, or {@code null} when the document can be read.
 */
public final class SecurityDefinitionCheck {
  /** The record-level verbs of a type's {@code access} list, as {@code ServerSecurityDatabaseUser} reads them. */
  private static final List<String> TYPE_ACCESS = List.of("createRecord", "readRecord", "updateRecord", "deleteRecord");

  /** The database-level verbs of a token's {@code database} list. */
  private static final List<String> DATABASE_ACCESS = Arrays.stream(SecurityDatabaseUser.DATABASE_ACCESS.values())
      .map(access -> access.name).toList();

  private SecurityDefinitionCheck() {
  }

  /**
   * The permissions of an API token: {@code types} is an object of objects whose {@code access} lists name record-level verbs,
   * and {@code database} is a list of database-level verbs. A type without an {@code access} list grants nothing and is allowed.
   */
  public static String tokenPermissionsProblem(final JSONObject permissions) {
    if (permissions.has("types")) {
      final String problem = typesProblem(permissions.get("types"), "permissions.types", false);
      if (problem != null)
        return problem;
    }

    if (permissions.has("database")) {
      if (!(permissions.get("database") instanceof JSONArray))
        return "'permissions.database' must be a JSON array";
      return accessProblem((JSONArray) permissions.get("database"), "permissions.database", DATABASE_ACCESS);
    }

    return null;
  }

  /**
   * The {@code types} of a group definition: an object of objects, each carrying the {@code access} list of record-level verbs
   * that the permission evaluator reads without a default. The database-level {@code access} list is checked where the group is
   * saved (issue #14077).
   */
  public static String groupTypesProblem(final JSONObject group) {
    return group.has("types") ? typesProblem(group.get("types"), "types", true) : null;
  }

  /**
   * The {@code databases} of a user: an object whose values name the groups the user holds on that database, as a single name
   * or as a list of names.
   */
  public static String userDatabasesProblem(final JSONObject userConfiguration) {
    if (!userConfiguration.has("databases"))
      return null;

    if (!(userConfiguration.get("databases") instanceof final JSONObject databases))
      return "'databases' must be a JSON object";

    for (final String database : databases.keySet()) {
      final Object groups = databases.get(database);
      if (groups instanceof String)
        continue;
      if (!(groups instanceof final JSONArray list))
        return "'databases." + database + "' must be a group name or a JSON array of group names";
      for (int i = 0; i < list.length(); i++)
        if (!(list.get(i) instanceof String))
          return "'databases." + database + "' must hold group names, but item " + i + " is not a string";
    }
    return null;
  }

  private static String typesProblem(final Object types, final String where, final boolean accessRequired) {
    if (!(types instanceof final JSONObject typesObject))
      return "'" + where + "' must be a JSON object";

    for (final String typeName : typesObject.keySet()) {
      if (!(typesObject.get(typeName) instanceof final JSONObject type))
        return "'" + where + "." + typeName + "' must be a JSON object";

      if (!type.has("access")) {
        if (accessRequired)
          return "'" + where + "." + typeName + ".access' is required and must be a JSON array";
        continue;
      }

      if (!(type.get("access") instanceof final JSONArray access))
        return "'" + where + "." + typeName + ".access' must be a JSON array";

      final String problem = accessProblem(access, where + "." + typeName, TYPE_ACCESS);
      if (problem != null)
        return problem;
    }
    return null;
  }

  private static String accessProblem(final JSONArray access, final String where, final Collection<String> valid) {
    for (int i = 0; i < access.length(); i++) {
      final Object value = access.get(i);
      if (!(value instanceof String name) || !valid.contains(name))
        return "Invalid access value '" + value + "' in " + where + ". Valid values: " + valid;
    }
    return null;
  }
}
