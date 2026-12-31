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
import com.arcadedb.security.TypeAccessPolicy;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Shape checks of the permission documents a caller hands to the security endpoints: the group definitions of
 * {@code POST /api/v1/server/groups}, the per-database group lists of {@code POST/PUT /api/v1/server/users} and the
 * {@code permissions} of an API token.
 * <p>
 * They are shape checks, not semantic ones: a type or a group that does not exist yet is allowed, because it may be created
 * later. What is refused is what the permission evaluator cannot read: an access verb outside the ones the engine defines, an
 * access list that is missing or is not a list of strings, a group list holding anything but names. Such a document was stored
 * as it came and then failed every request evaluated against it ({@link NullPointerException}, {@link ArrayStoreException} or a
 * {@code JSONException} that the HTTP layer reports as an "Invalid JSON payload" of a request that was well formed).
 * <p>
 * This is the single home of the access names, so the routes that store a document and the messages they answer cannot drift
 * apart. The evaluator ({@link ServerSecurityDatabaseUser}, {@link ServerSecurityUser}) does not rely on these checks: a
 * document can also come from a hand-edited file or from a release that did not check it, and there the unreadable part
 * grants nothing.
 * <p>
 * Every method returns the complaint, or {@code null} when the document can be read.
 */
public final class SecurityDefinitionCheck {
  /**
   * The record-level access names a group's {@code types} or a token's permissions may carry: the four the permission map
   * reads.
   */
  public static final List<String> RECORD_ACCESS_NAMES = List.of("createRecord", "readRecord", "updateRecord", "deleteRecord");

  /**
   * The database-level access names a group or a token may carry: the ones the engine knows, the same the built-in
   * {@code admin} group carries.
   */
  public static final List<String> DATABASE_ACCESS_NAMES = Arrays.stream(SecurityDatabaseUser.DATABASE_ACCESS.values())
      .map(access -> access.name).toList();

  private SecurityDefinitionCheck() {
  }

  /**
   * The permissions of an API token: {@code types} is an object of objects, each carrying the {@code access} list of
   * record-level verbs, and {@code database} is a list of database-level verbs.
   * <p>
   * The {@code access} list of a type is required, as it is for a group: the token's {@code types} become the types of the
   * group the token is evaluated as, so a type without it is the same document the evaluator could not read.
   */
  public static String tokenPermissionsProblem(final JSONObject permissions) {
    return tokenPermissionsProblem(permissions, true);
  }

  /** @param nameValues false when the message is also logged: a refused value may be a secret that was put in the wrong place */
  static String tokenPermissionsProblem(final JSONObject permissions, final boolean nameValues) {
    if (permissions.has("types")) {
      final String problem = typesProblem(permissions.get("types"), "permissions.types", nameValues);
      if (problem != null)
        return problem;
    }

    if (permissions.has("database")) {
      if (!(permissions.get("database") instanceof final JSONArray database))
        return "'permissions.database' must be a JSON array";

      for (int i = 0; i < database.length(); i++) {
        final Object value = database.get(i);
        if (!(value instanceof String) || !DATABASE_ACCESS_NAMES.contains(value))
          return "Invalid access value " + describe(value, i, nameValues) + " in permissions.database. Valid values: "
              + DATABASE_ACCESS_NAMES;
      }
    }

    return null;
  }

  /**
   * A group definition: its database-level {@code access} list (issue #14077) and its {@code types}, an object of objects each
   * carrying the {@code access} list of record-level verbs. Both keys are optional, a type entry's {@code access} is not.
   */
  public static String groupProblem(final JSONObject group) {
    return groupProblem(group, true);
  }

  /** @param nameValues as for {@link #tokenPermissionsProblem(JSONObject, boolean)} */
  static String groupProblem(final JSONObject group, final boolean nameValues) {
    if (group.has("access")) {
      if (!(group.get("access") instanceof final JSONArray access))
        return "'access' must be a JSON array";

      final String problem = groupDatabaseAccessProblem(access, nameValues);
      if (problem != null)
        return problem;
    }

    return group.has("types") ? typesProblem(group.get("types"), "types", nameValues) : null;
  }

  /**
   * The database-level access names of a group.
   * <p>
   * The names are read as they are written, so a name outside the known ones is a caller mistake - and a silent one: the group
   * was stored as it was written, listed back as a valid group, and only failed when it was used (issue #14077).
   * <p>
   * The record-level accesses belong under the group's {@code types} key, and the database-level ones under {@code access}:
   * saying {@code "read"} under {@code access} is the natural mistake, so the message says where the name belongs.
   */
  private static String groupDatabaseAccessProblem(final JSONArray access, final boolean nameValues) {
    for (int i = 0; i < access.length(); i++) {
      // NOT getString(): it answers a JSON object or a null with a JSONException about the array position, and turns a
      // number into its text. Anything that is not one of the known names is the same mistake and gets the same message
      final Object value = access.get(i);
      if (!(value instanceof String) || !DATABASE_ACCESS_NAMES.contains(value))
        return "Unknown database access " + describe(value, i, nameValues) + ": the allowed values are "
            + String.join(", ", DATABASE_ACCESS_NAMES)
            + ". The record-level accesses (" + String.join(", ", RECORD_ACCESS_NAMES)
            + ") belong under the 'types' key of the group";
    }
    return null;
  }

  /**
   * The {@code databases} of a user: an object whose values name the groups the user holds on that database, as a single name
   * or as a list of names.
   *
   * @param databases the value of the {@code databases} key
   */
  public static String userDatabasesProblem(final Object databases) {
    if (!(databases instanceof final JSONObject databasesObject))
      return "'databases' must be a JSON object";

    for (final String database : databasesObject.keySet()) {
      final Object groups = databasesObject.get(database);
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

  private static String describe(final Object value, final int index, final boolean nameValues) {
    return nameValues ? "'" + value + "'" : "at item " + index;
  }

  private static String typesProblem(final Object types, final String where, final boolean nameValues) {
    if (!(types instanceof final JSONObject typesObject))
      return "'" + where + "' must be a JSON object";

    for (final String typeName : typesObject.keySet()) {
      if (!(typesObject.get(typeName) instanceof final JSONObject type))
        return "'" + where + "." + typeName + "' must be a JSON object";

      if (!type.has("access"))
        return "'" + where + "." + typeName + ".access' is required and must be a JSON array";

      if (!(type.get("access") instanceof final JSONArray access))
        return "'" + where + "." + typeName + ".access' must be a JSON array";

      for (int i = 0; i < access.length(); i++) {
        final Object value = access.get(i);
        if (!(value instanceof String) || !RECORD_ACCESS_NAMES.contains(value))
          return "Invalid access value " + describe(value, i, nameValues) + " in " + where + "." + typeName + ". Valid values: "
              + RECORD_ACCESS_NAMES;
      }

      // the fine-grained privileges of the entry (an API token's permissions are its one group, so they take the same format)
      if (type.has("privileges") && !type.isNull("privileges")) {
        final String problem = privilegesProblem(type.get("privileges"), where + "." + typeName + ".privileges");
        if (problem != null)
          return problem;
      }
    }
    return null;
  }

  /**
   * The {@code privileges} of one type entry: an array of objects each of which the policy compiler accepts. A malformed privilege
   * that reached the group file would make its type entry grant nothing, so it is refused here with a message naming it, the way an
   * unknown access name is.
   */
  private static String privilegesProblem(final Object privileges, final String where) {
    if (!(privileges instanceof final JSONArray array))
      return "'" + where + "' must be a JSON array";

    final List<JSONObject> list = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++) {
      if (!(array.get(i) instanceof final JSONObject privilege))
        return "'" + where + "[" + i + "]' must be a JSON object";
      list.add(privilege);
    }

    try {
      TypeAccessPolicy.of(true, list);
    } catch (final RuntimeException e) {
      // whatever the compiler cannot read, as the evaluator treats it (ServerSecurityDatabaseUser.privilegesOf)
      return "'" + where + "': " + e.getMessage();
    }
    return null;
  }
}
