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

import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static com.arcadedb.server.security.ServerSecurityUser.ROOT_USER;

/**
 * The export document of users, groups and API tokens (issue #15716): how it is built, what an imported one must look like,
 * and how it is combined with what the server holds. Each section is what the server stores, unchanged.
 * <p>
 * Pure functions: nothing here reads or writes the server, and no input is modified. A problem message names its entry and
 * never quotes a password, a hash or a token.
 */
public final class SecurityBackupDocument {
  private static final int     VERSION    = 1;
  /** What {@link ApiTokenConfiguration#hashToken} produces. */
  private static final Pattern TOKEN_HASH = Pattern.compile("[0-9a-f]{64}");

  private SecurityBackupDocument() {
  }

  public static JSONObject of(final JSONArray users, final JSONObject groups, final JSONObject apiTokens) {
    return new JSONObject().put("version", VERSION).put("users", users).put("groups", groups).put("apiTokens", apiTokens);
  }

  /**
   * Every reason why {@code document} cannot be imported in {@code mode}, or an empty list. It never throws, whatever the
   * shape of the document.
   */
  public static List<String> problems(final JSONObject document, final SecurityImportMode mode) {
    final List<String> problems = new ArrayList<>();
    if (document == null) {
      problems.add("The security document is missing");
      return problems;
    }

    if (!(document.opt("version") instanceof final Number version) || version.doubleValue() != VERSION)
      problems.add("The document 'version' is missing or unknown: this server reads version " + VERSION);

    if (document.opt("users") instanceof final JSONArray users)
      userProblems(users, problems);
    else
      problems.add("The section 'users' is missing or is not a JSON array");

    if (document.opt("groups") instanceof final JSONObject groups)
      groupProblems(groups, mode, problems);
    else
      problems.add("The section 'groups' is missing or is not a JSON object");

    if (document.opt("apiTokens") instanceof final JSONObject apiTokens)
      tokenProblems(apiTokens, problems);
    else
      problems.add("The section 'apiTokens' is missing or is not a JSON object");

    return problems;
  }

  /** The user list to install. Both lists must be valid: see {@link #problems}. */
  public static JSONArray users(final JSONArray current, final JSONArray imported, final SecurityImportMode mode,
      final boolean includeRoot) {
    final Map<String, JSONObject> result = new LinkedHashMap<>();
    for (int i = 0; i < current.length(); i++) {
      final JSONObject user = current.getJSONObject(i);
      final String name = user.getString("name");
      if (mode == SecurityImportMode.MERGE || ROOT_USER.equals(name))
        result.put(name, user);
    }

    for (int i = 0; i < imported.length(); i++) {
      final JSONObject user = imported.getJSONObject(i);
      final String name = user.getString("name");
      if (includeRoot || !ROOT_USER.equals(name))
        result.put(name, user);
    }

    final JSONArray array = new JSONArray(result.size());
    for (final JSONObject user : result.values())
      array.put(user.copy());
    return array;
  }

  /**
   * The group document to install, in the latest version: an older imported one is migrated, on a copy and without saving it.
   */
  public static JSONObject groups(final JSONObject current, final JSONObject imported, final SecurityImportMode mode) {
    final JSONObject migrated = imported.copy();
    SecurityGroupFileRepository.migrateDocument(migrated);
    if (mode == SecurityImportMode.REPLACE)
      return migrated;

    final JSONObject result = current.copy();
    final JSONObject databases = result.getJSONObject("databases");
    final JSONObject importedDatabases = migrated.getJSONObject("databases");
    for (final String database : importedDatabases.keySet()) {
      final JSONObject importedEntry = importedDatabases.getJSONObject(database);
      if (!databases.has(database)) {
        databases.put(database, importedEntry);
        continue;
      }

      final JSONObject importedGroups = importedEntry.getJSONObject("groups", null);
      if (importedGroups == null)
        continue;

      final JSONObject entry = databases.getJSONObject(database);
      if (!entry.has("groups"))
        entry.put("groups", new JSONObject());

      final JSONObject groups = entry.getJSONObject("groups");
      for (final String name : importedGroups.keySet())
        groups.put(name, importedGroups.getJSONObject(name));
    }
    return result.put("version", ServerSecurity.LATEST_VERSION);
  }

  /** The API token document to install. Imported tokens that are expired at {@code now} are left out. */
  public static JSONObject apiTokens(final JSONObject current, final JSONObject imported, final SecurityImportMode mode,
      final long now) {
    final JSONArray importedTokens = imported.getJSONArray("tokens");
    final List<JSONObject> accepted = new ArrayList<>(importedTokens.length());
    final Set<String> hashes = new HashSet<>();
    final Set<String> names = new HashSet<>();
    for (int i = 0; i < importedTokens.length(); i++) {
      final JSONObject token = importedTokens.getJSONObject(i);
      if (!ApiTokenConfiguration.isExpired(token, now)) {
        accepted.add(token);
        hashes.add(token.getString("tokenHash"));
        names.add(token.getString("name"));
      }
    }

    final JSONArray tokens = new JSONArray();
    if (mode == SecurityImportMode.MERGE) {
      final JSONArray currentTokens = current.getJSONArray("tokens");
      for (int i = 0; i < currentTokens.length(); i++) {
        final JSONObject token = currentTokens.getJSONObject(i);
        if (!hashes.contains(token.getString("tokenHash")) && !names.contains(token.getString("name", "")))
          tokens.put(token.copy());
      }
    }
    for (final JSONObject token : accepted)
      tokens.put(token.copy());

    return new JSONObject().put("version", VERSION).put("tokens", tokens);
  }

  private static void userProblems(final JSONArray users, final List<String> problems) {
    final Set<String> names = new HashSet<>();
    for (int i = 0; i < users.length(); i++) {
      String entry = "users[" + i + "]";
      if (!(users.get(i) instanceof final JSONObject user)) {
        problems.add(entry + " is not a JSON object");
        continue;
      }

      if (!(user.opt("name") instanceof final String name) || name.isEmpty())
        problems.add(entry + ": the user 'name' is missing or is not a string");
      else {
        final String problem = UserNameCheck.storedNameProblem(name);
        if (problem != null)
          problems.add(entry + ": the user name " + problem);
        else {
          entry += " '" + name + "'";
          if (!names.add(name))
            problems.add(entry + ": duplicate user name");
        }
      }

      if (user.has("databases")) {
        final String problem = SecurityDefinitionCheck.userDatabasesProblem(user.opt("databases"));
        if (problem != null)
          problems.add(entry + ": " + problem);
      }

      final Object password = user.opt("password");
      // An imported root may replace the current one (includeRoot): without a password it would lock the administrator out
      if (ROOT_USER.equals(user.opt("name")) && (password == null || "".equals(password)))
        problems.add(entry + ": 'root' cannot be imported without a 'password'");
      else if (user.has("password") && !isEncodedPassword(password))
        problems.add(entry + ": 'password' is not a password hash as this server encodes it");
    }
  }

  /** {@code algorithm$iterations$salt$hash}, as {@link ServerSecurity#encodePassword(String)} writes it. */
  private static boolean isEncodedPassword(final Object value) {
    if (!(value instanceof final String password))
      return false;

    final String[] parts = password.split("\\$", -1);
    if (parts.length != 4 || !parts[0].startsWith("PBKDF2") || !isBase64(parts[2]) || !isBase64(parts[3]))
      return false;

    try {
      return Integer.parseInt(parts[1]) > 0;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  private static boolean isBase64(final String value) {
    if (value.isEmpty())
      return false;
    try {
      Base64.getDecoder().decode(value);
      return true;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  private static void groupProblems(final JSONObject document, final SecurityImportMode mode, final List<String> problems) {
    final String shapeProblem = SecurityGroupFileRepository.shapeProblem(document);
    if (shapeProblem != null)
      problems.add("groups: " + shapeProblem);

    if (document.has("version") && (!(document.opt("version") instanceof final Number version)
        || version.doubleValue() != version.intValue() || version.intValue() > ServerSecurity.LATEST_VERSION))
      problems.add("groups: the 'version' is not one this server can read, the latest is " + ServerSecurity.LATEST_VERSION);

    if (!(document.opt("databases") instanceof final JSONObject databases))
      return;

    boolean hasAdmin = false;
    for (final String database : databases.keySet()) {
      final String entry = "groups.databases.'" + database + "'";
      if (!(databases.opt(database) instanceof final JSONObject databaseEntry)) {
        problems.add(entry + " is not a JSON object");
        continue;
      }
      if (!databaseEntry.has("groups"))
        continue;
      if (!(databaseEntry.opt("groups") instanceof final JSONObject groups)) {
        problems.add(entry + ": 'groups' is not a JSON object");
        continue;
      }

      for (final String name : groups.keySet()) {
        if (groups.opt(name) instanceof final JSONObject group) {
          final String problem = SecurityDefinitionCheck.groupProblem(group);
          if (problem != null)
            problems.add(entry + " group '" + name + "': " + problem);
        } else
          problems.add(entry + " group '" + name + "' is not a JSON object");
      }

      if (SecurityManager.ANY.equals(database) && groups.has("admin"))
        hasAdmin = true;
    }

    // The server refuses to delete this group, so an import must not do it either
    if (mode == SecurityImportMode.REPLACE && !hasAdmin)
      problems.add("groups: the 'admin' group of database '*' is missing, and replace mode cannot remove it");
  }

  private static void tokenProblems(final JSONObject document, final List<String> problems) {
    if (!(document.opt("tokens") instanceof final JSONArray tokens)) {
      problems.add("apiTokens: 'tokens' is missing or is not a JSON array");
      return;
    }

    final Set<String> hashes = new HashSet<>();
    final Set<String> names = new HashSet<>();
    for (int i = 0; i < tokens.length(); i++) {
      String entry = "apiTokens.tokens[" + i + "]";
      if (!(tokens.get(i) instanceof final JSONObject token)) {
        problems.add(entry + " is not a JSON object");
        continue;
      }

      if (!(token.opt("name") instanceof final String name) || name.isBlank())
        problems.add(entry + ": the token 'name' is missing or is not a string");
      else {
        entry += " '" + name + "'";
        if (!names.add(name))
          problems.add(entry + ": duplicate token name");
      }

      if (token.has("token"))
        problems.add(entry + ": carries a clear-text 'token', only its hash can be imported");

      if (!(token.opt("tokenHash") instanceof final String hash) || !TOKEN_HASH.matcher(hash).matches())
        problems.add(entry + ": 'tokenHash' is missing or is not a token hash as this server produces it");
      else if (!hashes.add(hash))
        problems.add(entry + ": duplicate 'tokenHash'");

      // The server reads both on every use and listing of a token
      if (!(token.opt("database") instanceof String))
        problems.add(entry + ": 'database' is missing or is not a string");

      if (token.opt("permissions") instanceof final JSONObject permissions) {
        final String problem = SecurityDefinitionCheck.tokenPermissionsProblem(permissions);
        if (problem != null)
          problems.add(entry + ": " + problem);
      } else
        problems.add(entry + ": 'permissions' is missing or is not a JSON object");

      for (final String key : new String[] { "expiresAt", "createdAt" })
        if (token.has(key) && !(token.opt(key) instanceof Number))
          problems.add(entry + ": '" + key + "' is not a number");
    }
  }
}
