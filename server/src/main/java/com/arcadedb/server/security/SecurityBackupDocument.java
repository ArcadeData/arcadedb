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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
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
  private static final Pattern TOKEN_HASH     = Pattern.compile("[0-9a-f]{64}");
  /** The only algorithm names quoted back: any other text could be a piece of a clear-text password. */
  private static final Pattern ALGORITHM_NAME = Pattern.compile("PBKDF2WithHmacSHA(1|224|256|384|512|512/224|512/256)");
  /**
   * The iterations a password hash may have, unless this server is configured with more: about fifteen times the default.
   * Every login pays for them, also one with a wrong password, so an unlimited count would let one entry keep a CPU busy for
   * minutes.
   */
  static final         int     MAX_ITERATIONS = 1_000_000;
  /** Added to the name of an entry whose value cannot be parsed, such as a number like 1e5000. */
  private static final String  UNREADABLE     = " holds a number that cannot be read";

  private SecurityBackupDocument() {
  }

  public static JSONObject of(final JSONArray users, final JSONObject groups, final JSONObject apiTokens) {
    return new JSONObject().put("version", VERSION).put("users", users).put("groups", groups).put("apiTokens", apiTokens);
  }

  /**
   * Every reason why {@code document} cannot be imported in {@code mode}, or an empty list. It never throws, whatever the
   * shape of the document.
   *
   * @param passwordAlgorithm the algorithm this server hashes passwords with: a hash made with another one never matches
   * @param saltIterations    the iterations this server hashes passwords with
   */
  public static List<String> problems(final JSONObject document, final SecurityImportMode mode,
      final String passwordAlgorithm, final int saltIterations) {
    final List<String> problems = new ArrayList<>();
    if (document == null) {
      problems.add("The security document is missing");
      return problems;
    }

    if (!(value(document, "version") instanceof final Number version) || version.doubleValue() != VERSION)
      problems.add("The document 'version' is missing or unknown: this server reads version " + VERSION);

    if (value(document, "users") instanceof final JSONArray users)
      userProblems(users, passwordAlgorithm, Math.max(MAX_ITERATIONS, saltIterations), problems);
    else
      problems.add("The section 'users' is missing or is not a JSON array");

    if (value(document, "groups") instanceof final JSONObject groups)
      groupProblems(groups, mode, problems);
    else
      problems.add("The section 'groups' is missing or is not a JSON object");

    if (value(document, "apiTokens") instanceof final JSONObject apiTokens)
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
   * <p>
   * The imported document must be valid, see {@link #problems}. The current one is whatever the server loaded, where only the
   * {@code databases} section is known to be a JSON object: a merge checks the entries it has to read, on the same document it
   * then merges into, so the check cannot be outrun by a reload of the file. A replace reads none of them.
   *
   * @throws SecurityGroupsNotMergeableException in a merge, when the current entry of a database the imported document brings
   *                                             groups for, or its {@code groups}, is not a JSON object (issue #16287). It
   *                                             names every such database
   */
  public static JSONObject groups(final JSONObject current, final JSONObject imported, final SecurityImportMode mode) {
    final JSONObject migrated = imported.copy();
    SecurityGroupFileRepository.migrateDocument(migrated);
    if (mode == SecurityImportMode.REPLACE)
      return withGroupsInEveryDatabase(migrated);

    final JSONObject result = current.copy();
    final JSONObject databases = result.getJSONObject("databases");
    final JSONObject importedDatabases = migrated.getJSONObject("databases");
    requireMergeable(databases, importedDatabases);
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
    return withGroupsInEveryDatabase(result.put("version", ServerSecurity.LATEST_VERSION));
  }

  /**
   * Refuses the merge when it would have to read an entry of {@code databases}, the ones in force, that is not a JSON object.
   * An entry the merge does not read is left as it is: one of a database that is not imported, or that is imported without
   * {@code groups}. Nothing is repaired or dropped, because an entry is a permission definition.
   */
  private static void requireMergeable(final JSONObject databases, final JSONObject importedDatabases) {
    List<String> unreadable = null;
    List<String> problems = null;
    for (final String database : importedDatabases.keySet()) {
      if (!databases.has(database) || importedDatabases.getJSONObject(database).isNull("groups"))
        continue;

      final String problem;
      if (!(value(databases, database) instanceof final JSONObject entry))
        problem = "is not a JSON object";
      else if (entry.has("groups") && !(value(entry, "groups") instanceof JSONObject))
        problem = "has a 'groups' that is not a JSON object";
      else
        continue;

      if (unreadable == null) {
        unreadable = new ArrayList<>();
        problems = new ArrayList<>();
      }
      unreadable.add(database);
      problems.add(problem);
    }
    if (unreadable != null)
      throw new SecurityGroupsNotMergeableException(unreadable, problems);
  }

  /** The listing of the groups reads the {@code groups} of every database entry, so none is installed without it. */
  private static JSONObject withGroupsInEveryDatabase(final JSONObject document) {
    final JSONObject databases = document.getJSONObject("databases");
    for (final String database : databases.keySet())
      if (databases.get(database) instanceof final JSONObject entry && !entry.has("groups"))
        entry.put("groups", new JSONObject());
    return document;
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

  /** How many of the {@code imported} users {@link #users} takes. */
  static int countUsers(final JSONArray imported, final boolean includeRoot) {
    int count = 0;
    for (int i = 0; i < imported.length(); i++)
      if (includeRoot || !ROOT_USER.equals(imported.getJSONObject(i).getString("name")))
        ++count;
    return count;
  }

  /**
   * How many groups {@code document} defines, over all its databases. It never throws, whatever the shape of the document: an
   * export counts what the server stores, where an entry that is not a JSON object is possible. Such an entry is not counted.
   */
  public static int countGroups(final JSONObject document) {
    if (!(value(document, "databases") instanceof final JSONObject databases))
      return 0;

    int count = 0;
    for (final String database : databases.keySet())
      if (value(databases, database) instanceof final JSONObject entry && value(entry, "groups") instanceof final JSONObject groups)
        for (final String name : groups.keySet())
          if (value(groups, name) instanceof JSONObject)
            ++count;
    return count;
  }

  /** How many of the {@code imported} tokens {@link #apiTokens} takes at {@code now}. */
  static int countApiTokens(final JSONObject imported, final long now) {
    final JSONArray tokens = imported.getJSONArray("tokens");
    int count = 0;
    for (int i = 0; i < tokens.length(); i++)
      if (!ApiTokenConfiguration.isExpired(tokens.getJSONObject(i), now))
        ++count;
    return count;
  }

  private static void userProblems(final JSONArray users, final String passwordAlgorithm, final int maxIterations,
      final List<String> problems) {
    final Set<String> names = new HashSet<>();
    for (int i = 0; i < users.length(); i++) {
      String entry = "users[" + i + "]";
      try {
        if (!(users.get(i) instanceof final JSONObject user)) {
          problems.add(entry + " is not a JSON object");
          continue;
        }

        final Object name = value(user, "name");
        if (!(name instanceof final String userName) || userName.isEmpty())
          problems.add(entry + ": the user 'name' is missing or is not a string");
        else {
          final String problem = UserNameCheck.storedNameProblem(userName);
          if (problem != null)
            problems.add(entry + ": the user name " + problem);
          else {
            entry += " '" + userName + "'";
            if (!names.add(userName))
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
        if (ROOT_USER.equals(name) && (password == null || "".equals(password)))
          problems.add(entry + ": 'root' cannot be imported without a 'password'");
        else if (user.has("password")) {
          final String problem = passwordProblem(password, passwordAlgorithm, maxIterations);
          if (problem != null)
            problems.add(entry + ": " + problem);
        }
      } catch (final JSONException | NumberFormatException e) {
        problems.add(entry + UNREADABLE);
      }
    }
  }

  /**
   * A password is {@code algorithm$iterations$salt$hash}, exactly as {@link ServerSecurity#encodePassword(String)} writes it:
   * {@link ServerSecurity#passwordMatch} hashes with this server's algorithm and compares the whole text.
   */
  private static String passwordProblem(final Object value, final String passwordAlgorithm, final int maxIterations) {
    final String notAHash = "'password' is not a password hash as this server encodes it";
    if (!(value instanceof final String password))
      return notAHash;

    final String[] parts = password.split("\\$", -1);
    if (parts.length != 4 || !isIterationCount(parts[1]) || !isBase64(parts[2]) || !isBase64(parts[3])
        || Base64.getDecoder().decode(parts[3]).length != ServerSecurity.PASSWORD_DIGEST_BITS / 8)
      return notAHash;

    if (Integer.parseInt(parts[1]) > maxIterations)
      return "'password' is hashed with more than " + maxIterations + " iterations, which every login would pay for. The limit "
          + "follows the setting '" + GlobalConfiguration.SERVER_SECURITY_SALT_ITERATIONS.getKey() + "' when that is higher";

    if (parts[0].equals(passwordAlgorithm))
      return null;

    final String algorithm = ALGORITHM_NAME.matcher(parts[0]).matches() ? "'" + parts[0] + "'" : "an unrecognized algorithm";
    return "'password' is hashed with " + algorithm + " while this server uses '" + passwordAlgorithm + "' (setting '"
        + GlobalConfiguration.SERVER_SECURITY_ALGORITHM.getKey() + "'), so it would never match";
  }

  private static boolean isIterationCount(final String value) {
    try {
      final int iterations = Integer.parseInt(value);
      return iterations > 0 && Integer.toString(iterations).equals(value);
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  /** Whether {@code value} is base64 in the one form the encoder writes. */
  private static boolean isBase64(final String value) {
    if (value.isEmpty())
      return false;
    try {
      return Base64.getEncoder().encodeToString(Base64.getDecoder().decode(value)).equals(value);
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  private static void groupProblems(final JSONObject document, final SecurityImportMode mode, final List<String> problems) {
    try {
      final String shapeProblem = SecurityGroupFileRepository.shapeProblem(document);
      if (shapeProblem != null)
        problems.add("groups: " + shapeProblem);
    } catch (final JSONException | NumberFormatException e) {
      problems.add("groups" + UNREADABLE);
    }

    if (document.has("version") && (!(value(document, "version") instanceof final Number version)
        || version.doubleValue() != version.intValue() || version.intValue() > ServerSecurity.LATEST_VERSION))
      problems.add("groups: the 'version' is not one this server can read, the latest is " + ServerSecurity.LATEST_VERSION);

    if (!(value(document, "databases") instanceof final JSONObject databases))
      return;

    boolean hasAdmin = false;
    for (final String database : databases.keySet()) {
      final String entry = "groups.databases.'" + database + "'";
      try {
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

        if (SecurityManager.ANY.equals(database) && groups.has("admin"))
          hasAdmin = true;

        for (final String name : groups.keySet())
          groupEntryProblems(groups, name, entry + " group '" + name + "'", problems);
      } catch (final JSONException | NumberFormatException e) {
        problems.add(entry + UNREADABLE);
      }
    }

    // The server refuses to delete this group, so an import must not do it either
    if (mode == SecurityImportMode.REPLACE && !hasAdmin)
      problems.add("groups: the 'admin' group of database '*' is missing, and replace mode cannot remove it");
  }

  private static void groupEntryProblems(final JSONObject groups, final String name, final String entry,
      final List<String> problems) {
    try {
      if (!(groups.opt(name) instanceof final JSONObject group)) {
        problems.add(entry + " is not a JSON object");
        return;
      }

      final String problem = SecurityDefinitionCheck.groupProblem(group, false);
      if (problem != null)
        problems.add(entry + ": " + problem);

      // Read for every user of the group, so a value that cannot be read denies them all
      for (final String key : new String[] { "resultSetLimit", "readTimeout" })
        if (group.has(key) && !isLong(group, key))
          problems.add(entry + ": '" + key + "' is not a number");
    } catch (final JSONException | NumberFormatException e) {
      problems.add(entry + UNREADABLE);
    }
  }

  private static void tokenProblems(final JSONObject document, final List<String> problems) {
    if (!(value(document, "tokens") instanceof final JSONArray tokens)) {
      problems.add("apiTokens: 'tokens' is missing or is not a JSON array");
      return;
    }

    final Set<String> hashes = new HashSet<>();
    final Set<String> names = new HashSet<>();
    for (int i = 0; i < tokens.length(); i++) {
      String entry = "apiTokens.tokens[" + i + "]";
      try {
        if (!(tokens.get(i) instanceof final JSONObject token)) {
          problems.add(entry + " is not a JSON object");
          continue;
        }

        if (!(value(token, "name") instanceof final String name) || name.isBlank())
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

        // The server reads these on every use and listing of a token
        if (!(token.opt("database") instanceof String))
          problems.add(entry + ": 'database' is missing or is not a string");

        if (token.has("tokenSuffix") && !(token.opt("tokenSuffix") instanceof String))
          problems.add(entry + ": 'tokenSuffix' is not a string");

        if (token.opt("permissions") instanceof final JSONObject permissions) {
          final String problem = SecurityDefinitionCheck.tokenPermissionsProblem(permissions, false);
          if (problem != null)
            problems.add(entry + ": " + problem);
        } else
          problems.add(entry + ": 'permissions' is missing or is not a JSON object");

        for (final String key : new String[] { "expiresAt", "createdAt" })
          if (token.has(key) && !isLong(token, key))
            problems.add(entry + ": '" + key + "' is not a number");
      } catch (final JSONException | NumberFormatException e) {
        problems.add(entry + UNREADABLE);
      }
    }
  }

  /** The value of {@code key}, or {@code null} when it is missing or cannot be parsed. */
  private static Object value(final JSONObject object, final String key) {
    try {
      return object.opt(key);
    } catch (final JSONException | NumberFormatException e) {
      return null;
    }
  }

  /** Whether {@link JSONObject#getLong(String)}, which the server reads this value with, can read it. */
  private static boolean isLong(final JSONObject object, final String key) {
    try {
      object.getLong(key);
      return true;
    } catch (final JSONException | NumberFormatException e) {
      return false;
    }
  }
}
