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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.Base64;
import java.util.ArrayList;
import java.util.List;

import static com.arcadedb.server.security.SecurityImportMode.MERGE;
import static com.arcadedb.server.security.SecurityImportMode.REPLACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SecurityBackupDocumentTest {
  private static final String DIGEST    = "aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNoaGFzaGhhc2g=";
  private static final String HASH      = "PBKDF2WithHmacSHA256$65536$c2FsdHNhbHQ=$" + DIGEST;
  private static final String HASH_2    = "PBKDF2WithHmacSHA256$65536$c2FsdHNhbHQ=$b3RoZXJoYXNvdGhlcmhhc290aGVyaGFzb3RoZXJoYXM=";
  private static final String TOKEN_A   = ApiTokenConfiguration.hashToken("a");
  private static final String TOKEN_B   = ApiTokenConfiguration.hashToken("b");
  private static final String TOKEN_C   = ApiTokenConfiguration.hashToken("c");
  private static final long   NOW       = 1_000_000L;
  private static final String ALGORITHM = "PBKDF2WithHmacSHA256";
  private static final int    ITERATIONS = 65_536;

  @Test
  void parsesTheImportMode() {
    assertThat(SecurityImportMode.parse("merge")).isEqualTo(MERGE);
    assertThat(SecurityImportMode.parse("replace")).isEqualTo(REPLACE);
    assertThatThrownBy(() -> SecurityImportMode.parse(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> SecurityImportMode.parse("append")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> SecurityImportMode.parse("")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void buildsTheDocument() {
    final JSONObject document = SecurityBackupDocument.of(array(user("root", HASH)), groupsDocument(2), tokens());

    assertThat(document.getInt("version")).isEqualTo(1);
    assertThat(document.getJSONArray("users").length()).isEqualTo(1);
    assertThat(document.getJSONObject("groups").has("databases")).isTrue();
    assertThat(document.getJSONObject("apiTokens").has("tokens")).isTrue();
    assertThat(SecurityBackupDocument.problems(document, MERGE, ALGORITHM, ITERATIONS)).isEmpty();
    assertThat(SecurityBackupDocument.problems(document, REPLACE, ALGORITHM, ITERATIONS)).isEmpty();
  }

  // ------------------------------------------------------------------------------------------------------------------- USERS

  @Test
  void mergeUsersImportedWinsAndOthersStay() {
    final JSONArray current = array(user("root", HASH), user("alice", HASH), user("bob", HASH));
    final JSONArray imported = array(user("alice", HASH_2), user("carol", HASH_2));

    final JSONArray result = SecurityBackupDocument.users(current, imported, MERGE, false);

    assertThat(names(result)).containsExactlyInAnyOrder("root", "alice", "bob", "carol");
    assertThat(passwordOf(result, "alice")).isEqualTo(HASH_2);
    assertThat(passwordOf(result, "bob")).isEqualTo(HASH);
  }

  @Test
  void replaceUsersKeepsOnlyImportedAndRoot() {
    final JSONArray current = array(user("root", HASH), user("alice", HASH), user("bob", HASH));
    final JSONArray imported = array(user("alice", HASH_2), user("carol", HASH_2));

    final JSONArray result = SecurityBackupDocument.users(current, imported, REPLACE, false);

    assertThat(names(result)).containsExactlyInAnyOrder("root", "alice", "carol");
    assertThat(passwordOf(result, "alice")).isEqualTo(HASH_2);
    assertThat(passwordOf(result, "root")).isEqualTo(HASH);
  }

  @Test
  void rootIsKeptByDefaultInBothModes() {
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      final JSONArray result = SecurityBackupDocument.users(array(user("root", HASH)), array(user("root", HASH_2)), mode, false);
      assertThat(names(result)).containsExactly("root");
      assertThat(passwordOf(result, "root")).isEqualTo(HASH);
    }
  }

  @Test
  void rootIsReplacedWithIncludeRoot() {
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      final JSONArray result = SecurityBackupDocument.users(array(user("root", HASH)), array(user("root", HASH_2)), mode, true);
      assertThat(names(result)).containsExactly("root");
      assertThat(passwordOf(result, "root")).isEqualTo(HASH_2);
    }
  }

  @Test
  void rootIsNeverRemovedWhenTheImportHasNone() {
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      final JSONArray result = SecurityBackupDocument.users(array(user("root", HASH)), array(user("carol", HASH_2)), mode, true);
      assertThat(passwordOf(result, "root")).isEqualTo(HASH);
    }
  }

  @Test
  void usersDoesNotMutateTheInputs() {
    final JSONArray current = array(user("root", HASH), user("alice", HASH));
    final JSONArray imported = array(user("alice", HASH_2));
    final String currentBefore = current.toString();
    final String importedBefore = imported.toString();

    final JSONArray result = SecurityBackupDocument.users(current, imported, REPLACE, false);
    result.getJSONObject(0).put("password", "changed");
    result.getJSONObject(1).put("password", "changed");

    assertThat(current.toString()).isEqualTo(currentBefore);
    assertThat(imported.toString()).isEqualTo(importedBefore);
  }

  // ------------------------------------------------------------------------------------------------------------------ GROUPS

  @Test
  void mergeGroupsImportedWinsOnSameDatabaseAndName() {
    final JSONObject current = groupsOf(2,
        new JSONObject().put("*", dbEntry("admin", group(), "a", group("readRecord")).put("extra", "kept"))
            .put("db1", dbEntry("x", group("readRecord"))));
    final JSONObject imported = groupsOf(2,
        new JSONObject().put("*", dbEntry("a", group("createRecord"), "b", group()))
            .put("db2", dbEntry("y", group())));

    final JSONObject result = SecurityBackupDocument.groups(current, imported, MERGE);
    final JSONObject databases = result.getJSONObject("databases");

    assertThat(databases.keySet()).containsExactlyInAnyOrder("*", "db1", "db2");
    final JSONObject wildcard = databases.getJSONObject("*");
    assertThat(wildcard.getString("extra")).isEqualTo("kept");
    assertThat(wildcard.getJSONObject("groups").keySet()).containsExactlyInAnyOrder("admin", "a", "b");
    assertThat(wildcard.getJSONObject("groups").getJSONObject("a").toString()).isEqualTo(group("createRecord").toString());
    assertThat(databases.getJSONObject("db1").getJSONObject("groups").has("x")).isTrue();
    assertThat(databases.getJSONObject("db2").getJSONObject("groups").has("y")).isTrue();
    assertThat(result.getInt("version")).isEqualTo(ServerSecurity.LATEST_VERSION);
  }

  @Test
  void replaceGroupsKeepsOnlyTheImportedOnes() {
    final JSONObject current = groupsOf(2,
        new JSONObject().put("*", dbEntry("admin", group(), "a", group())).put("db1", dbEntry("x", group())));
    final JSONObject imported = groupsOf(2, new JSONObject().put("*", dbEntry("admin", group(), "b", group())));

    final JSONObject databases = SecurityBackupDocument.groups(current, imported, REPLACE).getJSONObject("databases");

    assertThat(databases.keySet()).containsExactly("*");
    assertThat(databases.getJSONObject("*").getJSONObject("groups").keySet()).containsExactlyInAnyOrder("admin", "b");
  }

  @Test
  void olderGroupsAreMigratedOnACopy() {
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      final JSONObject current = groupsDocument(2);
      final JSONObject imported = groupsOf(1,
          new JSONObject().put("db1", dbEntry("admin", new JSONObject().put("access", new JSONArray().put("updateSchema")))));
      final String currentBefore = current.toString();
      final String importedBefore = imported.toString();

      final JSONObject result = SecurityBackupDocument.groups(current, imported, mode);

      assertThat(result.getInt("version")).isEqualTo(ServerSecurity.LATEST_VERSION);
      assertThat(result.getJSONObject("databases").getJSONObject("db1").getJSONObject("groups").getJSONObject("admin")
          .getJSONArray("access").toList()).containsExactly("updateSchema", "updateDatabaseSettings");
      assertThat(current.toString()).isEqualTo(currentBefore);
      assertThat(imported.toString()).isEqualTo(importedBefore);
    }
  }

  // -------------------------------------------------------------------------------------------------------------- API TOKENS

  @Test
  void mergeTokensImportedWinsOnSameHashOrName() {
    final JSONObject current = tokens(token("sameHash", TOKEN_A), token("sameName", TOKEN_B), token("other", TOKEN_C));
    final JSONObject imported = tokens(token("renamed", TOKEN_A), token("sameName", ApiTokenConfiguration.hashToken("d")));

    final JSONObject result = SecurityBackupDocument.apiTokens(current, imported, MERGE, NOW);

    assertThat(tokenNames(result)).containsExactlyInAnyOrder("other", "renamed", "sameName");
    assertThat(result.getJSONArray("tokens").toString()).doesNotContain(TOKEN_B);
    assertThat(result.getInt("version")).isEqualTo(1);
  }

  @Test
  void replaceTokensKeepsOnlyTheImportedOnes() {
    final JSONObject result = SecurityBackupDocument.apiTokens(tokens(token("a", TOKEN_A)), tokens(token("b", TOKEN_B)), REPLACE,
        NOW);

    assertThat(tokenNames(result)).containsExactly("b");
  }

  @Test
  void expiredTokensAreNotImported() {
    final JSONObject current = tokens(token("a", TOKEN_A));
    final JSONObject imported = tokens(token("a", TOKEN_B).put("expiresAt", NOW - 1),
        token("live", TOKEN_C).put("expiresAt", NOW + 1));

    final JSONObject merged = SecurityBackupDocument.apiTokens(current, imported, MERGE, NOW);
    assertThat(tokenNames(merged)).containsExactlyInAnyOrder("a", "live");
    assertThat(merged.getJSONArray("tokens").toString()).contains(TOKEN_A).doesNotContain(TOKEN_B);

    assertThat(tokenNames(SecurityBackupDocument.apiTokens(current, imported, REPLACE, NOW))).containsExactly("live");
  }

  @Test
  void apiTokensDoesNotMutateTheInputs() {
    final JSONObject current = tokens(token("a", TOKEN_A));
    final JSONObject imported = tokens(token("b", TOKEN_B));
    final String currentBefore = current.toString();
    final String importedBefore = imported.toString();

    final JSONObject result = SecurityBackupDocument.apiTokens(current, imported, MERGE, NOW);
    result.getJSONArray("tokens").getJSONObject(0).put("name", "changed");
    result.getJSONArray("tokens").getJSONObject(1).put("name", "changed");

    assertThat(current.toString()).isEqualTo(currentBefore);
    assertThat(imported.toString()).isEqualTo(importedBefore);
  }

  // -------------------------------------------------------------------------------------------------------------- VALIDATION

  @Test
  void refusesAnUnknownVersion() {
    for (final Object version : new Object[] { 2, 0, "1", 1.5, new JSONObject() })
      assertProblem(valid().put("version", version), "version");

    final JSONObject missing = valid();
    missing.remove("version");
    assertProblem(missing, "version");
    assertProblem(null, "document");
  }

  @Test
  void refusesAMissingSection() {
    for (final String section : new String[] { "users", "groups", "apiTokens" }) {
      final JSONObject document = valid();
      document.remove(section);
      assertProblem(document, "'" + section + "'");
      assertProblem(valid().put(section, "none"), "'" + section + "'");
      assertProblem(valid().put(section, JSONObject.NULL), "'" + section + "'");
    }
  }

  @Test
  void refusesAnInvalidUserName() {
    assertProblem(withUsers(user(" bob", HASH)), "users[0]", "whitespace");
    assertProblem(withUsers(user("apitoken:x", HASH)), "users[0]", "apitoken:");
    assertProblem(withUsers(user("", HASH)), "users[0]", "name");
    assertProblem(withUsers(new JSONObject().put("password", HASH)), "users[0]", "name");
    assertProblem(withUsers(new JSONObject().put("name", 12)), "users[0]", "name");
    assertProblem(valid().put("users", new JSONArray().put("bob")), "users[0]", "object");
  }

  @Test
  void refusesUnreadableDatabasesOfAUser() {
    assertProblem(withUsers(user("bob", HASH).put("databases", "db")), "bob", "databases");
    assertProblem(withUsers(user("bob", HASH).put("databases", JSONObject.NULL)), "bob", "databases");
    assertProblem(withUsers(user("bob", HASH).put("databases", new JSONObject().put("db", 1))), "bob", "databases.db");
  }

  @Test
  void refusesDuplicateUserNames() {
    assertProblem(withUsers(user("bob", HASH), user("bob", HASH_2)), "users[1]", "bob", "duplicate");
  }

  @Test
  void acceptsAUserWithoutPasswordAndWithUnknownDatabaseAndGroup() {
    final JSONObject document = withUsers(new JSONObject().put("name", "bob")
        .put("databases", new JSONObject().put("notRestoredYet", new JSONArray().put("noSuchGroup"))));

    assertThat(SecurityBackupDocument.problems(document, MERGE, ALGORITHM, ITERATIONS)).isEmpty();
  }

  @Test
  void refusesARootWithoutAPasswordInBothModes() {
    final JSONObject absent = new JSONObject().put("name", "root");
    for (final JSONObject root : new JSONObject[] { absent, user("root", HASH).put("password", JSONObject.NULL), user("root", "") })
      for (final SecurityImportMode mode : SecurityImportMode.values())
        assertThat(SecurityBackupDocument.problems(withUsers(root), mode, ALGORITHM, ITERATIONS)).singleElement().asString()
            .contains("users[0]", "'root'", "password");
  }

  @Test
  void refusesAPasswordThatIsNotAnEncodedHashAndNeverRepeatsIt() {
    final String[] bad = { "clearTextSecret", "PBKDF2WithHmacSHA256$65536$c2FsdA==",
        "MD5$65536$c2FsdA==$" + DIGEST,
        "PBKDF2WithHmacSHA256$0$c2FsdA==$" + DIGEST, "PBKDF2WithHmacSHA256$x$c2FsdA==$" + DIGEST,
        "PBKDF2WithHmacSHA256$65536$not base64!$" + DIGEST, "PBKDF2WithHmacSHA256$65536$c2FsdA==$",
        "PBKDF2WithHmacSHA256$65536$c2FsdA==$" + DIGEST + "$" };
    for (final String password : bad) {
      final List<String> problems = assertProblem(withUsers(user("bob", password)), "users[0]", "bob", "password");
      assertThat(String.join("\n", problems)).doesNotContain(password);
    }
    assertProblem(withUsers(user("bob", HASH).put("password", 1234)), "bob", "password");
    assertProblem(withUsers(user("bob", HASH).put("password", JSONObject.NULL)), "bob", "password");
  }

  /** The server compares the whole digest, so no password would ever match one of another length. */
  @Test
  void refusesADigestOfAnotherLength() {
    for (final int length : new int[] { 8, 31, 33, 64 }) {
      final String digest = Base64.getEncoder().encodeToString(new byte[length]);
      for (final String name : new String[] { "bob", "root" })
        assertProblem(withUsers(user(name, ALGORITHM + "$65536$c2FsdHNhbHQ=$" + digest)), "users[0]", "'" + name + "'", "password");
    }
  }

  /** The export logs the problems, so a secret pasted in the wrong place must not come back in one. */
  @Test
  void neverRepeatsARefusedPermission() {
    final JSONArray pasted = new JSONArray().put("pasted-secret");
    final JSONObject types = new JSONObject().put("Doc", new JSONObject().put("access", pasted));
    final List<List<String>> all = List.of(
        assertProblem(withGroups(new JSONObject().put("db1", dbEntry("g", new JSONObject().put("access", pasted)))), "'g'", "access"),
        assertProblem(withGroups(new JSONObject().put("db1", dbEntry("g", new JSONObject().put("types", types)))), "'g'", "types.Doc"),
        assertProblem(withTokens(token("ci", TOKEN_A).put("permissions", new JSONObject().put("types", types))), "'ci'",
            "permissions.types.Doc"),
        assertProblem(withTokens(token("ci", TOKEN_A).put("permissions", new JSONObject().put("database", pasted))), "'ci'",
            "permissions.database"));
    assertThat(all).allSatisfy(problems -> assertThat(String.join("\n", problems)).doesNotContain("pasted-secret"));
  }

  @Test
  void acceptsAHashProducedByTheServer() {
    final ServerSecurity security = new ServerSecurity(null, new ContextConfiguration(), "./target");
    final String encoded = security.encodePassword("a password");

    assertThat(SecurityBackupDocument.problems(withUsers(user("bob", encoded)), MERGE, ALGORITHM, ITERATIONS)).isEmpty();
  }

  @Test
  void refusesAGroupsDocumentOfAnUnusableShape() {
    assertProblem(valid().put("groups", new JSONObject().put("version", 2)), "groups", "databases");
    assertProblem(valid().put("groups", new JSONObject().put("databases", new JSONObject())), "groups", "version");
    assertProblem(withGroups(new JSONObject().put("db1", 1)), "db1");
    assertProblem(withGroups(new JSONObject().put("db1", new JSONObject().put("groups", new JSONArray()))), "db1", "groups");
    assertProblem(withGroups(new JSONObject().put("db1", new JSONObject().put("groups", new JSONObject().put("g", "x")))), "db1",
        "'g'");
  }

  @Test
  void refusesAGroupsVersionThisServerCannotRead() {
    assertProblem(valid().put("groups", groupsDocument(ServerSecurity.LATEST_VERSION + 1)), "groups", "version");
    assertProblem(valid().put("groups", groupsDocument(2).put("version", "2")), "groups", "version");
  }

  @Test
  void refusesAGroupTheServerCannotRead() {
    assertProblem(withGroups(new JSONObject().put("db1", dbEntry("g", new JSONObject().put("access", "updateSchema")))), "db1",
        "'g'", "access");
    assertProblem(withGroups(new JSONObject().put("db1", dbEntry("g", group("fly")))), "db1", "'g'", "item 0");
  }

  @Test
  void anOlderGroupsVersionIsAcceptedAndNotMigratedByValidation() {
    final JSONObject document = valid().put("groups", groupsDocument(1));
    final String before = document.toString();

    assertThat(SecurityBackupDocument.problems(document, REPLACE, ALGORITHM, ITERATIONS)).isEmpty();
    assertThat(document.toString()).isEqualTo(before);
  }

  @Test
  void replaceRequiresTheWildcardAdminGroup() {
    final JSONObject document = withGroups(new JSONObject().put("db1", dbEntry("admin", group())));

    assertThat(SecurityBackupDocument.problems(document, MERGE, ALGORITHM, ITERATIONS)).isEmpty();
    assertThat(SecurityBackupDocument.problems(document, REPLACE, ALGORITHM, ITERATIONS)).singleElement().asString()
        .contains("admin", "'*'");
  }

  @Test
  void refusesATokenHashNotProducedByTheServer() {
    for (final String hash : new String[] { "abc", TOKEN_A.toUpperCase(), "at-" + TOKEN_A }) {
      final List<String> problems = assertProblem(withTokens(token("ci", hash)), "tokens[0]", "ci", "tokenHash");
      assertThat(String.join("\n", problems)).doesNotContain(hash);
    }
    final JSONObject missing = token("ci", TOKEN_A);
    missing.remove("tokenHash");
    assertProblem(withTokens(missing), "tokens[0]", "tokenHash");
  }

  @Test
  void refusesAClearTextToken() {
    final List<String> problems = assertProblem(withTokens(token("ci", TOKEN_A).put("token", "at-clearTextSecret")), "tokens[0]",
        "clear-text");
    assertThat(String.join("\n", problems)).doesNotContain("clearTextSecret").doesNotContain(TOKEN_A);
  }

  @Test
  void refusesATokenTheServerCannotUse() {
    assertProblem(withTokens(token("ci", TOKEN_A).put("permissions", new JSONObject().put("database", "x"))), "ci",
        "permissions");
    assertProblem(withTokens(token("ci", TOKEN_A).put("permissions", "all")), "ci", "permissions");
    assertProblem(withTokens(token("ci", TOKEN_A).put("database", 1)), "ci", "database");
    assertProblem(withTokens(token("ci", TOKEN_A).put("expiresAt", "tomorrow")), "ci", "expiresAt");
    assertProblem(withTokens(token("ci", TOKEN_A).put("createdAt", "today")), "ci", "createdAt");
    assertProblem(withTokens(token("", TOKEN_A)), "tokens[0]", "name");
    assertProblem(valid().put("apiTokens", new JSONObject()), "apiTokens", "tokens");
    assertProblem(valid().put("apiTokens", new JSONObject().put("tokens", new JSONArray().put(1))), "tokens[0]", "object");
  }

  @Test
  void refusesDuplicateTokens() {
    final List<String> sameHash = assertProblem(withTokens(token("a", TOKEN_A), token("b", TOKEN_A)), "tokens[1]", "duplicate",
        "tokenHash");
    assertThat(String.join("\n", sameHash)).doesNotContain(TOKEN_A);
    assertProblem(withTokens(token("a", TOKEN_A), token("a", TOKEN_B)), "tokens[1]", "duplicate", "name");
  }

  @Test
  void reportsAllProblemsTogether() {
    final JSONObject document = SecurityBackupDocument.of(array(user(" bob", "secret")),
        groupsOf(2, new JSONObject().put("db1", dbEntry("g", group("fly")))), tokens(token("ci", "abc")));

    final List<String> problems = SecurityBackupDocument.problems(document, REPLACE, ALGORITHM, ITERATIONS);

    assertThat(problems).hasSize(5);
    assertThat(String.join("\n", problems)).contains("whitespace", "password", "item 0", "'*'", "tokenHash");
  }

  @Test
  void neverThrowsOnMalformedValues() {
    final Object[] junk = { JSONObject.NULL, 1, true, "x", new JSONArray(), new JSONArray().put(1).put(JSONObject.NULL),
        new JSONObject(), new JSONObject().put("x", JSONObject.NULL) };
    final List<JSONObject> documents = new ArrayList<>();
    for (final Object value : junk) {
      for (final String key : new String[] { "version", "users", "groups", "apiTokens" })
        documents.add(valid().put(key, value));
      documents.add(valid().put("users", new JSONArray().put(value)));
      for (final String key : new String[] { "name", "password", "databases" })
        documents.add(withUsers(user("bob", HASH).put(key, value)));
      for (final String key : new String[] { "version", "databases" })
        documents.add(valid().put("groups", groupsDocument(2).put(key, value)));
      documents.add(withGroups(new JSONObject().put("*", value)));
      documents.add(withGroups(new JSONObject().put("*", new JSONObject().put("groups", value))));
      documents.add(withGroups(new JSONObject().put("*", dbEntry("admin", new JSONObject().put("types", value)))));
      documents.add(valid().put("apiTokens", new JSONObject().put("tokens", value)));
      for (final String key : new String[] { "name", "tokenHash", "database", "permissions", "expiresAt", "createdAt" })
        documents.add(withTokens(token("ci", TOKEN_A).put(key, value)));
    }

    for (final JSONObject document : documents)
      for (final SecurityImportMode mode : SecurityImportMode.values())
        SecurityBackupDocument.problems(document, mode, ALGORITHM, ITERATIONS);
  }

  @Test
  void reportsANumberTooLargeToReadInsteadOfThrowing() {
    final String huge = "1e5000";
    assertUnreadable("{'version':" + huge + "}", "version");
    for (final String section : new String[] { "users", "groups", "apiTokens" })
      assertUnreadable("{'version':1,'" + section + "':" + huge + "}", "'" + section + "'");

    final String user = "{'name':'bob','databases':{'db':[" + huge + "]}}";
    assertUnreadable(documentText("[" + user + "]", "{'version':2,'databases':{}}", "[]"), "users[0] 'bob'");
    assertUnreadable(documentText("[{'name':" + huge + "}]", "{'version':2,'databases':{}}", "[]"), "users[0]");
    assertUnreadable(documentText("[" + huge + "]", "{'version':2,'databases':{}}", "[]"), "users[0]");

    assertUnreadable(documentText("[]", "{'version':" + huge + ",'databases':{}}", "[]"), "groups");
    assertUnreadable(documentText("[]", "{'version':2,'databases':" + huge + "}", "[]"), "groups");
    assertUnreadable(documentText("[]", "{'version':2,'databases':{'db1':" + huge + "}}", "[]"), "'db1'");
    assertUnreadable(documentText("[]", "{'version':2,'databases':{'db1':{'groups':{'g':{'access':[" + huge + "]}}}}}", "[]"),
        "'db1' group 'g'");
    assertUnreadable(documentText("[]", "{'version':2,'databases':{'db1':{'groups':{'g':{'resultSetLimit':" + huge + "}}}}}", "[]"),
        "'db1' group 'g'");

    assertUnreadable(documentText("[]", "{'version':2,'databases':{}}", huge), "tokens");
    assertUnreadable(documentText("[]", "{'version':2,'databases':{}}", "[" + huge + "]"), "tokens[0]");
    assertUnreadable(documentText("[]", "{'version':2,'databases':{}}",
        "[{'name':'ci','tokenHash':'" + TOKEN_A + "','database':'*','permissions':{},'expiresAt':" + huge + "}]"), "tokens[0] 'ci'");
    assertUnreadable(documentText("[]", "{'version':2,'databases':{}}",
        "[{'name':'ci','tokenHash':'" + TOKEN_A + "','database':'*','permissions':{'database':[" + huge + "]}}]"), "tokens[0] 'ci'");
  }

  @Test
  void refusesAGroupLimitThatCannotBeReadAsALong() {
    for (final String key : new String[] { "resultSetLimit", "readTimeout" })
      for (final Object value : new Object[] { "many", JSONObject.NULL, new JSONObject(), 1e30, true })
        assertProblem(withGroups(new JSONObject().put("db1", dbEntry("g", group().put(key, value)))), "'db1'", "'g'", key);
  }

  @Test
  void refusesATokenNumberThatCannotBeReadAsALong() {
    for (final String key : new String[] { "expiresAt", "createdAt" })
      assertProblem(withTokens(token("ci", TOKEN_A).put(key, 1e30)), "tokens[0]", "'ci'", key);
    for (final Object suffix : new Object[] { 1234, JSONObject.NULL, new JSONObject() })
      assertProblem(withTokens(token("ci", TOKEN_A).put("tokenSuffix", suffix)), "tokens[0]", "'ci'", "tokenSuffix");
  }

  @Test
  void refusesAHashThatIsNotInCanonicalForm() {
    for (final String password : new String[] { "PBKDF2WithHmacSHA256$+65536$c2FsdHNhbHQ=$" + DIGEST,
        "PBKDF2WithHmacSHA256$065536$c2FsdHNhbHQ=$" + DIGEST,
        "PBKDF2WithHmacSHA256$65536$c2FsdHNhbHQ$" + DIGEST,
        "PBKDF2WithHmacSHA256$65536$c2FsdHNhbHQ=$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNoaGFzaGhhc2g" })
      assertProblem(withUsers(user("bob", password)), "users[0]", "'bob'", "password");
  }

  /** Every login of the user pays for the iterations, so a document cannot ask for any number of them. */
  @Test
  void refusesAHashWithTooManyIterations() {
    final String atTheLimit = HASH.replace("$65536$", "$1000000$");
    final String overTheLimit = HASH.replace("$65536$", "$1000001$");
    assertThat(atTheLimit).isNotEqualTo(HASH);

    assertThat(SecurityBackupDocument.problems(withUsers(user("bob", atTheLimit)), MERGE, ALGORITHM, ITERATIONS)).isEmpty();
    assertProblem(withUsers(user("bob", overTheLimit)), "users[0]", "'bob'", "1000000 iterations",
        GlobalConfiguration.SERVER_SECURITY_SALT_ITERATIONS.getKey());
    assertProblem(withUsers(user("bob", HASH.replace("$65536$", "$2147483647$"))), "users[0]", "'bob'", "iterations");

    // A server configured with more takes back what it exports
    assertThat(SecurityBackupDocument.problems(withUsers(user("bob", overTheLimit)), MERGE, ALGORITHM, 1_000_001)).isEmpty();
  }

  @Test
  void refusesAPasswordHashedWithAnotherAlgorithm() {
    final String other = HASH.replace("SHA256", "SHA512");
    final String setting = GlobalConfiguration.SERVER_SECURITY_ALGORITHM.getKey();
    for (final String name : new String[] { "bob", "root" })
      assertProblem(withUsers(user(name, other)), "'" + name + "'", "PBKDF2WithHmacSHA512", ALGORITHM, setting);

    assertThat(SecurityBackupDocument.problems(withUsers(user("bob", other)), MERGE, "PBKDF2WithHmacSHA512", ITERATIONS)).isEmpty();
  }

  @Test
  void neverRepeatsAnImplausibleAlgorithmName() {
    for (final String name : new String[] { "my secret", "p@ss!", "x".repeat(65) }) {
      final List<String> problems = assertProblem(withUsers(user("bob", name + "$65536$c2FsdA==$" + DIGEST)), "'bob'",
          "password", GlobalConfiguration.SERVER_SECURITY_ALGORITHM.getKey());
      assertThat(String.join("\n", problems)).doesNotContain(name);
    }
  }

  @Test
  void quotesOnlyAStandardAlgorithmName() {
    for (final String first : new String[] { "Tr0ub4dor", "PBKDF2secret", "PBKDF2WithHmacSHA2561" }) {
      final List<String> problems = assertProblem(withUsers(user("bob", first + "$2024$Pass$" + DIGEST)), "'bob'",
          "an unrecognized algorithm", ALGORITHM, GlobalConfiguration.SERVER_SECURITY_ALGORITHM.getKey());
      // "password" is the name of the field, not a piece of this one
      assertThat(String.join("\n", problems).replace("'password'", "")).doesNotContain(first, "2024", "Pass", DIGEST);
    }

    for (final String standard : new String[] { "PBKDF2WithHmacSHA1", "PBKDF2WithHmacSHA224", "PBKDF2WithHmacSHA384",
        "PBKDF2WithHmacSHA512", "PBKDF2WithHmacSHA512/224", "PBKDF2WithHmacSHA512/256" })
      assertProblem(withUsers(user("bob", HASH.replace(ALGORITHM, standard))), "'bob'", "'" + standard + "'", ALGORITHM);
  }

  /** The export counts what is stored, which nothing has validated. */
  @Test
  void countsOnlyTheGroupsThatAreObjects() {
    assertThat(SecurityBackupDocument.countGroups(new JSONObject("""
        {"databases":{"a":[],"b":"x","c":null,"d":1e5000,"e":{},"f":{"groups":[1,2]},"g":{"groups":null},"h":{"groups":1e5000},
        "i":{"groups":{"one":{},"two":[],"three":null,"four":1e5000,"five":{}}}}}"""))).isEqualTo(2);
    assertThat(SecurityBackupDocument.countGroups(new JSONObject())).isZero();
    assertThat(SecurityBackupDocument.countGroups(new JSONObject("{\"databases\":[]}"))).isZero();
  }

  @Test
  void groupsReturnsADatabaseEntryWithoutGroupsWithAnEmptyOne() {
    final JSONObject imported = groupsOf(2, new JSONObject().put("db1", new JSONObject()));
    final JSONObject current = groupsOf(2, new JSONObject().put("db2", new JSONObject()));

    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      final JSONObject databases = SecurityBackupDocument.groups(current, imported, mode).getJSONObject("databases");
      for (final String database : databases.keySet())
        assertThat(databases.getJSONObject(database).getJSONObject("groups").isEmpty()).isTrue();
    }
    assertThat(imported.getJSONObject("databases").getJSONObject("db1").has("groups")).isFalse();
  }

  // Regression: #16287 a merge names the entry of the groups in force it cannot read, instead of a JSONException
  @Test
  void mergeRefusesGroupsInForceWhoseEntryOfAnImportedDatabaseIsNotAnObject() {
    final JSONObject imported = groupsOf(2, new JSONObject().put("*", dbEntry("admin", group()))
        .put("entry", dbEntry("a", group())).put("groups", dbEntry("a", group())).put("nullEntry", dbEntry())
        .put("nullGroups", dbEntry("a", group())).put("fine", dbEntry("a", group())).put("new", dbEntry("a", group())));
    final JSONObject current = new JSONObject("""
        {"version":2,"databases":{"*":{"groups":{"admin":{}}},"entry":[],"groups":{"groups":[]},"nullEntry":null,
        "nullGroups":{"groups":null},"fine":{"groups":{"b":{}}},"notImported":"x","alsoNotImported":{"groups":1}}}""");
    final String currentBefore = current.toString();
    final String importedBefore = imported.toString();

    assertThatThrownBy(() -> SecurityBackupDocument.groups(current, imported, MERGE))
        .isInstanceOfSatisfying(SecurityGroupsNotMergeableException.class, e -> {
          assertThat(e.databases()).containsExactlyInAnyOrder("entry", "groups", "nullEntry", "nullGroups");
          assertThat(e.getMessage()).contains("nothing was changed", SecurityGroupFileRepository.FILE_NAME,
                  "not in the imported document", "database 'entry' is not a JSON object",
                  "database 'groups' has a 'groups' that is not a JSON object", "database 'nullEntry' is not a JSON object",
                  "database 'nullGroups' has a 'groups' that is not a JSON object")
              .doesNotContain("'fine'", "'notImported'", "'alsoNotImported'", "'new'", "'*'");
        });
    assertThat(current.toString()).isEqualTo(currentBefore);
    assertThat(imported.toString()).isEqualTo(importedBefore);
  }

  // Regression: #16287 only what the merge has to read is checked, and a replace reads nothing of the groups in force
  @Test
  void aMalformedEntryOfTheGroupsInForceIsLeftAloneWhereTheMergeDoesNotReadIt() {
    final JSONObject current = new JSONObject("""
        {"version":2,"databases":{"*":{"groups":{"admin":{}}},"notImported":[],"withoutImportedGroups":{"groups":[]}}}""");
    final JSONObject imported = groupsOf(2, new JSONObject().put("*", dbEntry("admin", group(), "a", group()))
        .put("withoutImportedGroups", new JSONObject()));

    final JSONObject merged = SecurityBackupDocument.groups(current, imported, MERGE).getJSONObject("databases");
    assertThat(merged.getJSONObject("*").getJSONObject("groups").keySet()).containsExactlyInAnyOrder("admin", "a");
    assertThat(merged.get("notImported")).isInstanceOf(JSONArray.class);
    assertThat(merged.getJSONObject("withoutImportedGroups").get("groups")).isInstanceOf(JSONArray.class);

    final JSONObject malformed = new JSONObject("{\"version\":2,\"databases\":{\"*\":[],\"db\":{\"groups\":[]}}}");
    final JSONObject replacing = groupsOf(2, new JSONObject().put("*", dbEntry("admin", group())).put("db", dbEntry("a", group())));
    final JSONObject replaced = SecurityBackupDocument.groups(malformed, replacing, REPLACE).getJSONObject("databases");
    assertThat(replaced.getJSONObject("*").getJSONObject("groups").keySet()).containsExactly("admin");
    assertThat(replaced.getJSONObject("db").getJSONObject("groups").keySet()).containsExactly("a");
  }

  // Regression: #16287 the message is sent to the client, so it stays short and on one line whatever the file holds
  @Test
  void theRefusalOfAMergeNamesABoundedNumberOfDatabasesOnOneLine() {
    final JSONObject currentDatabases = new JSONObject().put("line\nbreak", new JSONArray());
    final JSONObject importedDatabases = new JSONObject().put("*", dbEntry("admin", group())).put("line\nbreak", dbEntry());
    for (int i = 0; i < 30; i++) {
      currentDatabases.put("db" + i, new JSONArray());
      importedDatabases.put("db" + i, dbEntry());
    }

    assertThatThrownBy(
        () -> SecurityBackupDocument.groups(groupsOf(2, currentDatabases), groupsOf(2, importedDatabases), MERGE))
        .isInstanceOfSatisfying(SecurityGroupsNotMergeableException.class, e -> {
          assertThat(e.databases()).hasSize(31);
          assertThat(e.getMessage()).contains("and 21 more").doesNotContain("\n");
        });
  }

  @Test
  void everyValidDocumentCanBeMergedAndThenRead() {
    final List<JSONObject> documents = new ArrayList<>();
    documents.add(valid());
    documents.add(SecurityBackupDocument.of(new JSONArray(), groupsOf(2, new JSONObject()), tokens()));
    documents.add(withUsers(new JSONObject().put("name", "bob"),
        new JSONObject().put("name", "carol").put("databases", new JSONObject().put("db", "admin"))));
    documents.add(valid().put("groups", groupsDocument(1)));
    documents.add(withGroups(new JSONObject().put("db1", new JSONObject())));
    documents.add(withGroups(new JSONObject().put("*", dbEntry("admin", new JSONObject(), "g",
        group("readRecord").put("resultSetLimit", 10).put("readTimeout", "500")))));
    documents.add(withTokens(token("a", TOKEN_A).put("expiresAt", NOW + 1).put("createdAt", 5).put("tokenSuffix", "abcd")));
    final JSONObject bare = token("b", TOKEN_B);
    bare.remove("expiresAt");
    documents.add(withTokens(bare));

    final JSONObject current = valid();
    for (final JSONObject document : documents) {
      assertThat(SecurityBackupDocument.problems(document, MERGE, ALGORITHM, ITERATIONS)).isEmpty();
      for (final SecurityImportMode mode : SecurityImportMode.values()) {
        if (!SecurityBackupDocument.problems(document, mode, ALGORITHM, ITERATIONS).isEmpty())
          continue;
        readUsers(SecurityBackupDocument.users(current.getJSONArray("users"), document.getJSONArray("users"), mode, true));
        readGroups(SecurityBackupDocument.groups(current.getJSONObject("groups"), document.getJSONObject("groups"), mode));
        readTokens(SecurityBackupDocument.apiTokens(current.getJSONObject("apiTokens"), document.getJSONObject("apiTokens"), mode,
            NOW));
      }
    }
  }

  // ----------------------------------------------------------------------------------------------------------------- HELPERS

  private static String documentText(final String users, final String groups, final String tokens) {
    return "{'version':1,'users':" + users + ",'groups':" + groups + ",'apiTokens':{'tokens':" + tokens + "}}";
  }

  private static void assertUnreadable(final String text, final String entry) {
    final JSONObject document = new JSONObject(text.replace('\'', '"'));
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      final List<String> problems = SecurityBackupDocument.problems(document, mode, ALGORITHM, ITERATIONS);
      assertThat(problems).anySatisfy(problem -> assertThat(problem).contains(entry));
      assertThat(String.join("\n", problems)).doesNotContain("Number token", "Exception");
    }
  }

  // The reads of ServerSecurityUser
  private static void readUsers(final JSONArray users) {
    for (int i = 0; i < users.length(); i++) {
      final JSONObject user = users.getJSONObject(i);
      user.getString("name");
      if (user.has("password"))
        user.getString("password");
      if (user.has("databases"))
        user.getJSONObject("databases");
    }
  }

  // The reads of ServerControlPlane.listGroups and ServerSecurityDatabaseUser
  private static void readGroups(final JSONObject document) {
    final JSONObject databases = document.getJSONObject("databases");
    for (final String database : databases.keySet()) {
      final JSONObject groups = databases.getJSONObject(database).getJSONObject("groups");
      for (final String name : groups.keySet()) {
        final JSONObject group = groups.getJSONObject(name);
        for (final String key : new String[] { "resultSetLimit", "readTimeout" })
          if (group.has(key))
            group.getLong(key);
        if (group.has("access"))
          group.getJSONArray("access");
      }
    }
  }

  // The reads of ServerControlPlane.listApiTokens
  private static void readTokens(final JSONObject document) {
    final JSONArray list = document.getJSONArray("tokens");
    for (int i = 0; i < list.length(); i++) {
      final JSONObject token = list.getJSONObject(i);
      token.getString("name");
      token.getString("database");
      token.getString("tokenHash");
      token.getString("tokenSuffix", "");
      token.getLong("expiresAt", 0);
      token.getLong("createdAt", 0);
      token.getJSONObject("permissions");
      ApiTokenConfiguration.isExpired(token, NOW);
    }
  }

  private static List<String> assertProblem(final JSONObject document, final String... fragments) {
    final List<String> problems = SecurityBackupDocument.problems(document, MERGE, ALGORITHM, ITERATIONS);
    assertThat(problems).anySatisfy(problem -> assertThat(problem).contains(fragments));
    return problems;
  }

  private static JSONObject valid() {
    return SecurityBackupDocument.of(array(user("root", HASH)), groupsDocument(2), tokens(token("ci", TOKEN_A)));
  }

  private static JSONObject withUsers(final JSONObject... users) {
    return valid().put("users", array(users));
  }

  private static JSONObject withGroups(final JSONObject databases) {
    return valid().put("groups", groupsOf(2, databases));
  }

  private static JSONObject withTokens(final JSONObject... list) {
    return valid().put("apiTokens", tokens(list));
  }

  private static JSONArray array(final JSONObject... items) {
    final JSONArray array = new JSONArray();
    for (final JSONObject item : items)
      array.put(item);
    return array;
  }

  private static JSONObject user(final String name, final String password) {
    return new JSONObject().put("name", name).put("password", password).put("databases", new JSONObject());
  }

  private static JSONObject group(final String... recordAccess) {
    return new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", new JSONObject().put("access", new JSONArray(recordAccess))));
  }

  private static JSONObject dbEntry(final Object... namesAndGroups) {
    final JSONObject groups = new JSONObject();
    for (int i = 0; i < namesAndGroups.length; i += 2)
      groups.put((String) namesAndGroups[i], namesAndGroups[i + 1]);
    return new JSONObject().put("groups", groups);
  }

  private static JSONObject groupsOf(final int version, final JSONObject databases) {
    return new JSONObject().put("version", version).put("databases", databases);
  }

  private static JSONObject groupsDocument(final int version) {
    return groupsOf(version, new JSONObject().put("*", dbEntry("admin", group())));
  }

  private static JSONObject token(final String name, final String hash) {
    return new JSONObject().put("name", name).put("tokenHash", hash).put("database", "*").put("expiresAt", 0)
        .put("permissions", new JSONObject());
  }

  private static JSONObject tokens(final JSONObject... list) {
    return new JSONObject().put("version", 1).put("tokens", array(list));
  }

  private static List<String> names(final JSONArray users) {
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < users.length(); i++)
      names.add(users.getJSONObject(i).getString("name"));
    return names;
  }

  private static List<String> tokenNames(final JSONObject document) {
    return names(document.getJSONArray("tokens"));
  }

  private static String passwordOf(final JSONArray users, final String name) {
    for (int i = 0; i < users.length(); i++)
      if (name.equals(users.getJSONObject(i).getString("name")))
        return users.getJSONObject(i).getString("password");
    return null;
  }
}
