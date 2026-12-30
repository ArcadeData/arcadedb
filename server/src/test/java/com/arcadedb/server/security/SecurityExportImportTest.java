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
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.ServedDatabases;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.UnstartedHttpServers;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

import static com.arcadedb.server.security.SecurityImportMode.MERGE;
import static com.arcadedb.server.security.SecurityImportMode.REPLACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #15716: the export of users, groups and API tokens, and their import on a single server and on a cluster. What an
 * accepted document looks like and how it is merged is {@link SecurityBackupDocumentTest}'s.
 */
class SecurityExportImportTest {
  @RegisterExtension
  static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();
  @RegisterExtension
  static final ServedDatabases      SERVED       = new ServedDatabases();

  private static final String       CONFIG_PATH = "target/test-security-15716";
  private static final String       DATABASE    = "graph";
  private static final List<String> FILES       = List.of(SecurityUserFileRepository.FILE_NAME,
      SecurityGroupFileRepository.FILE_NAME, ApiTokenConfiguration.FILE_NAME);

  private FixtureServer      server;
  private ServerSecurity     security;
  private ServerControlPlane controlPlane;
  private FixtureHAPlugin    ha;

  @BeforeEach
  void setUp() {
    GlobalConfiguration.SERVER_SECURITY_SALT_ITERATIONS.setValue(1000);
    startFreshServer();
  }

  @AfterEach
  void tearDown() {
    if (security != null)
      security.stopService();
    GlobalConfiguration.SERVER_SECURITY_SALT_ITERATIONS.reset();
    FileUtils.deleteRecursively(new File(CONFIG_PATH));
  }

  // ------------------------------------------------------------------------------------------------------------ SINGLE SERVER

  @Test
  void aServerRebuiltFromTheExportAcceptsTheSameLogins() {
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      startFreshServer();
      security.createUser(user("alice", "alice-password", "editors"));
      controlPlane.saveGroup(DATABASE, "editors", group("updateSchema"));
      final String token = controlPlane.createApiToken("ci", DATABASE, 0, new JSONObject()).getString("token");
      // Through text, as a client keeps it
      final String exported = controlPlane.exportSecurity().toString();
      assertThat(exported).doesNotContain(token);

      startFreshServer();
      assertThat(security.existsUser("alice")).isFalse();

      final SecurityImportResult result = controlPlane.importSecurity(new JSONObject(exported), mode.name().toLowerCase(), false);

      // The default groups of '*' are in the export too
      assertThat(result.users()).as("alice, and not root").isEqualTo(1);
      assertThat(result.groups()).isEqualTo(1 + security.getDatabaseGroupsConfiguration("*").length());
      assertThat(result.apiTokens()).isEqualTo(1);
      assertEverythingWorks(token);

      // And from the files, as after a restart
      restart();
      assertEverythingWorks(token);
    }
  }

  private void assertEverythingWorks(final String token) {
    assertThat(security.authenticate("alice", "alice-password", DATABASE).getName()).isEqualTo("alice");
    assertThat(security.authenticate("root", "root-password", null)).as("root keeps its own password").isNotNull();
    assertThat(groupsOf(DATABASE).has("editors")).isTrue();
    assertThat(security.authenticateByApiToken(token).getName()).endsWith("ci");
  }

  @Test
  void replaceRemovesWhatTheDocumentDoesNotHoldAndMergeKeepsIt() {
    for (final SecurityImportMode mode : SecurityImportMode.values()) {
      startFreshServer();
      security.createUser(user("alice", "alice-password"));
      final JSONObject exported = security.exportSecurity();

      security.createUser(user("bob", "bob-password"));
      security.saveGroup(DATABASE, "editors", group());
      final String token = controlPlane.createApiToken("later", "*", 0, new JSONObject()).getString("token");

      security.importSecurityClusterWide(exported, mode, false);

      final boolean kept = mode == MERGE;
      for (int i = 0; i < 2; i++) {
        assertThat(security.getUsers()).contains("root", "alice");
        assertThat(security.existsUser("bob")).isEqualTo(kept);
        assertThat(security.groupsToJSON().getJSONObject("databases").has(DATABASE)).isEqualTo(kept);
        assertThat(security.getApiTokenConfiguration().getToken(token) != null).isEqualTo(kept);
        restart();
      }
    }
  }

  @Test
  void rootChangesOnlyOnRequestAndIsCountedOnlyThen() {
    final JSONObject exported = security.exportSecurity();
    startFreshServer("another-root-password");

    assertThat(security.importSecurityClusterWide(exported, REPLACE, false).users()).isZero();
    assertThat(security.authenticate("root", "another-root-password", null)).isNotNull();

    assertThat(security.importSecurityClusterWide(exported, REPLACE, true).users()).isEqualTo(1);
    assertThat(security.authenticate("root", "root-password", null)).isNotNull();
  }

  @Test
  void anExpiredTokenIsNeitherImportedNorCounted() {
    controlPlane.createApiToken("expired", "*", 1L, new JSONObject());
    final JSONObject exported = security.exportSecurity();
    assertThat(exported.getJSONObject("apiTokens").getJSONArray("tokens").length()).isEqualTo(1);
    startFreshServer();

    assertThat(security.importSecurityClusterWide(exported, MERGE, false).apiTokens()).isZero();
    assertThat(security.getApiTokenConfiguration().listTokens()).isEmpty();
  }

  @Test
  void theExportIsACopyOfTheStateInForce() {
    security.createUser(user("alice", "alice-password"));

    final JSONObject exported = security.exportSecurity();
    exported.getJSONArray("users").getJSONObject(0).put("databases", new JSONObject().put("changed", new JSONArray()));
    exported.getJSONObject("groups").getJSONObject("databases").remove("*");

    assertThat(security.getUsersJsonPayload()).doesNotContain("changed");
    assertThat(security.getDatabaseGroupsConfiguration("*")).isNotNull();
  }

  @Test
  void aSingleServerRecordsNoClusterFingerprint() {
    security.importSecurityClusterWide(security.exportSecurity(), REPLACE, true);

    assertThat(security.unconvergedClusterSecurityDocuments()).containsExactly("users", "groups", "API tokens");
  }

  @Test
  void anInvalidDocumentIsRefusedWithEveryProblemAndChangesNothing() throws Exception {
    security.saveGroup(DATABASE, "editors", group());
    controlPlane.createApiToken("ci", "*", 0, new JSONObject());
    final JSONObject document = security.exportSecurity();
    document.getJSONArray("users").put(new JSONObject().put("name", "mallory").put("password", "in-clear-text"));
    document.getJSONObject("apiTokens").getJSONArray("tokens").getJSONObject(0).put("token", "at-in-clear-text");
    final Map<String, String> before = files();
    final String inMemory = security.exportSecurity().toString();

    for (final SecurityImportMode mode : SecurityImportMode.values())
      assertThatThrownBy(() -> controlPlane.importSecurity(document, mode.name(), true))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("mallory").hasMessageContaining("'ci'")
          .hasMessageNotContaining("in-clear-text");

    joinCluster();
    assertThatThrownBy(() -> controlPlane.importSecurity(document, "merge", true)).isInstanceOf(IllegalArgumentException.class);
    assertThat(ha.submitted).isEmpty();

    assertThat(files()).isEqualTo(before);
    assertThat(security.exportSecurity().toString()).isEqualTo(inMemory);
  }

  @Test
  void theModeIsRequired() {
    final JSONObject document = security.exportSecurity();

    assertThatThrownBy(() -> controlPlane.importSecurity(document, null, false)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> controlPlane.importSecurity(document, "append", false)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> security.importSecurityClusterWide(document, null, false))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * The entry of {@code graph} in the server's own group file, or its {@code groups}, is not a JSON object, as after an edit by
   * hand that the loader accepts. The merge used to fail on it with a {@code JSONException}, reported as an incomplete import to
   * run again, which failed again.
   */
  // Regression: #16287 a merge the groups in force cannot take is a refusal that names the database, not an incomplete import
  @Test
  void aMergeThatTheGroupsInForceCannotTakeIsRefusedAndChangesNothing() throws Exception {
    for (final String malformed : List.of("[]", "{\"groups\":[]}"))
      for (final boolean cluster : new boolean[] { false, true }) {
        final String scenario = "entry " + malformed + (cluster ? " on a cluster" : " on a single server");
        startFreshServer();
        final JSONObject document = documentWithAliceEditorsAndToken();
        startFreshServer();
        putInTheGroupFile(DATABASE, malformed);
        // A server that never had a token has no token file
        controlPlane.createApiToken("existing", "*", 0, new JSONObject());
        if (cluster)
          joinCluster();
        final Map<String, String> before = files();
        final String inMemory = security.exportSecurity().toString();

        final List<String> warnings = warningsOf(
            () -> assertThatThrownBy(() -> controlPlane.importSecurity(document, "merge", false)).as(scenario)
                .isInstanceOfSatisfying(SecurityGroupsNotMergeableException.class, e -> {
                  assertThat(e.databases()).containsExactly(DATABASE);
                  assertThat(e.getMessage()).contains("nothing was changed", SecurityGroupFileRepository.FILE_NAME,
                      "not in the imported document", "database '" + DATABASE + "'");
                })).stream().filter(line -> line.contains("cannot be merged")).toList();

        assertThat(warnings).as(scenario).hasSize(1);
        assertThat(warnings.getFirst()).contains("database '" + DATABASE + "'", SecurityGroupFileRepository.FILE_NAME);
        if (cluster)
          assertThat(ha.submitted).as(scenario).isEmpty();
        assertThat(files()).as(scenario).isEqualTo(before);
        assertThat(security.exportSecurity().toString()).as(scenario).isEqualTo(inMemory);
        assertThat(security.existsUser("alice")).as(scenario).isFalse();
        assertThat(tokenNames()).as(scenario).containsExactly("existing");

        // The way out that does not need the file corrected: a replace does not read the groups in force
        controlPlane.importSecurity(document, "replace", false);
        assertThat(security.existsUser("alice")).as(scenario).isTrue();
        assertThat(tokenNames()).as(scenario).containsExactly("ci");
        assertThat(groupsOf(DATABASE).has("editors")).as(scenario).isTrue();
      }
  }

  // Regression: #16287 the check is limited to what the merge reads, so an entry it leaves alone does not refuse the import
  @Test
  void aMergeLeavesAMalformedEntryOfADatabaseItDoesNotImportAsItIs() throws Exception {
    for (final boolean cluster : new boolean[] { false, true }) {
      startFreshServer();
      final JSONObject document = documentWithAliceEditorsAndToken();
      startFreshServer();
      putInTheGroupFile("notImported", "[]");
      if (cluster)
        joinCluster();

      controlPlane.importSecurity(document, "merge", false);

      assertThat(security.existsUser("alice")).isTrue();
      assertThat(tokenNames()).containsExactly("ci");
      assertThat(groupsOf(DATABASE).has("editors")).isTrue();
      assertThat(security.groupsToJSON().getJSONObject("databases").get("notImported")).isInstanceOf(JSONArray.class);
    }
  }

  /** Sets the entry of {@code database} in the group file to {@code entry}, any JSON value, and loads the file as a restart does. */
  private void putInTheGroupFile(final String database, final String entry) throws IOException {
    // The first read of the groups writes the default file
    security.groupsToJSON();
    final Path file = Path.of(CONFIG_PATH, SecurityGroupFileRepository.FILE_NAME);
    final JSONObject groups = new JSONObject(Files.readString(file));
    groups.getJSONObject("databases").put(database, new JSONObject("{\"entry\":" + entry + "}").get("entry"));
    Files.writeString(file, groups.toString());
    restart();
    assertThat(String.valueOf(security.groupsToJSON().getJSONObject("databases").get(database))).as("the loader accepts the file")
        .isEqualTo(String.valueOf(new JSONObject("{\"entry\":" + entry + "}").get("entry")));
  }

  /** The write of the second file fails: the first one stays applied, and nothing of the second is in force. */
  @Test
  void aFileThatCannotBeWrittenIsReportedAsUnconfirmedAndNotPublished() throws Exception {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    final File usersFile = new File(CONFIG_PATH, SecurityUserFileRepository.FILE_NAME);
    assertThat(usersFile.delete()).isTrue();
    // A directory that is not empty cannot be renamed over, whoever runs the test
    assertThat(new File(usersFile, "blocker").mkdirs()).isTrue();

    final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> security.importSecurityClusterWide(document, MERGE, false));

    assertLists(failure, List.of("groups"), List.of("users"), List.of("API tokens"));
    assertThat(failure).hasCauseInstanceOf(ServerSecurityException.class).hasMessageContaining("again");
    assertThat(security.existsUser("alice")).isFalse();
    assertThat(security.getApiTokenConfiguration().listTokens()).isEmpty();

    FileUtils.deleteRecursively(usersFile);
    security.importSecurityClusterWide(document, MERGE, false);
    assertThat(security.existsUser("alice")).isTrue();
    assertThat(security.getApiTokenConfiguration().listTokens()).hasSize(1);
  }

  /** The first save is on the disk when the second one, needed because of a reload in between, fails. */
  @Test
  void aUsersFileSavedOnceBeforeAFailureIsNotReportedAsNotApplied() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    security.afterLocalUsersSave(() -> {
      throw new IllegalStateException("failed after the save");
    });

    final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> security.importSecurityClusterWide(document, MERGE, false));

    assertLists(failure, List.of("groups"), List.of("users"), List.of("API tokens"));
    assertThat(security.existsUser("alice")).as("in memory").isFalse();
    restart();
    assertThat(security.existsUser("alice")).as("from the file").isTrue();
  }

  @Test
  void aTokenFileThatCannotBeWrittenLeavesTheTokensInForce() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    assertThat(new File(new File(CONFIG_PATH, ApiTokenConfiguration.FILE_NAME), "blocker").mkdirs()).isTrue();

    final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> security.importSecurityClusterWide(document, MERGE, false));

    assertLists(failure, List.of("groups", "users"), List.of("API tokens"), List.of());
    assertThat(security.getApiTokenConfiguration().listTokens()).isEmpty();
  }

  // ----------------------------------------------------------------------------------------------------- SESSIONS AND STATEMENTS

  @Test
  void theSessionsOfRemovedUsersAndOfChangedPasswordsAreClosedAndNoOther() {
    final Sessions sessions = importOverOpenSessions();

    sessions.assertClosedForTheRemovedAndTheChanged();
    assertThat(server.askedForSessionsUnderTheMonitor)
        .as("closing a session can wait for its running command, so never with the monitor held").isFalse();
  }

  @Test
  void aClusterImportClosesTheSameSessions() {
    joinCluster();
    importOverOpenSessions().assertClosedForTheRemovedAndTheChanged();
  }

  @Test
  void theSessionsAreClosedAlsoWhenTheTokensFailAfterTheUsers() {
    joinCluster();
    ha.failing.put("API tokens", new IllegalStateException("consensus lost"));
    final AtomicReference<SecurityImportIncompleteException> failure = new AtomicReference<>();

    final Sessions sessions = importOverOpenSessions(failure);

    assertLists(failure.get(), List.of("groups", "users"), List.of("API tokens"), List.of());
    sessions.assertClosedForTheRemovedAndTheChanged();
  }

  /** The submit failed, and the list came into force on this node all the same. */
  @Test
  void theSessionsAreClosedAlsoWhenTheUsersAreInForceButNotConfirmed() {
    joinCluster();
    ha.failingAfterTheApply.put("users", new IllegalStateException("the answer was lost"));
    final AtomicReference<SecurityImportIncompleteException> failure = new AtomicReference<>();

    final Sessions sessions = importOverOpenSessions(failure);

    assertLists(failure.get(), List.of("groups"), List.of("users"), List.of("API tokens"));
    sessions.assertClosedForTheRemovedAndTheChanged();
  }

  @Test
  void noSessionIsClosedWhenTheUsersWereNotApplied() {
    joinCluster();
    ha.failing.put("groups", new IllegalStateException("consensus lost"));
    final AtomicReference<SecurityImportIncompleteException> failure = new AtomicReference<>();

    final Sessions sessions = importOverOpenSessions(failure);

    assertLists(failure.get(), List.of(), List.of("groups"), List.of("users", "API tokens"));
    for (final String name : List.of("removed", "changed", "untouched"))
      assertThat(sessions.isOpen(name)).as(name).isTrue();
    assertThat(sessions.statements.get("removed").isTerminated()).isFalse();
  }

  private Sessions importOverOpenSessions() {
    return importOverOpenSessions(null);
  }

  private Sessions importOverOpenSessions(final AtomicReference<SecurityImportIncompleteException> failure) {
    server.httpServer = HTTP_SERVERS.of(server);
    for (final String name : List.of("untouched", "changed", "removed"))
      security.createUser(user(name, name + "-password"));

    final JSONObject document = security.exportSecurity();
    final JSONArray users = new JSONArray();
    for (int i = 0; i < document.getJSONArray("users").length(); i++) {
      final JSONObject user = document.getJSONArray("users").getJSONObject(i);
      if ("changed".equals(user.getString("name")))
        user.put("password", security.encodePassword("new-password"));
      if (!"removed".equals(user.getString("name")))
        users.put(user);
    }
    document.put("users", users);

    final Sessions sessions = new Sessions("untouched", "changed", "removed");
    server.askedForSessionsUnderTheMonitor = false;
    if (failure == null)
      security.importSecurityClusterWide(document, REPLACE, false);
    else
      failure.set(catchThrowableOfType(SecurityImportIncompleteException.class,
          () -> security.importSecurityClusterWide(document, REPLACE, false)));
    return sessions;
  }

  /** One login, one transaction session and one running statement per user. */
  private final class Sessions {
    private final Map<String, String>       logins       = new HashMap<>();
    private final Map<String, String>       transactions = new HashMap<>();
    private final Map<String, RunningQuery> statements   = new HashMap<>();

    private Sessions(final String... names) {
      for (final String name : names) {
        final ServerSecurityUser user = security.getUser(name);
        logins.put(name, server.httpServer.getAuthSessionManager().createSession(user).getToken());
        transactions.put(name, server.httpServer.getSessionManager().createSession(user, null).id);
        statements.put(name,
            server.getRunningQueries().open(DATABASE, name, "http", null, null, RunningQuery.Client.NONE));
        assertThat(isOpen(name)).isTrue();
      }
    }

    private boolean isOpen(final String name) {
      final boolean login = server.httpServer.getAuthSessionManager().getSessionByToken(logins.get(name)) != null;
      assertThat(server.httpServer.getSessionManager().isSessionRegistered(transactions.get(name)))
          .as("the login and the transaction of '%s' go together", name).isEqualTo(login);
      return login;
    }

    private void assertClosedForTheRemovedAndTheChanged() {
      assertThat(isOpen("removed")).isFalse();
      assertThat(isOpen("changed")).isFalse();
      assertThat(isOpen("untouched")).isTrue();
      assertThat(statements.get("removed").isTerminated()).isTrue();
      assertThat(statements.get("changed").isTerminated()).isFalse();
      assertThat(statements.get("untouched").isTerminated()).isFalse();
    }
  }

  // ----------------------------------------------------------------------------------------------------------------- PERMISSIONS

  @Test
  void thePermissionsOfAnOpenDatabaseFollowTheImportedGroups() {
    final ServerSecurityDatabaseUser alice = aliceConnectedToAnOpenDatabase();
    final JSONObject document = security.exportSecurity();
    grantsOf(document, "editors").put("access", new JSONArray());
    assertThat(alice.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();

    // The users keep the object the database session holds: only the refresh can change what it is allowed to do
    ha.failing.put("users", new IllegalStateException("consensus lost"));
    server.setHA(ha);
    assertThatThrownBy(() -> controlPlane.importSecurity(document, "merge", false))
        .isInstanceOf(SecurityImportIncompleteException.class);

    assertThat(alice.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA))
        .as("an incomplete import whose groups were applied refreshes the permissions too").isFalse();
  }

  /** The object a statement in flight holds, not the one the next request gets. */
  @Test
  void aCompletedImportReachesThePermissionsAStatementInFlightHolds() {
    for (final boolean cluster : new boolean[] { false, true }) {
      final ServerSecurityDatabaseUser alice = aliceConnectedToAnOpenDatabase();
      final JSONObject document = security.exportSecurity();
      grantsOf(document, "editors").put("access", new JSONArray());
      assertThat(alice.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();

      if (cluster)
        server.setHA(ha);
      controlPlane.importSecurity(document, "merge", false);

      assertThat(alice.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).as("cluster: %s", cluster).isFalse();
      assertThat(security.getUser("alice").getDatabaseUser(server.database)).isSameAs(alice);
      server.setHA(null);
      security.dropUser("alice");
    }
  }

  /** Only a user the list does not change keeps its object: the others must not keep a password or a group they lost. */
  @Test
  void aReplicatedUserListReplacesTheUsersItChanges() {
    security.createUser(user("alice", "alice-password", "editors"));
    security.createUser(user("bob", "bob-password", "editors"));
    final ServerSecurityUser alice = security.getUser("alice");
    final ServerSecurityUser bob = security.getUser("bob");
    final JSONArray list = security.exportSecurity().getJSONArray("users");
    for (int i = 0; i < list.length(); i++)
      if ("bob".equals(list.getJSONObject(i).getString("name")))
        list.getJSONObject(i).put("databases", new JSONObject());

    security.applyReplicatedUsers(list.toString());

    assertThat(security.getUser("alice")).isSameAs(alice);
    assertThat(security.getUser("bob")).isNotSameAs(bob);
    assertThat(security.getUser("bob").getAuthorizedDatabases()).isEmpty();
  }

  @Test
  void aRefreshThatFailsDoesNotHideAnIncompleteImport() {
    aliceConnectedToAnOpenDatabase();
    final JSONObject document = security.exportSecurity();
    ha.failing.put("users", new IllegalStateException("consensus lost"));
    server.setHA(ha);
    server.databaseFailure = new IllegalStateException("database not available");

    assertThatThrownBy(() -> controlPlane.importSecurity(document, "merge", false))
        .isInstanceOf(SecurityImportIncompleteException.class)
        .hasSuppressedException(server.databaseFailure);
  }

  @Test
  void anIncompleteImportIsLoggedOnceWithItsCauseAndTheFailedRefreshes() {
    aliceConnectedToAnOpenDatabase();
    final JSONObject document = security.exportSecurity();
    ha.failing.put("users", new IllegalStateException("consensus lost"));
    server.setHA(ha);
    server.databaseFailure = new IllegalArgumentException("database not available");

    final List<String> warnings = incompleteWarningsOf(document);

    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst()).contains("applied [groups]", "unconfirmed [users]", "not applied [API tokens]")
        .contains("IllegalStateException: consensus lost").contains("IllegalArgumentException: database not available")
        .doesNotContain(security.getUser("alice").getPassword());
  }

  /** Such an exception quotes the value it could not read, which in a security document can be a hash. */
  @Test
  void theLogOfAnIncompleteImportDoesNotRepeatAnUnreadableValue() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    final String hash = security.getUser("alice").getPassword();
    joinCluster();
    for (final RuntimeException quoting : List.of(new JSONException("JSONObject[name] is not a number (" + hash + ")"),
        new NumberFormatException("For input string: " + hash))) {
      ha.failing.put("groups", quoting);

      final List<String> warnings = incompleteWarningsOf(document);

      assertThat(warnings).hasSize(1);
      assertThat(warnings.getFirst()).contains(quoting.getClass().getSimpleName()).doesNotContain(hash);
    }
  }

  private List<String> incompleteWarningsOf(final JSONObject document) {
    return warningsOf(() -> assertThatThrownBy(() -> controlPlane.importSecurity(document, "merge", false))
        .isInstanceOf(SecurityImportIncompleteException.class)).stream().filter(line -> line.contains("is incomplete")).toList();
  }

  @Test
  void aCompletedImportIsReportedAlsoWhenADatabaseCannotBeRefreshed() {
    aliceConnectedToAnOpenDatabase();
    final JSONObject document = security.exportSecurity();
    server.databaseFailure = new IllegalStateException("database not available");
    server.failingDatabase = "broken";

    server.databasesAskedFor.clear();

    final AtomicReference<SecurityImportResult> result = new AtomicReference<>();
    final List<String> warnings = warningsOf(() -> result.set(controlPlane.importSecurity(document, "merge", false)));

    assertThat(result.get().users()).isEqualTo(1);
    assertThat(server.databasesAskedFor).as("the failure on one database does not leave out the next")
        .containsExactly("broken", DATABASE);
    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst()).contains("'broken'").doesNotContain("'" + DATABASE + "'");
  }

  @Test
  void aGroupChangeStillFailsWhenADatabaseCannotBeRefreshed() {
    aliceConnectedToAnOpenDatabase();
    server.databaseFailure = new IllegalStateException("database not available");

    assertThatThrownBy(() -> controlPlane.saveGroup("*", "readers", group())).isSameAs(server.databaseFailure);
  }

  private ServerSecurityDatabaseUser aliceConnectedToAnOpenDatabase() {
    // Not joined: what follows until the import is local. Its apply must not refresh either, or it would hide a missing refresh
    ha = new FixtureHAPlugin(security) {
      @Override
      boolean applyGroups(final String document, final String expected) {
        security.saveGroup(DATABASE, "editors",
            new JSONObject(document).getJSONObject("databases").getJSONObject(DATABASE).getJSONObject("groups")
                .getJSONObject("editors"));
        return true;
      }
    };
    server.database = SERVED.open(DATABASE);
    security.saveGroup(DATABASE, "editors", group("updateSchema"));
    return security.createUser(user("alice", "alice-password", "editors")).getDatabaseUser(server.database);
  }

  // --------------------------------------------------------------------------------------------------------- CONCURRENT CHANGES

  /** Both orders end with both changes: a creation that starts inside the import must wait for it. */
  @Test
  void aUserCreatedByAnotherThreadDuringALocalImportIsNotLost() throws Exception {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread creator = new Thread(() -> {
      try {
        security.createUser(user("bob", "bob-password"));
      } catch (final Throwable e) {
        error.set(e);
      }
    }, "test-user-creator");
    final AtomicBoolean started = new AtomicBoolean();
    security.afterLocalUsersSave(() -> {
      if (started.compareAndSet(false, true)) {
        creator.start();
        // Until it waits for the import, or ends because nothing made it wait
        while (creator.isAlive() && creator.getState() != Thread.State.BLOCKED)
          Thread.onSpinWait();
      }
    });

    security.importSecurityClusterWide(document, MERGE, false);
    creator.join(60_000);

    assertThat(creator.isAlive()).isFalse();
    assertThat(error.get()).isNull();
    for (int i = 0; i < 2; i++) {
      assertThat(security.getUsers()).as("in memory, then from the file").contains("root", "alice", "bob");
      restart();
    }
  }

  /** Many rounds with no order imposed, over the users and the tokens. */
  @Test
  void localImportsAndCreationsInterleaved() throws Exception {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    final int rounds = 20;
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread creator = new Thread(() -> {
      try {
        for (int i = 0; i < rounds; i++) {
          security.createUser(user("user" + i, "user-password"));
          controlPlane.createApiToken("token" + i, "*", 0, new JSONObject());
        }
      } catch (final Throwable e) {
        error.set(e);
      }
    }, "test-user-creator");

    creator.start();
    for (int i = 0; i < rounds; i++)
      security.importSecurityClusterWide(document, MERGE, false);
    creator.join(60_000);

    assertThat(creator.isAlive()).isFalse();
    assertThat(error.get()).isNull();
    for (int i = 0; i < 2; i++) {
      assertThat(security.getUsers()).hasSize(rounds + 2);
      assertThat(security.getApiTokenConfiguration().listTokens()).hasSize(rounds + 1);
      restart();
    }
  }

  /** The reload of an edited users file publishes without the lock of the local changes. */
  @Test
  void aUsersFileReloadedDuringALocalMergeIsNotLost() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    final AtomicBoolean edited = new AtomicBoolean();
    security.afterLocalUsersSave(() -> {
      if (edited.compareAndSet(false, true)) {
        final List<JSONObject> users = new ArrayList<>(security.usersToJSON());
        users.add(user("edited", "edited-password"));
        security.saveUsers(users);
        security.loadUsers();
      }
    });

    security.importSecurityClusterWide(document, MERGE, false);

    for (int i = 0; i < 2; i++) {
      assertThat(security.getUsers()).as("in memory, then from the file").contains("root", "alice", "edited");
      restart();
    }
  }

  @Test
  void aChangeOfAnotherNodeDuringAClusterMergeSurvives() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    ha.competing.put("groups", () -> {
      final JSONObject groups = new JSONObject(security.getGroupsJsonPayload());
      groups.getJSONObject("databases").put(DATABASE,
          new JSONObject().put("groups", new JSONObject().put("auditors", group())));
      security.applyReplicatedGroups(groups.toString());
    });
    ha.competing.put("users", () -> security.applyReplicatedUsers(
        new JSONArray(security.getUsersJsonPayload()).put(user("bob", "bob-password")).toString()));
    ha.competing.put("API tokens", () -> {
      final JSONObject tokens = new JSONObject(security.getApiTokensJsonPayload());
      tokens.getJSONArray("tokens").put(token("other-node", 0));
      security.applyReplicatedApiTokens(tokens.toString());
    });

    security.importSecurityClusterWide(document, MERGE, false);

    assertThat(security.getUsers()).contains("root", "alice", "bob");
    assertThat(groupsOf(DATABASE).keySet()).contains("editors", "auditors");
    assertThat(tokenNames()).containsExactlyInAnyOrder("ci", "other-node");
    assertThat(ha.submitted).as("each document lost once and was rebuilt")
        .containsExactly("groups", "groups", "users", "users", "API tokens", "API tokens");
    assertThat(ha.awaitedUnderTheMonitor).isFalse();
  }

  // --------------------------------------------------------------------------------------------------------------------- CLUSTER

  @Test
  void theDocumentsAreSubmittedGroupsFirstAndTokensLast() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();

    final SecurityImportResult result = security.importSecurityClusterWide(document, MERGE, false);

    assertThat(ha.submitted).containsExactly("groups", "users", "API tokens");
    assertThat(result.users()).isEqualTo(1);
    assertThat(result.apiTokens()).isEqualTo(1);
    assertThat(security.getUsers()).containsExactlyInAnyOrder("root", "alice");
    assertThat(groupsOf(DATABASE).has("editors")).isTrue();
    assertThat(tokenNames()).containsExactly("ci");
  }

  @Test
  void aFailureOnTheSecondDocumentIsReportedAndASecondImportCompletes() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    final IllegalStateException lost = new IllegalStateException("consensus lost");
    ha.failing.put("users", lost);

    final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> controlPlane.importSecurity(document, "replace", false));

    assertLists(failure, List.of("groups"), List.of("users"), List.of("API tokens"));
    assertThat(failure).hasCause(lost).hasMessageContaining("groups").hasMessageContaining("consensus lost")
        .hasMessageContaining("Run the same import again");
    assertThat(failure.getMessage()).doesNotContain("PBKDF2").doesNotContain(ApiTokenConfiguration.hashToken("ci"));

    ha.failing.clear();
    controlPlane.importSecurity(document, "replace", false);
    assertThat(security.existsUser("alice")).isTrue();
    assertThat(tokenNames()).containsExactly("ci");
  }

  /** The capability gate refuses before it submits anything, so the first document it refuses means that nothing changed. */
  @Test
  void aClusterThatIsNotReadyForTheFirstDocumentIsAnsweredAsForAGroupChange() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    final String before = security.exportSecurity().toString();
    final ClusterCapabilityNotReadyException refusal = notReady();
    ha.failing.put("groups", refusal);

    assertThatThrownBy(() -> controlPlane.importSecurity(document, "merge", false)).isSameAs(refusal);

    assertThatThrownBy(() -> controlPlane.saveGroup(DATABASE, "editors", group())).as("the same change alone").isSameAs(refusal);
    assertThat(ha.submitted).as("no other document was tried").containsExactly("groups", "groups");
    assertThat(security.exportSecurity().toString()).isEqualTo(before);
  }

  /** Nothing can commit what was never submitted, so the document is not "unconfirmed". */
  @Test
  void aClusterThatIsNotReadyForALaterDocumentLeavesItNotApplied() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    final ClusterCapabilityNotReadyException refusal = notReady();

    ha.failing.put("users", refusal);
    final SecurityImportIncompleteException atTheUsers = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> controlPlane.importSecurity(document, "merge", false));
    assertLists(atTheUsers, List.of("groups"), List.of(), List.of("users", "API tokens"));
    assertThat(atTheUsers).hasCause(refusal).hasMessageContaining("arcadedb2");

    ha.failing.clear();
    ha.failing.put("API tokens", refusal);
    final SecurityImportIncompleteException atTheTokens = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> controlPlane.importSecurity(document, "merge", false));
    assertLists(atTheTokens, List.of("groups", "users"), List.of(), List.of("API tokens"));
    assertThat(atTheTokens).hasCause(refusal);

    ha.failing.clear();
    controlPlane.importSecurity(document, "merge", false);
    assertThat(tokenNames()).containsExactly("ci");
  }

  /** Only the exception itself says that nothing was submitted: one that wraps it may come from after the submit. */
  @Test
  void aFailureThatOnlyWrapsTheRefusalStaysUnconfirmed() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    ha.failing.put("groups", new IllegalStateException("consensus lost", notReady()));

    final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> controlPlane.importSecurity(document, "merge", false));

    assertLists(failure, List.of(), List.of("groups"), List.of("users", "API tokens"));
  }

  private static ClusterCapabilityNotReadyException notReady() {
    return new ClusterCapabilityNotReadyException("peer(s) [arcadedb2] have not advertised the capability",
        "security-groups-entry", List.of("arcadedb2"));
  }

  @Test
  void aDocumentThatKeepsLosingTheRaceIsNotApplied() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    ha.refusing.add("users");

    final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
        () -> security.importSecurityClusterWide(document, MERGE, false));

    assertLists(failure, List.of("groups"), List.of(), List.of("users", "API tokens"));
    assertThat(failure).hasCauseInstanceOf(ServerSecurityException.class);
    assertThat(Collections.frequency(ha.submitted, "users")).isEqualTo(5);
    assertThat(security.existsUser("alice")).isFalse();
  }

  /** Once without the monitor, so a backlog holds nobody up, and once with it; again when a document lost the race. */
  @Test
  void eachDocumentWaitsForTheCommittedChangesBeforeEveryAttempt() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    ha.competing.put("users", () -> security.applyReplicatedUsers(
        new JSONArray(security.getUsersJsonPayload()).put(user("bob", "bob-password")).toString()));
    final List<String> calls = new ArrayList<>();
    ha.onRequire = () -> calls.add(ha.submitted.size() + (Thread.holdsLock(security) ? " inside" : " outside"));

    security.importSecurityClusterWide(document, MERGE, false);

    assertThat(ha.submitted).containsExactly("groups", "users", "users", "API tokens");
    assertThat(calls).as("the entries submitted so far, and where the wait was").containsExactly("0 outside", "0 inside",
        "1 outside", "1 inside", "2 outside", "2 inside", "3 outside", "3 inside");
  }

  @Test
  void aNodeThatCannotCatchUpSubmitsNothingForThatDocument() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    for (final boolean inside : new boolean[] { false, true }) {
      joinCluster();
      final IllegalStateException behind = new IllegalStateException("not caught up");
      ha.onRequire = () -> {
        if (ha.submitted.contains("groups") && Thread.holdsLock(security) == inside)
          throw behind;
      };

      final SecurityImportIncompleteException failure = catchThrowableOfType(SecurityImportIncompleteException.class,
          () -> security.importSecurityClusterWide(document, MERGE, false));

      assertLists(failure, List.of("groups"), List.of(), List.of("users", "API tokens"));
      assertThat(failure).hasCause(behind);
      assertThat(ha.submitted).containsExactly("groups");
    }
  }

  /** In a mixed-version cluster the precondition is withheld, so only an up to date read protects what a lagging node missed. */
  @Test
  void aCommittedChangeNotYetAppliedHereSurvivesAMergeWithoutPreconditions() {
    final JSONObject document = documentWithAliceEditorsAndToken();
    startFreshServer();
    joinCluster();
    ha.ignoringPreconditions = true;
    final AtomicReference<String> caughtUp = new AtomicReference<>();
    ha.onRequire = () -> {
      // Each entry arrives in the last call before its document: the one with the monitor held
      final String next = List.of("groups", "users", "API tokens").get(ha.submitted.size());
      if (!Thread.holdsLock(security) || next.equals(caughtUp.getAndSet(next)))
        return;
      switch (next) {
      case "groups" -> {
        final JSONObject groups = new JSONObject(security.getGroupsJsonPayload());
        groups.getJSONObject("databases").put(DATABASE,
            new JSONObject().put("groups", new JSONObject().put("auditors", group())));
        security.applyReplicatedGroups(groups.toString());
      }
      case "users" -> security.applyReplicatedUsers(
          new JSONArray(security.getUsersJsonPayload()).put(user("bob", "bob-password")).toString());
      default -> {
        final JSONObject tokens = new JSONObject(security.getApiTokensJsonPayload());
        tokens.getJSONArray("tokens").put(token("other-node", 0));
        security.applyReplicatedApiTokens(tokens.toString());
      }
      }
    };

    security.importSecurityClusterWide(document, MERGE, false);

    assertThat(ha.submitted).as("nothing was refused").containsExactly("groups", "users", "API tokens");
    assertThat(groupsOf(DATABASE).keySet()).contains("editors", "auditors");
    assertThat(security.getUsers()).contains("root", "alice", "bob");
    assertThat(tokenNames()).containsExactlyInAnyOrder("ci", "other-node");
  }

  // ---------------------------------------------------------------------------------------------------------------------- EXPORT

  @Test
  void theExportWaitsForTheCommittedSecurityChanges() {
    joinCluster();
    security.exportSecurity();
    assertThat(ha.requiredUnderTheMonitor).as("before the monitor, and again with it").containsExactly(false, true);

    ha.notCurrent = new IllegalStateException("not caught up");
    assertThatThrownBy(() -> security.exportSecurity()).isSameAs(ha.notCurrent);
  }

  @Test
  void theExportWarnsOnceAboutWhatAnImportWouldRefuse() {
    assertThat(warningsOf(() -> security.exportSecurity())).isEmpty();

    security.saveGroup(DATABASE, "broken", group("noSuchAccess"));
    security.createUser(new JSONObject().put("name", "legacy").put("password", "a-secret-text").put("databases", new JSONObject()));

    final AtomicReference<JSONObject> exported = new AtomicReference<>();
    final List<String> warnings = warningsOf(() -> exported.set(security.exportSecurity()));

    assertThat(exported.get().getJSONArray("users").length()).as("the export succeeds").isEqualTo(2);
    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst()).contains("legacy").contains("broken").doesNotContain("a-secret-text");
  }

  @Test
  void theExportWarnsAboutWhatOnlyAReplaceWouldRefuse() {
    security.deleteGroup("*", "admin");

    final List<String> warnings = warningsOf(() -> security.exportSecurity());

    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst()).contains("admin");
  }

  private static List<String> warningsOf(final Runnable action) {
    final List<String> warnings = Collections.synchronizedList(new ArrayList<>());
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
          final Object a1, final Object a2, final Object a3, final Object a4, final Object a5, final Object a6, final Object a7,
          final Object a8, final Object a9, final Object a10, final Object a11, final Object a12, final Object a13,
          final Object a14, final Object a15, final Object a16, final Object a17) {
        log(requester, level, message, e, context, new Object[] { a1, a2, a3, a4, a5, a6, a7, a8 });
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
          final Object... args) {
        if ((requester instanceof ServerSecurity || requester instanceof ServerControlPlane) && level == Level.WARNING)
          warnings.add(args != null && args.length > 0 ? message.formatted(args) : message);
      }

      @Override
      public void flush() {
      }
    });
    try {
      action.run();
    } finally {
      LogManager.instance().setLogger(previous);
    }
    return warnings;
  }

  // -------------------------------------------------------------------------------------------------------------------- FIXTURES

  /** A server on an empty configuration directory, with only {@code root}. */
  private void startFreshServer() {
    startFreshServer("root-password");
  }

  private void startFreshServer(final String rootPassword) {
    if (security != null)
      security.stopService();
    FileUtils.deleteRecursively(new File(CONFIG_PATH));
    assertThat(new File(CONFIG_PATH).mkdirs()).isTrue();
    newSecurity();
    security.createUser(new JSONObject().put("name", "root").put("password", security.encodePassword(rootPassword))
        .put("databases", new JSONObject().put("*", new JSONArray().put("admin"))));
  }

  /** The same configuration directory, read again. */
  private void restart() {
    security.stopService();
    newSecurity();
    security.loadUsers();
  }

  private void newSecurity() {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");
    // No watcher: a reload happens when a test asks for it
    configuration.setValue(GlobalConfiguration.SERVER_SECURITY_RELOAD_EVERY, 0);
    server = new FixtureServer(configuration);
    security = new ServerSecurity(server, configuration, CONFIG_PATH);
    server.security = security;
    controlPlane = new ServerControlPlane(server);
  }

  private void joinCluster() {
    ha = new FixtureHAPlugin(security);
    server.setHA(ha);
  }

  private JSONObject documentWithAliceEditorsAndToken() {
    security.createUser(user("alice", "alice-password", "editors"));
    security.saveGroup(DATABASE, "editors", group());
    final JSONObject document = security.exportSecurity();
    document.getJSONObject("apiTokens").getJSONArray("tokens").put(token("ci", 0));
    return document;
  }

  private JSONObject user(final String name, final String password, final String... groups) {
    return new JSONObject().put("name", name).put("password", security.encodePassword(password))
        .put("databases", new JSONObject().put(DATABASE, new JSONArray(groups)));
  }

  private static JSONObject group(final String... access) {
    return new JSONObject().put("resultSetLimit", -1L).put("readTimeout", -1L).put("access", new JSONArray(access))
        .put("types", new JSONObject());
  }

  private static JSONObject token(final String name, final long expiresAt) {
    return new JSONObject().put("tokenHash", ApiTokenConfiguration.hashToken(name)).put("tokenSuffix", "0000").put("name", name)
        .put("database", "*").put("expiresAt", expiresAt).put("createdAt", 1L).put("permissions", new JSONObject());
  }

  private static JSONObject grantsOf(final JSONObject document, final String group) {
    return document.getJSONObject("groups").getJSONObject("databases").getJSONObject(DATABASE).getJSONObject("groups")
        .getJSONObject(group);
  }

  private JSONObject groupsOf(final String database) {
    return security.groupsToJSON().getJSONObject("databases").getJSONObject(database).getJSONObject("groups");
  }

  private List<String> tokenNames() {
    return security.getApiTokenConfiguration().listTokens().stream().map(token -> token.getString("name")).toList();
  }

  private static Map<String, String> files() throws IOException {
    final Map<String, String> contents = new HashMap<>();
    for (final String name : FILES)
      contents.put(name, Files.readString(Path.of(CONFIG_PATH, name)));
    return contents;
  }

  /** The reason reaches the client: a parse failure quotes the value it could not read, which can be a hash (issue #15716). */
  @Test
  void theReasonOfAnIncompleteImportNeverQuotesTheDocument() {
    for (final RuntimeException cause : List.of(new JSONException("Invalid JSON object format: a-secret-hash"),
        new NumberFormatException("For input string: \"a-secret-hash\""))) {
      final SecurityImportIncompleteException failure = new SecurityImportIncompleteException(List.of("groups"), List.of(),
          List.of("users"), cause);

      assertThat(failure.getMessage()).endsWith("Reason: " + cause.getClass().getSimpleName()).doesNotContain("a-secret-hash");
    }
  }

  /** A wrapper made with {@code new X(cause)}, or with the cause's message in its own, carries the quoted value along. */
  @Test
  void aWrappedParseFailureIsNamedByItsClassAlone() {
    final JSONException parse = new JSONException("Invalid JSON object format: a-secret-hash");
    for (final RuntimeException cause : List.of(new RuntimeException(parse),
        new IllegalStateException("Cannot save: " + parse.getMessage(), parse),
        new IllegalStateException("Cannot save: a-secret-hash",
            new RuntimeException(new NumberFormatException("For input string: \"a-secret-hash\""))))) {
      assertThat(SecurityImportIncompleteException.describeCause(cause)).isEqualTo(cause.getClass().getSimpleName());
    }
  }

  @Test
  void aCyclicCauseChainIsStillDescribed() {
    final RuntimeException first = new RuntimeException("first");
    final RuntimeException second = new RuntimeException("second", first);
    first.initCause(second);

    assertThat(SecurityImportIncompleteException.describeCause(second)).isEqualTo("RuntimeException: second");
  }

  @Test
  void theReasonOfAnIncompleteImportStaysOnOneLine() {
    final SecurityImportIncompleteException failure = new SecurityImportIncompleteException(List.of(), List.of(), List.of("users"),
        new IllegalStateException("consensus lost\r\nforged line"));

    assertThat(failure.getMessage()).contains("IllegalStateException: consensus lost  forged line").doesNotContain("\n", "\r");
  }

  private static void assertLists(final SecurityImportIncompleteException failure, final List<String> applied,
      final List<String> unconfirmed, final List<String> notApplied) {
    assertThat(failure).isNotNull();
    assertThat(failure.applied()).as("applied").isEqualTo(applied);
    assertThat(failure.unconfirmed()).as("unconfirmed").isEqualTo(unconfirmed);
    assertThat(failure.notApplied()).as("not applied").isEqualTo(notApplied);
  }

  /**
   * Stands in for the Raft round trip: judges the submitted document as the state machine does, and applies it before the submit
   * returns. A test can have another node's change land first, or the submit fail before or after the apply.
   */
  private static class FixtureHAPlugin implements HAServerPlugin {
    private final ServerSecurity                security;
    final         List<String>                  submitted               = new ArrayList<>();
    final         Map<String, Runnable>         competing               = new HashMap<>();
    final         Map<String, RuntimeException> failing                 = new HashMap<>();
    final         Map<String, RuntimeException> failingAfterTheApply    = new HashMap<>();
    final         List<String>                  refusing                = new ArrayList<>();
    final         List<Boolean>                 requiredUnderTheMonitor = new ArrayList<>();
    RuntimeException                            notCurrent;
    Runnable                                    onRequire;
    boolean                                     ignoringPreconditions;
    boolean                                     awaitedUnderTheMonitor;

    private FixtureHAPlugin(final ServerSecurity security) {
      this.security = security;
    }

    @Override
    public boolean replicateSecurityGroups(final String document, final String expected) {
      return submit("groups", () -> applyGroups(document, judged(expected)));
    }

    boolean applyGroups(final String document, final String expected) {
      return security.applyReplicatedGroups(document, expected);
    }

    @Override
    public boolean replicateSecurityUsers(final String document, final String expected) {
      return submit("users", () -> security.applyReplicatedUsers(document, judged(expected)));
    }

    @Override
    public boolean replicateSecurityApiTokens(final String document, final String expected) {
      return submit("API tokens", () -> security.applyReplicatedApiTokens(document, judged(expected)));
    }

    /** Without a precondition the entry is installed whatever is in force. */
    private String judged(final String expected) {
      return ignoringPreconditions ? null : expected;
    }

    private boolean submit(final String name, final BooleanSupplier apply) {
      submitted.add(name);
      if (failing.containsKey(name))
        throw failing.get(name);
      if (refusing.contains(name))
        return false;
      final Runnable other = competing.remove(name);
      if (other != null)
        other.run();
      final boolean applied = apply.getAsBoolean();
      if (failingAfterTheApply.containsKey(name))
        throw failingAfterTheApply.get(name);
      return applied;
    }

    @Override
    public void awaitLocalApply() {
      awaitedUnderTheMonitor |= Thread.holdsLock(security);
    }

    @Override
    public void requireCurrentSecurityDocuments() {
      if (notCurrent != null)
        throw notCurrent;
      if (onRequire != null)
        onRequire.run();
      requiredUnderTheMonitor.add(Thread.holdsLock(security));
    }

    @Override
    public ELECTION_STATUS getElectionStatus() {
      return ELECTION_STATUS.DONE;
    }

    @Override
    public void startService() {
    }

    @Override
    public boolean isLeader() {
      return true;
    }

    @Override
    public String getLeaderName() {
      return "leader";
    }

    @Override
    public String getClusterName() {
      return "test";
    }

    @Override
    public Map<String, Object> getStats() {
      return Collections.emptyMap();
    }

    @Override
    public int getConfiguredServers() {
      return 3;
    }

    @Override
    public String getLeaderAddress() {
      return null;
    }

    @Override
    public String getReplicaAddresses() {
      return "";
    }

    @Override
    public void shutdownRemoteServer(final String serverName) {
    }

    @Override
    public void disconnectCluster() {
    }
  }

  /** An {@link ArcadeDBServer} that is never started, with the state a test gives it. */
  private static final class FixtureServer extends ArcadeDBServer {
    private ServerSecurity   security;
    private HttpServer       httpServer;
    private ServerDatabase   database;
    private RuntimeException databaseFailure;
    /** The one database that fails, next to the open one; every database does when it is null. */
    private String           failingDatabase;
    private final List<String> databasesAskedFor = new ArrayList<>();
    private boolean          askedForSessionsUnderTheMonitor;

    private FixtureServer(final ContextConfiguration configuration) {
      super(configuration);
    }

    @Override
    public ServerSecurity getSecurity() {
      return security;
    }

    @Override
    public HttpServer getHttpServer() {
      if (security != null && Thread.holdsLock(security))
        askedForSessionsUnderTheMonitor = true;
      return httpServer;
    }

    @Override
    public Set<String> getDatabaseNames() {
      final Set<String> names = new LinkedHashSet<>();
      if (failingDatabase != null)
        names.add(failingDatabase);
      if (database != null)
        names.add(DATABASE);
      return names;
    }

    @Override
    public ServerDatabase getDatabaseForOperator(final String databaseName) {
      databasesAskedFor.add(databaseName);
      if (databaseFailure != null && (failingDatabase == null || failingDatabase.equals(databaseName)))
        throw databaseFailure;
      return database;
    }
  }
}
