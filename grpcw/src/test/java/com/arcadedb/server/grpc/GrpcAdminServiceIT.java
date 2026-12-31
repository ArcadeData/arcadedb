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
package com.arcadedb.server.grpc;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.FakeServerSecurity;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.security.SecurityImportIncompleteException;
import com.arcadedb.server.security.SecurityImportMode;
import com.arcadedb.server.security.SecurityUserFileRepository;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.credential.DefaultCredentialsValidator;
import com.arcadedb.utility.FileUtils;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IllegalFormatException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

public class GrpcAdminServiceIT extends BaseGrpcServerTest {

  private ManagedChannel channel;
  private ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub adminStub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort())
        .usePlaintext()
        .build();
    adminStub = ArcadeDbAdminServiceGrpc.newBlockingStub(channel);
  }

  @AfterEach
  void teardownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder()
        .setUsername("root")
        .setPassword(DEFAULT_PASSWORD_FOR_TESTS)
        .build();
  }

  @Test
  void pingWithValidCredentials() {
    PingRequest request = PingRequest.newBuilder()
        .setCredentials(credentials())
        .build();

    PingResponse response = adminStub.ping(request);

    assertThat(response.getOk()).isTrue();
    assertThat(response.getServerTimeMs()).isGreaterThan(0);
  }

  @Test
  void pingWithoutCredentialsFails() {
    PingRequest request = PingRequest.newBuilder().build();

    assertThatThrownBy(() -> adminStub.ping(request))
        .isInstanceOf(StatusRuntimeException.class)
        .hasMessageContaining("UNAUTHENTICATED");
  }

  @Test
  void pingWithInvalidCredentialsFails() {
    PingRequest request = PingRequest.newBuilder()
        .setCredentials(DatabaseCredentials.newBuilder()
            .setUsername("root")
            .setPassword("wrongpassword")
            .build())
        .build();

    assertThatThrownBy(() -> adminStub.ping(request))
        .isInstanceOf(StatusRuntimeException.class)
        .hasMessageContaining("UNAUTHENTICATED");
  }

  @Test
  void getServerInfoReturnsValidData() {
    GetServerInfoRequest request = GetServerInfoRequest.newBuilder()
        .setCredentials(credentials())
        .build();

    GetServerInfoResponse response = adminStub.getServerInfo(request);

    assertThat(response.getVersion()).isNotEmpty();
    assertThat(response.getHttpPort()).isGreaterThan(0);
    // Note: gRPC port is not exposed via the server reflection API, so it returns -1
    // The gRPC server is running (we're connected to it) but the port isn't discoverable
    assertThat(response.getDatabasesCount()).isGreaterThanOrEqualTo(0);
  }

  @Test
  void listDatabasesReturnsExistingDatabase() {
    ListDatabasesRequest request = ListDatabasesRequest.newBuilder()
        .setCredentials(credentials())
        .build();

    ListDatabasesResponse response = adminStub.listDatabases(request);

    assertThat(response.getDatabasesList()).contains(getDatabaseName());
  }

  @Test
  void existsDatabaseReturnsTrueForExisting() {
    ExistsDatabaseRequest request = ExistsDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName(getDatabaseName())
        .build();

    ExistsDatabaseResponse response = adminStub.existsDatabase(request);

    assertThat(response.getExists()).isTrue();
  }

  @Test
  void existsDatabaseReturnsFalseForNonExistent() {
    ExistsDatabaseRequest request = ExistsDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName("nonexistent_database_xyz")
        .build();

    ExistsDatabaseResponse response = adminStub.existsDatabase(request);

    assertThat(response.getExists()).isFalse();
  }

  @Test
  void createAndDropDatabase() {
    String testDbName = "grpc_test_db_" + System.currentTimeMillis();

    // Create database
    CreateDatabaseRequest createRequest = CreateDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName(testDbName)
        .setType("graph")
        .build();

    adminStub.createDatabase(createRequest);

    // Verify it exists
    ExistsDatabaseRequest existsRequest = ExistsDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName(testDbName)
        .build();

    assertThat(adminStub.existsDatabase(existsRequest).getExists()).isTrue();

    // Drop database
    DropDatabaseRequest dropRequest = DropDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName(testDbName)
        .build();

    adminStub.dropDatabase(dropRequest);

    // Verify it no longer exists
    assertThat(adminStub.existsDatabase(existsRequest).getExists()).isFalse();
  }

  /**
   * Issue #7413: a name already taken is refused as the HTTP command refuses it, and the idempotent form says
   * whether it created anything, so a client can tell "created for me" from "already there".
   */
  @Test
  void createDatabaseRefusesATakenNameUnlessAskedToTolerateIt() {
    final String testDbName = "grpc_exists_db_" + System.currentTimeMillis();
    final CreateDatabaseRequest strict = CreateDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName(testDbName)
        .setType("document")
        .build();
    try {
      assertThat(adminStub.createDatabase(strict).getCreated()).isTrue();

      assertThatThrownBy(() -> adminStub.createDatabase(strict))
          .isInstanceOf(StatusRuntimeException.class)
          .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS))
          .hasMessageContaining(testDbName);

      final CreateDatabaseResponse tolerated = adminStub.createDatabase(strict.toBuilder().setIfNotExists(true).build());
      assertThat(tolerated.getCreated()).isFalse();
    } finally {
      adminStub.dropDatabase(DropDatabaseRequest.newBuilder().setCredentials(credentials()).setName(testDbName)
          .setIfExists(true).build());
    }
  }

  @Test
  void dropDatabaseRefusesAMissingNameUnlessAskedToTolerateIt() {
    final DropDatabaseRequest strict = DropDatabaseRequest.newBuilder()
        .setCredentials(credentials())
        .setName("nonexistent_db_for_drop_test")
        .build();

    assertThatThrownBy(() -> adminStub.dropDatabase(strict))
        .isInstanceOf(StatusRuntimeException.class)
        .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND))
        .hasMessageContaining("nonexistent_db_for_drop_test");

    assertThat(adminStub.dropDatabase(strict.toBuilder().setIfExists(true).build()).getDropped()).isFalse();
  }

  /** A database that IS there is dropped and the answer says so, in both forms. */
  @Test
  void dropDatabaseReportsWhatItDropped() {
    final String testDbName = "grpc_dropped_db_" + System.currentTimeMillis();
    adminStub.createDatabase(CreateDatabaseRequest.newBuilder().setCredentials(credentials()).setName(testDbName).build());
    assertThat(adminStub.dropDatabase(DropDatabaseRequest.newBuilder().setCredentials(credentials()).setName(testDbName)
        .setIfExists(true).build()).getDropped()).isTrue();
    assertThat(adminStub.existsDatabase(ExistsDatabaseRequest.newBuilder().setCredentials(credentials())
        .setName(testDbName).build()).getExists()).isFalse();
  }

  /**
   * Names are exact. The guard used to be case-folded while the registry and the operation were not, so a
   * differently-cased name was reported as existing by one and unknown by the other.
   */
  @Test
  void databaseNamesAreExactNotCaseFolded() {
    final String testDbName = "grpc_Cased_db_" + System.currentTimeMillis();
    adminStub.createDatabase(CreateDatabaseRequest.newBuilder().setCredentials(credentials()).setName(testDbName).build());
    try {
      final String otherCase = testDbName.toLowerCase();
      assertThat(adminStub.existsDatabase(ExistsDatabaseRequest.newBuilder().setCredentials(credentials())
          .setName(otherCase).build()).getExists()).isFalse();
      assertThatThrownBy(() -> adminStub.dropDatabase(DropDatabaseRequest.newBuilder().setCredentials(credentials())
          .setName(otherCase).build()))
          .isInstanceOf(StatusRuntimeException.class)
          .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    } finally {
      adminStub.dropDatabase(DropDatabaseRequest.newBuilder().setCredentials(credentials()).setName(testDbName).build());
    }
  }

  @Test
  void getDatabaseInfoReturnsValidData() {
    GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder()
        .setCredentials(credentials())
        .setName(getDatabaseName())
        .build();

    GetDatabaseInfoResponse response = adminStub.getDatabaseInfo(request);

    assertThat(response.getDatabase()).isEqualTo(getDatabaseName());
    assertThat(response.getType()).isEqualTo("graph");
    assertThat(response.getClasses()).isGreaterThan(0);
  }

  @Test
  void getDatabaseInfoForNonExistentFails() {
    GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder()
        .setCredentials(credentials())
        .setName("nonexistent_database")
        .build();

    assertThatThrownBy(() -> adminStub.getDatabaseInfo(request))
        .isInstanceOf(StatusRuntimeException.class)
        .hasMessageContaining("NOT_FOUND");
  }

  // Regression: #5039
  /**
   * Regression test for issue #5039.
   * <p>
   * The gRPC admin service authenticates the caller's credentials but never checks that the caller
   * holds an administrative (root) role. Any user who owns a valid server account could therefore
   * create or drop any database on the server - a privilege escalation that is also destructive.
   * <p>
   * This test creates a non-admin user (authorized only for a dedicated database) and asserts that
   * mutating admin RPCs ({@code CreateDatabase}, {@code DropDatabase}) are rejected with
   * {@code PERMISSION_DENIED}. A positive control confirms the {@code root} user still succeeds.
   */
  @Nested
  class AdminAuthorization {
    private static final String ALLOWED_DB   = "allowed5039db";
    private static final String LIMITED_USER = "limited5039";
    private static final String LIMITED_PASS = "limited5039pass";

    private ManagedChannel channel;
    private ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub adminStub;

    @BeforeEach
    void setupUserAndChannel() {
      final ServerSecurity security = getServer(0).getSecurity();

      // The database the limited user IS authorized for (still no server-admin role).
      getServer(0).getOrCreateDatabase(ALLOWED_DB);

      if (!security.existsUser(LIMITED_USER)) {
        final JSONObject config = new JSONObject();
        config.put("name", LIMITED_USER);
        config.put("password", security.encodePassword(LIMITED_PASS));
        config.put("databases", new JSONObject().put(ALLOWED_DB, new JSONArray().put("admin")));
        security.createUser(config);
      }

      channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
      adminStub = ArcadeDbAdminServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void teardown() throws InterruptedException {
      if (channel != null) {
        channel.shutdown();
        channel.awaitTermination(5, TimeUnit.SECONDS);
      }
    }

    private DatabaseCredentials limitedCredentials() {
      return DatabaseCredentials.newBuilder().setUsername(LIMITED_USER).setPassword(LIMITED_PASS).build();
    }

    private DatabaseCredentials rootCredentials() {
      return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
    }

    @Test
    void nonAdminCreateDatabaseIsDenied() {
      final String newDb = "grpc_5039_should_not_exist_" + System.currentTimeMillis();

      final CreateDatabaseRequest request = CreateDatabaseRequest.newBuilder()
          .setCredentials(limitedCredentials())
          .setName(newDb)
          .setType("graph")
          .build();

      assertThatThrownBy(() -> adminStub.createDatabase(request))
          .isInstanceOf(StatusRuntimeException.class)
          .hasMessageContaining("PERMISSION_DENIED");

      // The database must NOT have been created by the unauthorized caller.
      assertThat(getServer(0).existsDatabase(newDb)).isFalse();
    }

    @Test
    void nonAdminDropDatabaseIsDenied() {
      // Target an existing database the limited user must never be able to destroy.
      final String targetDb = getDatabaseName();
      assertThat(getServer(0).existsDatabase(targetDb)).isTrue();

      final DropDatabaseRequest request = DropDatabaseRequest.newBuilder()
          .setCredentials(limitedCredentials())
          .setName(targetDb)
          .build();

      assertThatThrownBy(() -> adminStub.dropDatabase(request))
          .isInstanceOf(StatusRuntimeException.class)
          .hasMessageContaining("PERMISSION_DENIED");

      // The database must still exist after the denied drop.
      assertThat(getServer(0).existsDatabase(targetDb)).isTrue();
    }
  }

  /** Issue #15716: {@code ExportSecurity} and {@code ImportSecurity}, the counterparts of the two HTTP routes. */
  @Nested
  class SecurityDocument {
    private static final String ALICE    = "alice15716";
    private static final String PASSWORD = "alice-password";

    /** The audit lines alone, to count them. */
    private final List<String> audit   = Collections.synchronizedList(new ArrayList<>());
    /** Every record of every level, with its throwable: what must not hold a secret or a name of the document. */
    private final List<String> records = Collections.synchronizedList(new ArrayList<>());
    private       Logger       previousLogger;
    private       JSONObject   original;

    @BeforeEach
    void captureTheLogAndTheSecurity() {
      original = security().exportSecurity();
      previousLogger = LogManager.instance().getLogger();
      LogManager.instance().setLogger(new AuditLogger());
    }

    @AfterEach
    void restoreTheLogAndTheSecurity() {
      LogManager.instance().setLogger(previousLogger);
      // The files outlive the server of one test
      security().importSecurityClusterWide(original, SecurityImportMode.REPLACE, true);
    }

    @Test
    void aRoundTripBringsTheUsersBack() {
      createAlice();
      final String hash = security().getUser(ALICE).getPassword();

      final String document = adminStub.exportSecurity(exportRequest(credentials())).getDocumentJson();
      assertThat(document).contains(ALICE, hash).doesNotContain(PASSWORD);

      security().dropUser(ALICE);

      final ImportSecurityResponse imported = adminStub.importSecurity(importRequest(credentials(), document, "merge"));

      assertThat(imported.getUsers()).as("alice, and not root").isEqualTo(1);
      assertThat(imported.getGroups()).isGreaterThan(0);
      assertThat(imported.getApiTokens()).isZero();
      assertThat(security().authenticate(ALICE, PASSWORD, null)).isNotNull();

      assertThat(audit).hasSize(2);
      assertThat(audit.getFirst()).contains("export completed").contains("'root'").contains("127.0.0.1").contains("users 2");
      assertThat(audit.getLast()).contains("import completed (users 1, ").contains("mode merge").contains("includeRoot false");
      assertThat(records).noneMatch(line -> line.contains(hash));
    }

    @Test
    void rootChangesOnlyWithIncludeRoot() {
      final JSONObject document = security().exportSecurity();
      final String previous = security().getUser("root").getPassword();
      final String other = security().encodePassword("another-root-password");
      final JSONArray users = document.getJSONArray("users");
      for (int i = 0; i < users.length(); i++)
        if ("root".equals(users.getJSONObject(i).getString("name")))
          users.getJSONObject(i).put("password", other);

      adminStub.importSecurity(importRequest(credentials(), document.toString(), "replace"));
      assertThat(security().getUser("root").getPassword()).as("absent means false").isEqualTo(previous);

      adminStub.importSecurity(importRequest(credentials(), document.toString(), "replace").toBuilder().setIncludeRoot(true).build());
      assertThat(security().getUser("root").getPassword()).isEqualTo(other);
    }

    @Test
    void onlyRootMayCallThem() {
      createAlice();
      final DatabaseCredentials alice = DatabaseCredentials.newBuilder().setUsername(ALICE).setPassword(PASSWORD).build();
      final String document = security().exportSecurity().toString();

      assertRefused(() -> adminStub.exportSecurity(exportRequest(alice)), Status.Code.PERMISSION_DENIED);
      assertRefused(() -> adminStub.importSecurity(importRequest(alice, document, "replace")), Status.Code.PERMISSION_DENIED);

      assertThat(security().existsUser(ALICE)).isTrue();
      assertThat(audit).hasSize(2);
      assertThat(audit.getFirst()).contains("export refused (not root)").contains(ALICE).contains("127.0.0.1");
      assertThat(audit.getLast()).contains("import refused (not root)").contains("mode replace");
      // The failed call keeps its line, without the description
      assertThat(records).filteredOn(line -> line.contains("gRPC call failed")).hasSize(2)
          .allSatisfy(line -> assertThat(line).contains("code=PERMISSION_DENIED").doesNotContain("description", "not authorized"));
    }

    @Test
    void aBadRequestIsAnInvalidArgumentThatQuotesNoSecret() {
      final String document = security().exportSecurity().toString();
      final JSONObject clearText = security().exportSecurity();
      clearText.getJSONArray("users").put(new JSONObject().put("name", "mallory").put("password", "a-secret-value"));
      clearText.getJSONObject("groups").getJSONObject("databases")
          .put("db15716", new JSONObject().put("groups", new JSONObject().put("grp15716", "a-secret-value")));
      clearText.getJSONObject("apiTokens").getJSONArray("tokens")
          .put(new JSONObject().put("name", "tok15716").put("token", "a-secret-value"));
      final String before = security().exportSecurity().toString();

      final String[][] requests = { //
          { document, "" }, //
          { document, "a-secret-value\nforged" }, //
          { "", "merge" }, //
          { "{\"users\": \"a-secret-value", "merge" }, //
          { "[\"a-secret-value\"]", "merge" }, //
          { clearText.toString(), "replace" } };
      for (final String[] request : requests) {
        audit.clear();
        records.clear();
        final StatusRuntimeException refusal = assertRefused(
            () -> adminStub.importSecurity(importRequest(credentials(), request[0], request[1])), Status.Code.INVALID_ARGUMENT);

        // A mode is the client's own word, and the answer may repeat it: the document it may not
        if (!request[1].startsWith("a-secret-value"))
          assertThat(refusal.getStatus().getDescription()).isNotBlank().doesNotContain("a-secret-value");
        assertThat(audit).hasSize(1);
        assertThat(audit.getFirst()).contains("import refused (bad request)").doesNotContain("\n");
        // The caller is told which entries are wrong: the log is not
        if (request[0].contains("mallory"))
          assertThat(refusal.getStatus().getDescription()).contains("mallory", "db15716", "grp15716", "tok15716");
        assertThat(records).anyMatch(line -> line.contains("gRPC call failed") && line.contains("code=INVALID_ARGUMENT"))
            .allSatisfy(line -> assertThat(line).doesNotContain("a-secret-value", "forged", "mallory", "db15716", "grp15716",
                "tok15716"));
      }
      assertThat(security().exportSecurity().toString()).isEqualTo(before);
    }

    @Test
    void anIncompleteImportIsUnavailableAndNamesWhatWasApplied() throws Exception {
      createAlice();
      final String document = security().exportSecurity().toString();
      final File usersFile = Path.of(getServer(0).getRootPath(), "config", SecurityUserFileRepository.FILE_NAME).toFile();
      assertThat(usersFile.delete()).isTrue();
      // A directory that is not empty cannot be renamed over, whoever runs the test
      assertThat(new File(usersFile, "blocker").mkdirs()).isTrue();
      final String hash = security().getUser(ALICE).getPassword();
      records.clear();
      try {
        final StatusRuntimeException failure = assertRefused(
            () -> adminStub.importSecurity(importRequest(credentials(), document, "merge")), Status.Code.UNAVAILABLE);

        assertThat(failure.getStatus().getDescription()).contains("Applied: groups.", "may still be applied: users.",
            "Not applied: API tokens.", "again");
        assertThat(failure.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).as("named, so no client reads a lost connection")
            .isEqualTo(SecurityImportIncompleteException.class.getName());
        assertThat(audit).hasSize(1);
        assertThat(audit.getFirst()).contains("import incomplete (applied [groups]").contains("unconfirmed [users]")
            .contains("not applied [API tokens]");
        final String reason = failure.getStatus().getDescription().substring(
            failure.getStatus().getDescription().indexOf("Reason: ") + "Reason: ".length());
        assertThat(reason).isNotBlank();
        assertThat(records).filteredOn(line -> line.contains(reason)).as("the reason '%s' is logged once", reason).hasSize(1);
        assertThat(records).noneMatch(line -> line.contains(hash) || line.contains(ALICE));
      } finally {
        FileUtils.deleteRecursively(usersFile);
      }
      adminStub.importSecurity(importRequest(credentials(), document, "merge"));
    }

    /**
     * The groups in force hold, for a database of the document, an entry the merge cannot read. It was the UNAVAILABLE of an
     * incomplete import, which a client sends again and which failed again.
     */
    // Regression: #16287 a merge the groups in force cannot take is FAILED_PRECONDITION and names the database
    @Test
    void aMergeTheGroupsInForceCannotTakeIsAFailedPreconditionThatNamesTheDatabase() {
      createAlice();
      final JSONObject document = security().exportSecurity();
      final JSONObject databases = document.getJSONObject("groups").getJSONObject("databases");
      databases.put("db16287a", new JSONObject().put("groups", new JSONObject()))
          .put("db16287b", new JSONObject().put("groups", new JSONObject()));
      security().dropUser(ALICE);
      final JSONObject stored = new JSONObject(security().getGroupsJsonPayload());
      stored.getJSONObject("databases").put("db16287a", new JSONArray())
          .put("db16287b", new JSONObject().put("groups", new JSONArray()));
      security().applyReplicatedGroups(stored.toString());
      final String before = security().exportSecurity().toString();
      audit.clear();
      records.clear();

      final StatusRuntimeException refusal = assertRefused(
          () -> adminStub.importSecurity(importRequest(credentials(), document.toString(), "merge")),
          Status.Code.FAILED_PRECONDITION);

      assertThat(refusal.getStatus().getDescription()).contains("nothing was changed", "server-groups.json",
          "not in the imported document", "database 'db16287a' is not a JSON object",
          "database 'db16287b' has a 'groups' that is not a JSON object");
      assertThat(refusal.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).as("not one a client retries or redirects on")
          .isNull();
      assertThat(audit).hasSize(1);
      assertThat(audit.getFirst()).contains("import refused (groups in force not mergeable): user 'root'").contains("mode merge");
      assertThat(security().exportSecurity().toString()).isEqualTo(before);
      assertThat(security().existsUser(ALICE)).isFalse();

      // A replace does not read the groups in force
      adminStub.importSecurity(importRequest(credentials(), document.toString(), "replace"));
      assertThat(security().existsUser(ALICE)).isTrue();
    }

    /** Nothing was submitted, so the answer is the one of a group change refused for the same reason, and not a partial import. */
    @Test
    void anImportTheClusterIsNotReadyForIsAnsweredAsAGroupChange() {
      final String document = security().exportSecurity().toString();
      final StatusRuntimeException groupChange;
      final StatusRuntimeException refusal;
      getServer(0).setHA(new NotReadyLeader());
      try {
        groupChange = assertRefused(() -> adminStub.saveGroup(SaveGroupRequest.newBuilder().setCredentials(credentials())
            .setDatabase("db15716").setName("grp15716").setGroupJson("{}").build()), Status.Code.FAILED_PRECONDITION);
        refusal = assertRefused(() -> adminStub.importSecurity(importRequest(credentials(), document, "merge")),
            Status.Code.FAILED_PRECONDITION);
      } finally {
        getServer(0).setHA(null);
      }

      assertThat(refusal.getStatus().getDescription()).isEqualTo(groupChange.getStatus().getDescription()).contains("arcadedb2");
      assertThat(refusal.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY))
          .isEqualTo(groupChange.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY));
      assertThat(audit).hasSize(1);
      assertThat(audit.getFirst()).contains("import refused (cluster not ready): user 'root'").contains("mode merge");
    }

    /** The name a call claims is its own word: once the server knows who calls, the line names that user. */
    @Test
    void theAuditNamesTheAuthenticatedUserAndTheClaimedOneOnlyWithoutIt() {
      final FakeServerSecurity fake = FakeServerSecurity.create();
      final ArcadeDbGrpcAdminService service = new ArcadeDbGrpcAdminService(FakeArcadeDBServer.create().security(fake),
          new DefaultCredentialsValidator());
      final DatabaseCredentials claimed = DatabaseCredentials.newBuilder().setUsername("claimed\n'name").setPassword(PASSWORD).build();
      final List<Throwable> failures = new ArrayList<>();

      fake.returns("authenticate", TestServerHelper.securityUser("bob\n15716"));
      service.exportSecurity(exportRequest(claimed), collectingFailures(failures));
      fake.returns("authenticate", null);
      service.exportSecurity(exportRequest(claimed), collectingFailures(failures));

      assertThat(failures).hasSize(2);
      assertThat(audit).hasSize(2);
      assertThat(audit.getFirst()).contains("export refused (not root): user 'bob?15716'").doesNotContain("claimed");
      assertThat(audit.getLast()).contains("export refused (not authenticated): user 'claimed?\\'name'");
    }

    /** The admin service takes a request of 1 MiB at most, which HTTP does not: the refusal has to say it. */
    @Test
    void aDocumentOverTheRequestLimitIsRefusedByName() {
      final String document = security().exportSecurity().put("padding", "x".repeat(GrpcRequestSizeLimit.MAX_REQUEST_BYTES))
          .toString();

      final StatusRuntimeException refusal = assertRefused(
          () -> adminStub.importSecurity(importRequest(credentials(), document, "merge")), Status.Code.RESOURCE_EXHAUSTED);

      assertThat(refusal.getStatus().getDescription()).contains("maximum size of " + GrpcRequestSizeLimit.MAX_REQUEST_BYTES);
    }

    /** A loopback peer is always safe, so the service is called without the interceptor that vouches for the transport. */
    @Test
    void aTransportNobodyVouchesForIsRefusedAndLogged() {
      final ArcadeDbGrpcAdminService service = new ArcadeDbGrpcAdminService(getServer(0), new DefaultCredentialsValidator());
      final List<Throwable> failures = new ArrayList<>();

      service.exportSecurity(exportRequest(credentials()), collectingFailures(failures));
      service.importSecurity(importRequest(credentials(), "{}", "merge"), collectingFailures(failures));

      assertThat(failures).hasSize(2).allSatisfy(failure -> {
        assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(Status.fromThrowable(failure).getDescription()).contains("security document").doesNotContain("API token material");
      });
      assertThat(audit).hasSize(2).allSatisfy(line -> assertThat(line).contains("refused (transport)"));
    }

    /** Whoever is not root is refused as such, and learns nothing about the transport. */
    @Test
    void rootIsCheckedBeforeTheTransport() {
      createAlice();
      final DatabaseCredentials alice = DatabaseCredentials.newBuilder().setUsername(ALICE).setPassword(PASSWORD).build();
      final ArcadeDbGrpcAdminService service = new ArcadeDbGrpcAdminService(getServer(0), new DefaultCredentialsValidator());
      final List<Throwable> failures = new ArrayList<>();

      service.exportSecurity(exportRequest(alice), collectingFailures(failures));
      service.importSecurity(importRequest(alice, "{}", "merge"), collectingFailures(failures));

      assertThat(failures).hasSize(2).allSatisfy(
          failure -> assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
      assertThat(audit).hasSize(2).allSatisfy(line -> assertThat(line).contains("refused (not root)"));
    }

    private <T> StreamObserver<T> collectingFailures(final List<Throwable> failures) {
      return new StreamObserver<>() {
        @Override
        public void onNext(final T value) {
          throw new AssertionError("The call must not be answered");
        }

        @Override
        public void onError(final Throwable t) {
          failures.add(t);
        }

        @Override
        public void onCompleted() {
        }
      };
    }

    private StatusRuntimeException assertRefused(final ThrowingCallable call, final Status.Code code) {
      final StatusRuntimeException failure = catchThrowableOfType(StatusRuntimeException.class, call);
      assertThat(failure).isNotNull();
      assertThat(failure.getStatus().getCode()).as(failure.getMessage()).isEqualTo(code);
      return failure;
    }

    private void createAlice() {
      security().createUser(new JSONObject().put("name", ALICE).put("password", security().encodePassword(PASSWORD))
          .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin"))));
    }

    private ServerSecurity security() {
      return getServer(0).getSecurity();
    }

    private ExportSecurityRequest exportRequest(final DatabaseCredentials credentials) {
      return ExportSecurityRequest.newBuilder().setCredentials(credentials).build();
    }

    private ImportSecurityRequest importRequest(final DatabaseCredentials credentials, final String document, final String mode) {
      return ImportSecurityRequest.newBuilder().setCredentials(credentials).setDocumentJson(document).setMode(mode).build();
    }

    /** The leader of a cluster with a peer that has not proved it can decode the group entry. */
    private static final class NotReadyLeader implements HAServerPlugin {
      @Override
      public boolean replicateSecurityGroups(final String groupsJson, final String expectedFingerprint) {
        throw new ClusterCapabilityNotReadyException("peer(s) [arcadedb2] have not advertised the capability",
            "security-groups-entry", List.of("arcadedb2"));
      }

      @Override
      public boolean isLeader() {
        return true;
      }

      @Override
      public ELECTION_STATUS getElectionStatus() {
        return ELECTION_STATUS.DONE;
      }

      @Override
      public String getLeaderName() {
        return null;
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
      public String getClusterName() {
        return "test";
      }

      @Override
      public Map<String, Object> getStats() {
        return Map.of();
      }

      @Override
      public int getConfiguredServers() {
        return 2;
      }

      @Override
      public void shutdownRemoteServer(final String serverName) {
      }

      @Override
      public void disconnectCluster() {
      }

      @Override
      public void startService() {
      }
    }

    /** Keeps every record and passes nothing on. */
    private final class AuditLogger implements Logger {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
          final Object a1, final Object a2, final Object a3, final Object a4, final Object a5, final Object a6, final Object a7,
          final Object a8, final Object a9, final Object a10, final Object a11, final Object a12, final Object a13, final Object a14,
          final Object a15, final Object a16, final Object a17) {
        log(requester, level, message, e, context,
            new Object[] { a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a11, a12, a13, a14, a15, a16, a17 });
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
          final Object... args) {
        String text;
        try {
          text = args == null || args.length == 0 ? message : message.formatted(args);
        } catch (final IllegalFormatException invalid) {
          text = message + " " + Arrays.toString(args);
        }
        if (level == Level.INFO && message.startsWith("Security %s "))
          audit.add(text);
        if (e != null) {
          final StringWriter trace = new StringWriter();
          e.printStackTrace(new PrintWriter(trace, true));
          text = text + "\n" + trace;
        }
        records.add(text);
      }

      @Override
      public void flush() {
      }
    }
  }
}
