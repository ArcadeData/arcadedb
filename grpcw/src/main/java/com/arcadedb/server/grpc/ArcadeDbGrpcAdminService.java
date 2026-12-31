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

import com.arcadedb.Constants;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.OperationProgress;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.DatabaseOperationInProgressException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.Index;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.DatabaseAlreadyExistsException;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.http.HttpAuthSession;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.DatabaseUserContext;
import com.arcadedb.server.security.SecurityGroupsNotMergeableException;
import com.arcadedb.server.security.SecurityImportIncompleteException;
import com.arcadedb.server.security.SecurityImportMode;
import com.arcadedb.server.security.SecurityImportResult;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.server.security.UserAlreadyExistsException;
import com.arcadedb.server.security.credential.CredentialsValidator;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * gRPC admin service for server and database administration.
 * Provides server info, database CRUD, and basic management operations.
 */
public class ArcadeDbGrpcAdminService extends ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceImplBase {

  private final ArcadeDBServer       server;
  private final CredentialsValidator credentialsValidator;
  /**
   * The transport-independent control plane, shared with the HTTP {@code POST /api/v1/server}
   * handler so the two protocols run one implementation of each administrative operation rather than
   * two that can drift (issue #7304).
   */
  private final ServerControlPlane   controlPlane;

  /**
   * The classified refusals of {@link #toStatus}. {@code toStatus} walks the cause chain one frame at a time from the
   * head and answers the first frame an arm classifies, so the order of the arms only decides between arms that classify
   * the SAME frame: a subtype before its supertype.
   * <p>
   * A table rather than a ladder of {@code instanceof} tests, because a ladder is what produced #10158: #10089 taught ONE
   * arm to look along the chain the engine wraps a failure in, and the other eleven still read the head frame, so one
   * wrapper turned "that name is taken" or "the quorum is momentarily unreachable" into {@code INTERNAL}. An arm added
   * here is walked the same way as every other, and {@code GrpcRefusalStatusMappingTest} fails until it has a
   * case of its own.
   * <p>
   * The table holds only what this service answers DIFFERENTLY from the data plane, or what {@link ErrorCategory} does not
   * know at all (the control plane's own types). It is not the classification of the engine's exceptions: a failure no arm
   * names is answered from its {@link ErrorCategory} by {@link GrpcErrorMapper}, as {@code ExecuteCommand} answers it, so a
   * category of refusals does not need an arm to stop reading as a server fault (issue #12550). Do not add an arm for an
   * engine type to give it the status its category already has.
   */
  static final RefusalArm[] REFUSAL_ARMS = {
      // Raised by this class itself; the authorization refusal is checked before the authentication one because it is
      // the more specific outcome, not because of any inheritance between the two
      RefusalArm.own(AdminAuthorizationException.class, Status.Code.PERMISSION_DENIED),
      // A restore/import URL this server refuses to fetch. Before the plain SecurityException arm because it is a
      // subtype of it, and because it is emphatically not an authentication failure: the caller is authenticated, and
      // re-sending credentials will not make the URL acceptable. PERMISSION_DENIED says that; UNAUTHENTICATED would send
      // the caller to fix the wrong thing (issue #7308)
      RefusalArm.own(ServerControlPlane.RestoreImportUrlNotAllowedException.class, Status.Code.PERMISSION_DENIED),
      RefusalArm.generic(SecurityException.class, Status.Code.UNAUTHENTICATED, ErrorCategory.SECURITY),
      // ServerSecurityException does NOT extend java.lang.SecurityException, so it reaches here rather than the arm
      // above. Authentication failures never do - authenticate() converts those to a plain SecurityException - so what
      // is left is a security policy refusing the operation. The HTTP control plane answers that 403
      // (AbstractServerHttpHandler.isSecurityFailure treats the two exception types alike), and PERMISSION_DENIED is the
      // status that says the same thing. The shared credentials validator rejecting a short name or password on
      // createUser is NOT answered here: ServerControlPlane.validateNewUser raises it as an IllegalArgumentException,
      // which is found first on the chain and answered INVALID_ARGUMENT, HTTP's 400 (issue #14075)
      RefusalArm.own(ServerSecurityException.class, Status.Code.PERMISSION_DENIED),
      // The operation named a user, group or token that does not exist. HTTP answers these 404, and NOT_FOUND is the
      // status that says the same thing (issue #7309)
      RefusalArm.own(ServerControlPlane.NotFoundException.class, Status.Code.NOT_FOUND),
      // A token name already issued: HTTP's 409 on this transport, and distinct from INVALID_ARGUMENT because the request
      // is well formed - it is the identity that is taken. A user or database name already taken is the same conflict
      // (issues #10073, #10074), and not a ServerSecurityException nor a malformed argument. DatabaseAlreadyExistsException
      // extends IllegalArgumentException, so it must stay above that arm; the restore routes raise a plain
      // IllegalArgumentException for a taken target and keep INVALID_ARGUMENT below (issue #7395). Named by a trailer of their
      // own, NAME_TAKEN_KEY, which is what the Java client reads as a taken name on every admin RPC (#10075, #10154, #10143):
      // the signal used to be the ABSENCE of a class-name trailer, which no other arm could then ever send. Still no
      // class-name trailer, because a client that predates NAME_TAKEN_KEY reads a trailer-less ALREADY_EXISTS as a taken
      // name, while a class it does not know would send it back to the duplicate-key reading
      RefusalArm.own(ServerControlPlane.AlreadyExistsException.class, Status.Code.ALREADY_EXISTS)
          .naming(GrpcErrorMapper.NAME_TAKEN_KEY),
      RefusalArm.own(UserAlreadyExistsException.class, Status.Code.ALREADY_EXISTS)
          .naming(GrpcErrorMapper.NAME_TAKEN_KEY),
      RefusalArm.own(DatabaseAlreadyExistsException.class, Status.Code.ALREADY_EXISTS)
          .naming(GrpcErrorMapper.NAME_TAKEN_KEY),
      // A backup, restore or import already running on the same database is HTTP's 409 on the other transport: the
      // request is well formed and authorized, and retrying once the other operation finishes is the fix. The engine's
      // base type, so RestoreBackup, RestoreDatabase and ImportDatabase get the same status TriggerBackup already got
      // (issue #7384 - BackupInProgressException and ServerControlPlane.OperationInProgressException both extend it).
      // ExecuteCommand, which is where a SQL 'BACKUP DATABASE' refused by the same slot surfaces, is on the other
      // service and maps it to the same ABORTED through GrpcErrorMapper (issue #7443)
      RefusalArm.own(DatabaseOperationInProgressException.class, Status.Code.ABORTED),
      // A rejected argument must not read as a server fault: an empty database name, an unparseable setting value or a
      // backup file name outside the backup directory are all the caller's to fix
      RefusalArm.generic(IllegalArgumentException.class, Status.Code.INVALID_ARGUMENT, ErrorCategory.VALIDATION),
      // The statement an admin RPC runs on the caller's behalf, refused by the database: today the ALIGN DATABASE refusal of
      // #11796 (a CommandSemanticException), out of AlignDatabase. HTTP answers every CommandParsingException 400, and the data
      // plane answers the same statement sent through ExecuteCommand INVALID_ARGUMENT (ErrorCategory.PARSING); without this arm
      // the RPC answered INTERNAL, a server fault, and production mode concealed the sentence that says why (issue #12464).
      // An ArcadeDB-authored sentence: the only statements this service runs are ones the control plane wrote
      RefusalArm.own(CommandParsingException.class, Status.Code.INVALID_ARGUMENT),
      // The operation cannot run in this server's configuration at all - HA not enabled, connect cluster unsupported -
      // rather than having been attempted and failed. Only that subtype: a plain CommandExecutionException from here
      // means the operation ran and failed (a backup archive that could not be deleted), which is INTERNAL, not a
      // precondition the caller can satisfy
      RefusalArm.own(ServerControlPlane.OperationNotAvailableException.class, Status.Code.FAILED_PRECONDITION),
      // A transient failure the caller fixes by sending the same request again - most concretely
      // QuorumNotReachedException out of any admin operation that has to commit a Raft entry. The HTTP control plane
      // answers every NeedRetryException 503 (AbstractServerHttpHandler), and UNAVAILABLE is the status that says the
      // same thing here; without this arm it reached the catch-all and came out INTERNAL, which tells a client the
      // server broke rather than to retry (issue #7532, absorbing #7550). LAST of the named arms because it is a
      // supertype: ServerIsNotTheLeaderException extends it and is answered before this table, with the redirect
      // trailers it needs. Named in the class-name trailer (issue #10143): a status-only UNAVAILABLE is what a lost
      // connection looks like, so the client reads it on a write as an outcome that may already have been applied and
      // must not be retried - the opposite of this answer, which is that nothing was applied and sending it again is the fix
      RefusalArm.generic(NeedRetryException.class, Status.Code.UNAVAILABLE, ErrorCategory.RETRY)
          .naming(GrpcErrorMapper.EXCEPTION_CLASS_KEY) };

  /**
   * One classified refusal of {@link #toStatus}: a failure of {@code type}, found anywhere along the cause chain, is
   * answered {@code code}. Its description is the refusal's own sentence, except for a {@code broad} type found under a
   * wrapper in production mode, whose text is concealed like the catch-all's.
   * <p>
   * {@code broad} marks the types that are not ArcadeDB's own: a JDK {@link IllegalArgumentException} or
   * {@link SecurityException}, or a {@link NeedRetryException} out of the replication layer, says nothing about who wrote
   * its message. Raised as the head frame by this service or the control plane, it is a sentence about the request; buried
   * under a wrapper, it can come from any library on the way and carry a path or an internal. The STATUS is kept either
   * way, because the status is what the client acts on (issue #10158).
   * <p>
   * {@code trailer}, when not {@code null}, is the trailer the class name of the classified frame is sent in: the arms whose
   * TYPE the client has to act on, and not only their status (issue #10143). {@code null} sends no trailer, and the client
   * maps the status code alone.
   * <p>
   * {@code category}, of a {@code broad} arm only, is the {@link ErrorCategory} of the arm's own type. A {@code broad} type
   * is a supertype the engine also derives its own exceptions from, and {@link ErrorCategory} ranks some of them above it
   * with another verdict: an {@code EquivalentIndexException} is an {@link IllegalArgumentException} by inheritance and a
   * name already taken by classification. Such a frame is not this arm's, see {@link #leavesToCategory} (issue #12550).
   */
  record RefusalArm(Class<? extends Throwable> type, Status.Code code, boolean broad, Metadata.Key<String> trailer,
                    ErrorCategory category) {
    /** An ArcadeDB-authored refusal: its sentence is about the request at any depth. */
    static RefusalArm own(final Class<? extends Throwable> type, final Status.Code code) {
      return new RefusalArm(type, code, false, null, null);
    }

    /**
     * A JDK or replication-layer type, whose text is concealed in production when it is found under a wrapper.
     *
     * @param category the category {@link ErrorCategory} classifies {@code type} itself in
     */
    static RefusalArm generic(final Class<? extends Throwable> type, final Status.Code code, final ErrorCategory category) {
      return new RefusalArm(type, code, true, null, category);
    }

    /** This arm, sending the class name of the frame it classified in {@code key}. */
    RefusalArm naming(final Metadata.Key<String> key) {
      return new RefusalArm(type, code, broad, key, category);
    }

    /**
     * Whether {@code frame}, an instance of this arm's type, is one the engine classifies apart from that type, so that its
     * {@link ErrorCategory} answers it and not this arm: a subtype of a {@code broad} type that {@link ErrorCategory} decides
     * on the frame itself, in another category than the arm's own type. A plain instance of the type, a subtype the engine
     * does not single out (a {@code NumberFormatException}, a {@code QuorumNotReachedException}) and a frame that only
     * CARRIES another verdict in its cause all stay with the arm: a failure raised as itself keeps the answer of its own
     * type whatever its cause carries (issue #10158).
     */
    boolean leavesToCategory(final Throwable frame) {
      return broad && frame.getClass() != type && ErrorCategory.classifiedCause(frame) == frame && ErrorCategory.of(frame) != category;
    }

    /**
     * The trailers this arm answers {@code frame} with, or {@code null} when it sends none. The class name is sent in
     * production mode too, as {@code GrpcErrorMapper} sends it on every data-plane answer: it is the TYPE the client acts
     * on, not free-form text, which is what production mode conceals. Only an ArcadeDB class is named as itself; a
     * subtype from any other package (a {@code broad} arm can classify one) is named by the arm's own type, which is all
     * the client needs to act on and says nothing about what is installed on the server.
     */
    Metadata trailersFor(final Throwable frame) {
      if (trailer == null)
        return null;
      final String frameClass = frame.getClass().getName();
      final Metadata trailers = new Metadata();
      trailers.put(trailer, frameClass.startsWith("com.arcadedb.") ? frameClass : type.getName());
      return trailers;
    }
  }

  public ArcadeDbGrpcAdminService(final ArcadeDBServer server, CredentialsValidator credentialsValidator) {

    this.server = Objects.requireNonNull(server, "server");
    this.credentialsValidator = Objects.requireNonNull(credentialsValidator, "credentialsValidator");
    this.controlPlane = new ServerControlPlane(this.server);
  }

  // ------------------------------------------------------------------------------------
  // RPCs
  // ------------------------------------------------------------------------------------

  @Override
  public void ping(final PingRequest req, final StreamObserver<PingResponse> resp) {
    respond(resp, "ping", () -> {
      // If you want ping to be open, comment out the next line
      authenticate(req.getCredentials());

      return PingResponse.newBuilder().setOk(true).setServerTimeMs(System.currentTimeMillis()).build();
    });
  }

  @Override
  public void getServerInfo(final GetServerInfoRequest req, final StreamObserver<GetServerInfoResponse> resp) {
    respond(resp, "getServerInfo", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());

      final String version = getServerVersion();
      final long startMs = getServerStartMs();
      final long uptime = startMs > 0 ? Math.max(0, System.currentTimeMillis() - startMs) : 0L;

      final int httpPort = getHttpPort();
      final int grpcPort = getGrpcPort();
      final int binaryPort = getBinaryPort();

      // Counted over the databases this caller may access, as GET /api/v1/server reports them
      // (issue #7304): the total would otherwise tell an unprivileged caller how many databases it
      // cannot see.
      final int dbCount = controlPlane.listAuthorizedDatabases(user).size();

      return GetServerInfoResponse.newBuilder().setVersion(version)
          .setEdition("CE") // adjust if you expose edition
          .setStartTimeMs(startMs).setUptimeMs(uptime).setHttpPort(httpPort).setGrpcPort(grpcPort).setBinaryPort(binaryPort)
          .setDatabasesCount(dbCount).build();
    });
  }

  /**
   * Lists the databases the caller is allowed to see. Listing is the one control-plane read that is
   * not root-only, so the answer is narrowed to the caller instead - the same filter
   * {@code list databases} and {@code GET /api/v1/databases} apply over HTTP. Before issue #7304
   * this RPC answered every authenticated caller with every database name on the server.
   */
  @Override
  public void listDatabases(final ListDatabasesRequest req, final StreamObserver<ListDatabasesResponse> resp) {
    respond(resp, "listDatabases", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());

      final ArrayList<String> names = new ArrayList<>(controlPlane.listAuthorizedDatabases(user));
      names.sort(String.CASE_INSENSITIVE_ORDER);

      return ListDatabasesResponse.newBuilder().addAllDatabases(names).build();
    });
  }

  /**
   * Whether the named database exists <i>and the caller may access it</i>. Both conjuncts, because
   * that is the predicate {@code GET /api/v1/exists/{database}} applies: {@code GetExistsDatabaseHandler}
   * skips the batch {@code filterAuthorizedDatabases} helper only to avoid building a whole authorized
   * set to answer one yes/no, and evaluates {@code canAccessToDatabase} for the single name instead.
   * Without the second conjunct this RPC lets any account enumerate the names of databases it has no
   * grant on, which is the disclosure {@link #listDatabases} and {@link #getDatabaseInfo} were narrowed
   * to close.
   */
  @Override
  public void existsDatabase(final ExistsDatabaseRequest req, final StreamObserver<ExistsDatabaseResponse> resp) {
    respond(resp, "existsDatabase", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());

      final String name = req.getName(); // proto should define 'name' for the DB
      // Exact name, like createDatabase / dropDatabase (issue #7413): what this reports as existing is what a
      // create of the same name would refuse. Open or not (issue #11068): one closed for idleness, or not opened at startup,
      // exists, and its first request opens it. Held or not (issue #11310): one an operator closed, or a restore or a drop
      // holds, exists too.
      final boolean exists = server.isDatabaseOfServer(name) && (user == null || user.canAccessToDatabase(name));

      return ExistsDatabaseResponse.newBuilder().setExists(exists).build();
    });
  }

  @Override
  public void createDatabase(final CreateDatabaseRequest req, final StreamObserver<CreateDatabaseResponse> resp) {
    respond(resp, "createDatabase", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("CreateDatabase");

      final String name = req.getName(); // DB name in proto
      final String type = req.getType(); // "graph" or "document" (logical)

      // Exact name, the registry's and the HTTP command's notion of "the same database": the case-folded guard
      // this used to be let CreateDatabase("MyDb") answer OK for an existing "mydb" and then DropDatabase("MyDb")
      // fail inside the drop (issue #7413). An empty OK told a provisioning tool nothing either way; now the
      // strict default refuses a taken name as HTTP does, and the idempotent form says which happened. A database an operator
      // holds is one too (issue #11310): the idempotent form leaves it as it is instead of failing ALREADY_EXISTS.
      if (server.isDatabaseOfServer(name)) {
        if (req.getIfNotExists())
          return CreateDatabaseResponse.newBuilder().setCreated(false).build();
        throw new ServerControlPlane.AlreadyExistsException("Database '" + name + "' already exists");
      }

      // Physical creation (READ_WRITE is the common default)
      final Database db = createDatabasePhysical(name);

      // Optional: if requested 'graph', initialize default graph types
      if ("graph".equalsIgnoreCase(type)) {
        // The shared ServerDatabase the create returned - don't close it
        db.transaction(() -> {
          final Schema s = db.getSchema();
          if (!s.existsType("V"))
            s.createVertexType("V");
          if (!s.existsType("E"))
            s.createEdgeType("E");
        });
      }
      return CreateDatabaseResponse.newBuilder().setCreated(true).build();
    });
  }

  @Override
  public void dropDatabase(final DropDatabaseRequest req, final StreamObserver<DropDatabaseResponse> resp) {
    respond(resp, "dropDatabase", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("DropDatabase");

      final String name = req.getName();

      // See createDatabase: exact name, strict by default, explicit outcome either way (issue #7413). A database an operator holds
      // exists (issue #11310): a closed one is dropped, and a restore or a drop in progress refuses with its reason (ABORTED),
      // never with "nothing to drop" for a database left on disk.
      if (!server.isDatabaseOfServer(name)) {
        if (req.getIfExists())
          return DropDatabaseResponse.newBuilder().setDropped(false).build();
        throw new ServerControlPlane.NotFoundException("Database '" + name + "' does not exist");
      }

      dropDatabasePhysical(name);

      return DropDatabaseResponse.newBuilder().setDropped(true).build();
    });
  }

  @Override
  public void getDatabaseInfo(final GetDatabaseInfoRequest req, final StreamObserver<GetDatabaseInfoResponse> resp) {
    respond(resp, "getDatabaseInfo", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());

      final String name = req.getName();

      // Schema shape and record counts are database content, so the caller has to be granted the
      // database - the same rule that decides whether GET /api/v1/server reports it (issue #7304).
      // The answer is NOT_FOUND rather than PERMISSION_DENIED so it is the one an unauthorized
      // caller already gets for a name that does not exist.
      if (user != null && !user.canAccessToDatabase(name))
        throw Status.NOT_FOUND.withDescription("Database not found: " + name).asException();

      // A database an operator holds exists (issue #11310): the open below refuses it UNAVAILABLE with the reason, as the data path
      // does, rather than NOT_FOUND
      if (!server.isDatabaseOfServer(name))
        throw Status.NOT_FOUND.withDescription("Database not found: " + name).asException();

      // Use getDatabase which returns a shared ServerDatabase - don't close it
      final Database db = openDatabase(name);
      if (db == null)
        throw Status.NOT_FOUND.withDescription("Database not found: " + name).asException();

      // The census is read with the caller bound, as every other route that reads a database does, and covers only the types the
      // caller may read: a type its per-type permissions deny adds nothing to the classes, the indexes or the records, and is not
      // named among the uncounted ones. Unbound, the answer rested on the engine happening not to gate a count
      final DatabaseInternal database = (DatabaseInternal) db;
      return user == null ? databaseInfo(database, name) : DatabaseUserContext.runAs(database, user, () -> databaseInfo(database, name));
    });
  }

  /**
   * The long-running maintenance operations this server is running for one database, the RPC equivalent
   * of {@code GET /api/v1/progress/{database}} (issue #7310). Answered from the lock-free progress
   * registry, so a client may poll it as often as it likes without touching the database or the operation
   * it is watching.
   * <p>
   * Gated like its HTTP counterpart and not like the rest of this service: {@code GetProgressHandler} runs
   * {@code checkAuthorizationOnDatabase}, so any authenticated account may poll a database it is granted.
   * Making it root-only would be a stricter gate than HTTP applies and would put the progress of an
   * operation out of reach of the very user who started it.
   * <p>
   * An unauthorized caller is refused rather than answered empty. Unlike {@link #getDatabaseInfo}, which
   * hides existence behind NOT_FOUND, the progress registry discloses nothing about a database that is
   * not running an operation - the empty answer is the same for a database that does not exist - so the
   * refusal costs no secrecy and matches the 403 the HTTP route returns.
   */
  @Override
  public void getProgress(final GetProgressRequest req, final StreamObserver<GetProgressResponse> resp) {
    respond(resp, "getProgress", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());

      final String database = req.getDatabase();

      // ORDER MATTERS, and it is the order checkAuthorizationOnDatabase applies: a missing name is
      // rejected BEFORE authorization is evaluated. Reversed, an empty name would be answered by
      // whatever canAccessToDatabase("") happens to return - PERMISSION_DENIED for a scoped account,
      // and for a wildcard-granted one a fall-through to the registry - instead of the INVALID_ARGUMENT
      // that says what the caller actually got wrong.
      if (database.isEmpty())
        throw new IllegalArgumentException("Database parameter is null");

      // This reproduces the ACCESS-CONTROL half of checkAuthorizationOnDatabase and not its other half,
      // which binds the authenticated principal onto the database's DatabaseContext so the engine's
      // per-type ACL layer enforces (GHSA-c23x-pqcj-7hfm). Safe here, and only here, because progress is
      // answered from the OperationProgressRegistry: no database is opened and no record is read, and
      // the one per-type decision progress needs is taken by getProgress(), which is given the user. DO NOT
      // copy this shape into a gRPC
      // handler that touches data - that handler needs the binding too, or it reopens that advisory.
      //
      // The null arm is unreachable today - authenticate() either returns a user or throws - and is kept
      // deliberately, as the same guard in getDatabaseInfo is: it is the shape checkAuthorizationOnDatabase
      // has on the HTTP side, where a null user means an unauthenticated handler, and it keeps this check
      // fail-safe rather than fail-open if authenticate() ever grows a permissive mode.
      if (user != null && !user.canAccessToDatabase(database))
        throw new ServerSecurityException(
            "User '" + user.getName() + "' is not allowed to access database '" + database + "'");

      final GetProgressResponse.Builder builder = GetProgressResponse.newBuilder();
      for (final OperationProgress operation : controlPlane.getProgress(database, user))
        builder.addOperations(toProgressInfo(operation));
      return builder.build();
    });
  }

  /**
   * Creates a server user with the per-database groups the request carries, which is the same document
   * the HTTP {@code create user} command takes. The deprecated {@code role} field is ignored: the
   * security model has no server-wide role, only groups held per database.
   */
  @Override
  public void createUser(final CreateUserRequest req, final StreamObserver<CreateUserResponse> resp) {
    respond(resp, "createUser", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("CreateUser");

      final JSONObject user = new JSONObject().put("name", req.getUser()).put("password", req.getPassword());
      if (!req.getDatabasesMap().isEmpty()) {
        final JSONObject databases = new JSONObject();
        req.getDatabasesMap().forEach((database, groups) -> databases.put(database, new JSONArray(groups.getGroupsList())));
        user.put("databases", databases);
      }
      controlPlane.createUser(user);

      return CreateUserResponse.newBuilder().setSuccess(true).setMessage("User '" + req.getUser() + "' created").build();
    });
  }

  @Override
  public void deleteUser(final DeleteUserRequest req, final StreamObserver<DeleteUserResponse> resp) {
    respond(resp, "deleteUser", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("DeleteUser");

      controlPlane.dropUser(req.getUser());

      return DeleteUserResponse.newBuilder().setSuccess(true).setMessage("User '" + req.getUser() + "' dropped").build();
    });
  }

  @Override
  public void listUsers(final ListUsersRequest req, final StreamObserver<ListUsersResponse> resp) {
    respond(resp, "listUsers", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      final ListUsersResponse.Builder builder = ListUsersResponse.newBuilder();
      final JSONArray users = controlPlane.listUsers();
      for (int i = 0; i < users.length(); i++) {
        final JSONObject user = users.getJSONObject(i);
        final UserInfo.Builder info = UserInfo.newBuilder().setName(user.getString("name"));

        // The grants are a database-name -> group-name-array map. An entry of any other shape is
        // skipped rather than raised: GetUsersHandler copies this document verbatim without looking
        // inside it, so a deployment carrying something unexpected here still reads its user list
        // over HTTP, and must over gRPC too.
        final JSONObject databases = user.getJSONObject("databases");
        for (final String database : databases.keySet()) {
          if (!(databases.get(database) instanceof final JSONArray groupNames))
            continue;
          final UserGroups.Builder groups = UserGroups.newBuilder();
          for (int g = 0; g < groupNames.length(); g++)
            groups.addGroups(String.valueOf(groupNames.get(g)));
          info.putDatabases(database, groups.build());
        }
        builder.addUsers(info.build());
      }
      return builder.build();
    });
  }

  /**
   * Updates an existing user, as {@code PUT /server/users} does. Both mutable fields carry explicit
   * presence in the proto, so "change the password and leave the grants alone" is expressible - which
   * is the whole reason this is a separate RPC rather than a re-run of {@code CreateUser}.
   * <p>
   * Leader-gated for the same reason {@code CreateUser} is: the update goes through
   * {@code updateUserClusterWide}, which on an HA cluster submits a Raft entry.
   */
  @Override
  public void updateUser(final UpdateUserRequest req, final StreamObserver<UpdateUserResponse> resp) {
    respond(resp, "updateUser", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("UpdateUser");

      JSONObject databases = null;
      if (req.hasDatabases()) {
        databases = new JSONObject();
        for (final var entry : req.getDatabases().getDatabasesMap().entrySet())
          databases.put(entry.getKey(), new JSONArray(entry.getValue().getGroupsList()));
      }

      controlPlane.updateUser(req.getUser(), req.hasPassword() ? req.getPassword() : null, databases);

      return UpdateUserResponse.newBuilder().setSuccess(true)
          .setMessage("User '" + req.getUser() + "' updated").build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Groups
  // ------------------------------------------------------------------------------------

  /**
   * The group document. A read, so not leader-gated: every node holds the replicated document (issue #7373).
   */
  @Override
  public void listGroups(final ListGroupsRequest req, final StreamObserver<ListGroupsResponse> resp) {
    respond(resp, "listGroups", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      return ListGroupsResponse.newBuilder().setGroupsJson(controlPlane.listGroups().toString()).build();
    });
  }

  /**
   * Leader-gated like {@code CreateUser} (issue #8109): the save goes through {@code saveGroupClusterWide}, which on
   * an HA cluster submits a Raft entry, and the HTTP route forwards the same request to the leader.
   */
  @Override
  public void saveGroup(final SaveGroupRequest req, final StreamObserver<SaveGroupResponse> resp) {
    respond(resp, "saveGroup", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("SaveGroup");

      controlPlane.saveGroup(req.getDatabase(), req.getName(), parseDocument(req.getGroupJson(), "group_json"));

      return SaveGroupResponse.newBuilder().setSuccess(true)
          .setMessage("Group '" + req.getName() + "' saved for database '" + req.getDatabase() + "'").build();
    });
  }

  @Override
  public void deleteGroup(final DeleteGroupRequest req, final StreamObserver<DeleteGroupResponse> resp) {
    respond(resp, "deleteGroup", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("DeleteGroup");

      controlPlane.deleteGroup(req.getDatabase(), req.getName());

      return DeleteGroupResponse.newBuilder().setSuccess(true)
          .setMessage("Group '" + req.getName() + "' deleted from database '" + req.getDatabase() + "'").build();
    });
  }

  // ------------------------------------------------------------------------------------
  // API tokens
  // ------------------------------------------------------------------------------------

  @Override
  public void listApiTokens(final ListApiTokensRequest req, final StreamObserver<ListApiTokensResponse> resp) {
    respond(resp, "listApiTokens", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      final ListApiTokensResponse.Builder builder = ListApiTokensResponse.newBuilder();
      final JSONArray tokens = controlPlane.listApiTokens();
      for (int i = 0; i < tokens.length(); i++)
        builder.addTokens(toApiTokenInfo(tokens.getJSONObject(i)));

      return builder.build();
    });
  }

  /**
   * Mints an API token. The one RPC on this service whose response carries secret material, and the
   * only one with a transport precondition on top of the usual authentication and authorization: the
   * plaintext token is written back only over TLS or to a loopback peer.
   * <p>
   * The refusal is {@code FAILED_PRECONDITION} rather than {@code PERMISSION_DENIED} because the
   * caller is not the problem - a root credential is exactly right, and the same call over a TLS
   * channel succeeds. What is wrong is the connection it arrived on, which is the caller's to fix by
   * reconnecting, not an authorization decision to appeal.
   * <p>
   * Leader-gated like {@code CreateUser} (issue #8109), after the transport check so a caller on an unsafe
   * connection learns that first rather than being sent to the leader to be refused there.
   */
  @Override
  public void createApiToken(final CreateApiTokenRequest req, final StreamObserver<CreateApiTokenResponse> resp) {
    respond(resp, "createApiToken", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireTransportSafeForSecrets();
      requireLeader("CreateApiToken");

      final JSONObject token = controlPlane.createApiToken(req.getName(), req.getDatabase(), req.getExpiresAt(),
          parseDocument(req.getPermissionsJson(), "permissions_json"));

      // getString with no default would raise on an absent key; the plaintext token is the one field
      // createToken always sets, and reading it defensively would hide its absence rather than report
      // it, so it is read strictly.
      return CreateApiTokenResponse.newBuilder()
          .setToken(token.getString("token"))
          .setInfo(toApiTokenInfo(token))
          .build();
    });
  }

  @Override
  public void deleteApiToken(final DeleteApiTokenRequest req, final StreamObserver<DeleteApiTokenResponse> resp) {
    respond(resp, "deleteApiToken", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      requireLeader("DeleteApiToken");

      controlPlane.deleteApiToken(req.getTokenHash());

      return DeleteApiTokenResponse.newBuilder().setSuccess(true).setMessage("Token deleted").build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Security: export and import
  // ------------------------------------------------------------------------------------

  @Override
  public void exportSecurity(final ExportSecurityRequest req, final StreamObserver<ExportSecurityResponse> resp) {
    respond(resp, "exportSecurity",
        () -> securityDocumentCall("export", "ExportSecurity", req.getCredentials(), "", () -> {
          final JSONObject document = controlPlane.exportSecurity();
          return new Audited<>(ExportSecurityResponse.newBuilder().setDocumentJson(document.toString()).build(),
              SecurityImportResult.describeExported(document));
        }));
  }

  @Override
  public void importSecurity(final ImportSecurityRequest req, final StreamObserver<ImportSecurityResponse> resp) {
    final String mode = req.getMode().isEmpty() ? null : req.getMode();
    respond(resp, "importSecurity", () -> securityDocumentCall("import", "ImportSecurity", req.getCredentials(),
        ", mode " + SecurityImportMode.describe(mode) + ", includeRoot " + req.getIncludeRoot(), () -> {
          final SecurityImportResult result = controlPlane.importSecurity(parseSecurityDocument(req.getDocumentJson()), mode,
              req.getIncludeRoot());
          return new Audited<>(ImportSecurityResponse.newBuilder().setUsers(result.users()).setGroups(result.groups())
              .setApiTokens(result.apiTokens()).build(),
              SecurityImportResult.describeCompleted(result.users(), result.groups(), result.apiTokens()));
        }));
  }

  /** The answer of a call on the security document, and how the log line names it. */
  private record Audited<T>(T response, String description) {
  }

  /**
   * The guards and the log line of the export and the import of the security document (issue #15716): one line for every call
   * that reaches the RPC, refused ones included, which says nothing the document or a problem with it says. The counterpart of
   * {@code AbstractSecurityDocumentHandler} on HTTP, where a follower forwards the call that it refuses here.
   */
  private <T> T securityDocumentCall(final String request, final String rpc, final DatabaseCredentials credentials,
      final String options, final Supplier<Audited<T>> body) throws StatusException {
    // What the log line says when the step that follows is the one that ends the call
    String outcome = "refused (not authenticated)";
    // The name the call claims, until the server knows whose it is
    String userName = credentials.getUsername();
    try {
      final ServerSecurityUser user = authenticate(credentials);
      userName = user.getName();
      outcome = "refused (not root)";
      requireServerAdmin(user);
      outcome = "refused (transport)";
      requireTransportSafeFor("transfer the security document", "call " + rpc);
      outcome = "refused (not leader)";
      requireLeader(rpc);

      outcome = "failed";
      final Audited<T> result = body.get();
      outcome = result.description();
      return result.response();
    } catch (final IllegalArgumentException e) {
      outcome = "refused (bad request)";
      throw e;
    } catch (final ClusterCapabilityNotReadyException e) {
      outcome = "refused (cluster not ready)";
      throw e;
    } catch (final SecurityGroupsNotMergeableException e) {
      outcome = "refused (groups in force not mergeable)";
      // HTTP's 409 (issue #16287): nothing was changed and the same request fails again, so neither the UNAVAILABLE of an
      // incomplete import, which a client sends again, nor the INVALID_ARGUMENT of a document that cannot be imported. Answered
      // here because toStatus has no arm for it and would conceal, as INTERNAL, the sentence that names the entries to correct
      throw Status.FAILED_PRECONDITION.withDescription(e.getMessage()).asException();
    } catch (final SecurityImportIncompleteException e) {
      outcome = "incomplete (applied " + e.applied() + ", unconfirmed " + e.unconfirmed() + ", not applied " + e.notApplied()
          + ")";
      // Answered here and not by toStatus, which reads the whole cause chain: a leadership lost halfway would answer a redirect
      // and lose what was applied. Named by its class, so no client takes it for a lost connection (issue #10143)
      final Metadata trailers = new Metadata();
      trailers.put(GrpcErrorMapper.EXCEPTION_CLASS_KEY, SecurityImportIncompleteException.class.getName());
      throw Status.UNAVAILABLE.withDescription(e.getMessage()).asException(trailers);
    } finally {
      final SocketAddress peer = GrpcTransportSecurityInterceptor.PEER_ADDRESS_KEY.get();
      LogManager.instance().log(this, Level.INFO, "Security %s %s: user '%s', remote address %s%s", request, outcome,
          ErrorConcealment.printable(userName), ErrorConcealment.printable(String.valueOf(peer)), options);
    }
  }

  /** Never quotes the document in a refusal, as {@link #parseDocument} does: it holds password hashes. */
  private static JSONObject parseSecurityDocument(final String json) {
    if (json.isBlank())
      throw new IllegalArgumentException("'document_json' is required: the document ExportSecurity returns");
    try {
      return new JSONObject(json);
    } catch (final JSONException e) {
      throw new IllegalArgumentException("'document_json' must be a JSON object: the document ExportSecurity returns");
    }
  }

  /**
   * Projects one stored token document onto the wire message. It names every field it copies, so a
   * field later added to the stored document - the plaintext token is already one such field on the
   * document {@code createApiToken} returns - is not carried out here by accident.
   */
  private static ApiTokenInfo toApiTokenInfo(final JSONObject token) {
    return ApiTokenInfo.newBuilder()
        .setName(token.getString("name", ""))
        .setDatabase(token.getString("database", ""))
        .setExpiresAt(token.getLong("expiresAt", 0L))
        .setCreatedAt(token.getLong("createdAt", 0L))
        .setPermissionsJson(token.getJSONObject("permissions", new JSONObject()).toString())
        .setTokenHash(token.getString("tokenHash", ""))
        .setTokenSuffix(token.getString("tokenSuffix", ""))
        .setExpired(token.getBoolean("expired", false))
        .build();
  }

  /**
   * Reads a free-form JSON field of a request. An absent field is an empty document, which is what an
   * unset proto string looks like and what the HTTP body means by omitting the key; a present but
   * unparseable one is the caller's error and must not surface as an INTERNAL fault.
   */
  private static JSONObject parseDocument(final String json, final String fieldName) {
    if (json == null || json.isBlank())
      return new JSONObject();
    try {
      return new JSONObject(json);
    } catch (final JSONException e) {
      // Narrow deliberately: JSONObject(String) wraps a parse failure in exactly this type, and a
      // broader catch here would also turn a bug in this method into a 'your JSON is malformed'
      // answer, sending the caller after a document that is fine.
      throw new IllegalArgumentException("'" + fieldName + "' is not a valid JSON document: " + e.getMessage());
    }
  }

  /**
   * Refuses to write secret material back over a transport that does not protect it.
   * <p>
   * Fails closed when {@link GrpcTransportSecurityInterceptor} did not run: an absent key is not
   * "unknown, carry on" but "nothing vouched for this connection". That way removing the interceptor
   * stops tokens being minted rather than stopping them being protected.
   */
  static void requireTransportSafeForSecrets() throws StatusException {
    requireTransportSafeFor("return API token material", "issue the token");
  }

  /** {@link #requireTransportSafeForSecrets()} for other secrets: {@code refused} and {@code retry} word the refusal. */
  private static void requireTransportSafeFor(final String refused, final String retry) throws StatusException {
    // Names the trusted-proxy setting because an operator behind a TLS-terminating proxy is reading this
    // message to find out why the mint is refused, and the proxy is the one thing they cannot fix by
    // reconnecting (issue #7821). The forwarded hint is there because a proto-less element refuses the mint even
    // when x-forwarded-proto reports https (issue #7822), which is not what an operator would guess.
    if (!Boolean.TRUE.equals(GrpcTransportSecurityInterceptor.SECRET_SAFE_TRANSPORT_KEY.get()))
      throw Status.FAILED_PRECONDITION.withDescription(
              "Refusing to " + refused + " over an unprotected transport. Enable gRPC TLS "
                  + "(arcadedb.grpc.tls.enabled), " + retry + " from a client on the loopback interface, or list "
                  + "the reverse proxy that terminates TLS in front of this server in "
                  + GlobalConfiguration.SERVER_API_TOKEN_TRUSTED_PROXIES.getKey()
                  + " and have it send the x-forwarded-proto or forwarded (RFC 7239) metadata. If the call carries "
                  + "forwarded metadata, every element of it must include proto=https.")
          .asException();
  }

  // ------------------------------------------------------------------------------------
  // Database lifecycle beyond create/drop
  // ------------------------------------------------------------------------------------

  @Override
  public void openDatabase(final OpenDatabaseRequest req, final StreamObserver<OpenDatabaseResponse> resp) {
    respond(resp, "openDatabase", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.openDatabase(req.getName());
      return OpenDatabaseResponse.newBuilder().build();
    });
  }

  @Override
  public void closeDatabase(final CloseDatabaseRequest req, final StreamObserver<CloseDatabaseResponse> resp) {
    respond(resp, "closeDatabase", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.closeDatabase(req.getName());
      return CloseDatabaseResponse.newBuilder().build();
    });
  }

  @Override
  public void alignDatabase(final AlignDatabaseRequest req, final StreamObserver<AlignDatabaseResponse> resp) {
    respond(resp, "alignDatabase", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.alignDatabase(req.getName());
      return AlignDatabaseResponse.newBuilder().build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Settings
  // ------------------------------------------------------------------------------------

  @Override
  public void setServerSetting(final SetServerSettingRequest req, final StreamObserver<SetServerSettingResponse> resp) {
    respond(resp, "setServerSetting", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.setServerSetting(req.getKey(), req.getValue());
      return SetServerSettingResponse.newBuilder().build();
    });
  }

  @Override
  public void setDatabaseSetting(final SetDatabaseSettingRequest req, final StreamObserver<SetDatabaseSettingResponse> resp) {
    respond(resp, "setDatabaseSetting", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.setDatabaseSetting(req.getDatabase(), req.getKey(), req.getValue());
      return SetDatabaseSettingResponse.newBuilder().build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Backup
  // ------------------------------------------------------------------------------------

  @Override
  public void getBackupConfig(final GetBackupConfigRequest req, final StreamObserver<GetBackupConfigResponse> resp) {
    respond(resp, "getBackupConfig", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      final JSONObject config = controlPlane.getBackupConfig();
      final Object configDocument = config.get("config");

      return GetBackupConfigResponse.newBuilder()
          .setEnabled(config.getBoolean("enabled", false))
          .setConfigJson(configDocument instanceof JSONObject document ? document.toString() : "")
          .setMessage(config.getString("message", ""))
          .build();
    });
  }

  @Override
  public void setBackupConfig(final SetBackupConfigRequest req, final StreamObserver<SetBackupConfigResponse> resp) {
    respond(resp, "setBackupConfig", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      if (req.getConfigJson().isBlank())
        throw new IllegalArgumentException("Missing 'config_json' in request");

      controlPlane.setBackupConfig(new JSONObject(req.getConfigJson()));
      return SetBackupConfigResponse.newBuilder().build();
    });
  }

  @Override
  public void listBackups(final ListBackupsRequest req, final StreamObserver<ListBackupsResponse> resp) {
    respond(resp, "listBackups", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      // The leader's backup directory is the one RestoreBackup reads (issue #12417)
      requireLeader("ListBackups");

      final JSONObject result = controlPlane.listBackups(req.getDatabase());
      final ListBackupsResponse.Builder builder = ListBackupsResponse.newBuilder()
          .setDatabase(result.getString("database", req.getDatabase()))
          .setTotalSize(result.getLong("totalSize", 0L))
          .setTotalCount(result.getLong("totalCount", 0L));

      final JSONArray backups = result.getJSONArray("backups");
      for (int i = 0; i < backups.length(); i++) {
        final JSONObject backup = backups.getJSONObject(i);
        final Object timestamp = backup.get("timestamp");
        builder.addBackups(BackupInfo.newBuilder()
            .setFileName(backup.getString("fileName", ""))
            .setSizeBytes(backup.getLong("size", 0L))
            .setLastModifiedMs(backup.getLong("lastModified", 0L))
            .setTimestamp(timestamp instanceof String isoTimestamp ? isoTimestamp : "")
            .build());
      }
      return builder.build();
    });
  }

  @Override
  public void triggerBackup(final TriggerBackupRequest req, final StreamObserver<TriggerBackupResponse> resp) {
    respond(resp, "triggerBackup", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      // The leader's backup directory is the one RestoreBackup reads (issue #12417)
      requireLeader("TriggerBackup");

      final JSONObject result = controlPlane.triggerBackup(req.getDatabase());
      return TriggerBackupResponse.newBuilder().setBackupFile(result.getString("backupFile", "")).build();
    });
  }

  @Override
  public void deleteBackup(final DeleteBackupRequest req, final StreamObserver<DeleteBackupResponse> resp) {
    respond(resp, "deleteBackup", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));
      // The leader's backup directory is the one RestoreBackup reads (issue #12417)
      requireLeader("DeleteBackup");

      controlPlane.deleteBackup(req.getDatabase(), req.getFileName());
      return DeleteBackupResponse.newBuilder().build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Query profiler
  // ------------------------------------------------------------------------------------

  @Override
  public void profilerStart(final ProfilerStartRequest req, final StreamObserver<ProfilerStateResponse> resp) {
    respond(resp, "profilerStart", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      // The effective timeout, not the requested one: a non-positive request gets the server default and a
      // start against an already-recording profiler keeps the live recording's bound, so echoing the request
      // would tell the client a time its recording does not end at (issue #7394).
      final JSONObject state = controlPlane.profilerStart(req.getTimeoutSeconds());
      return ProfilerStateResponse.newBuilder()
          .setRecording(state.getBoolean("recording", true))
          .setTimeoutSeconds(state.getInt("timeoutSeconds", 0))
          .build();
    });
  }

  @Override
  public void profilerStop(final ProfilerStopRequest req, final StreamObserver<ProfilerDocumentResponse> resp) {
    respond(resp, "profilerStop", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      return ProfilerDocumentResponse.newBuilder().setResultsJson(controlPlane.profilerStop().toString()).build();
    });
  }

  @Override
  public void profilerReset(final ProfilerResetRequest req, final StreamObserver<ProfilerStateResponse> resp) {
    respond(resp, "profilerReset", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.profilerReset();
      return ProfilerStateResponse.newBuilder().setRecording(false).build();
    });
  }

  @Override
  public void profilerResults(final ProfilerResultsRequest req, final StreamObserver<ProfilerDocumentResponse> resp) {
    respond(resp, "profilerResults", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      return ProfilerDocumentResponse.newBuilder().setResultsJson(controlPlane.profilerResults().toString()).build();
    });
  }

  @Override
  public void profilerList(final ProfilerListRequest req, final StreamObserver<ProfilerListResponse> resp) {
    respond(resp, "profilerList", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      final ProfilerListResponse.Builder builder = ProfilerListResponse.newBuilder();
      final JSONArray runs = controlPlane.profilerList();
      for (int i = 0; i < runs.length(); i++) {
        final JSONObject run = runs.getJSONObject(i);
        builder.addRuns(ProfilerRunInfo.newBuilder()
            .setFileName(run.getString("fileName", ""))
            .setSizeBytes(run.getLong("size", 0L))
            .setLastModifiedMs(run.getLong("lastModified", 0L))
            .build());
      }
      return builder.build();
    });
  }

  @Override
  public void profilerLoad(final ProfilerLoadRequest req, final StreamObserver<ProfilerDocumentResponse> resp) {
    respond(resp, "profilerLoad", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      return ProfilerDocumentResponse.newBuilder()
          .setResultsJson(controlPlane.profilerLoad(req.getFileName()).toString()).build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Restore and import
  // ------------------------------------------------------------------------------------

  /**
   * Restores a backup archive this server produced into a database, reporting progress as it goes
   * (issue #7308). The gRPC counterpart of {@code restore backup <db> <file> as <target>} over HTTP,
   * which streams the same progress as Server-Sent Events.
   * <p>
   * Server-streaming rather than unary because a restore takes as long as it takes: a unary call
   * would hold the connection open for its whole duration with nothing to show, and a client could
   * not tell a slow restore from a hung one.
   */
  @Override
  public void restoreBackup(final RestoreBackupRequest req, final StreamObserver<RestoreProgress> resp) {
    GrpcProgressStream.stream(resp, ArcadeDbGrpcAdminService::restoreLine, null,
        report -> RestoreProgress.newBuilder().setCompleted(true)
            .setMessage(req.getTargetDatabase() + " restored successfully").build(),
        listener -> {
          requireServerAdmin(authenticate(req.getCredentials()));
          requireLeader("RestoreBackup");

          controlPlane.restoreBackup(req.getDatabase(), req.getFileName(), req.getTargetDatabase(), req.getOverwrite(),
              listener);
          return null;
        },
        e -> toStatus("restoreBackup", e));
  }

  /**
   * Creates a database by restoring the archive at a URL into it, reporting progress as it goes.
   * The gRPC counterpart of {@code restore database <name> <url>}.
   * <p>
   * The URL is the caller's, so it goes through the same SSRF and local-file guard the HTTP command
   * applies - {@code ServerControlPlane.validateClientRestoreImportUrl}, which this transport reaches
   * through the shared implementation rather than by repeating the check here.
   */
  @Override
  public void restoreDatabase(final RestoreDatabaseRequest req, final StreamObserver<RestoreProgress> resp) {
    GrpcProgressStream.stream(resp, ArcadeDbGrpcAdminService::restoreLine, null,
        report -> RestoreProgress.newBuilder().setCompleted(true)
            .setMessage(req.getDatabase() + " restored successfully").build(),
        listener -> {
          requireServerAdmin(authenticate(req.getCredentials()));
          requireLeader("RestoreDatabase");

          controlPlane.restoreDatabase(req.getDatabase(), req.getUrl(), listener);
          return null;
        },
        e -> toStatus("restoreDatabase", e));
  }

  /**
   * Creates a database and imports a source URL into it in one step, reporting the importer's log
   * lines and its running counters. The gRPC counterpart of {@code import database <name> <url>}.
   */
  @Override
  public void importDatabase(final ImportDatabaseRequest req, final StreamObserver<ImportProgress> resp) {
    GrpcProgressStream.stream(resp,
        message -> ImportProgress.newBuilder().setMessage(message).build(),
        (parsed, vertices, edges) -> ImportProgress.newBuilder().setParsed(parsed).setVertices(vertices)
            .setEdges(edges).build(),
        report -> {
          final ImportProgress.Builder completed = ImportProgress.newBuilder().setCompleted(true)
              .setMessage(req.getDatabase() + " imported successfully");
          // The importer's own report, verbatim: its keys are the importer's and change with it, so
          // they travel as JSON rather than as proto fields that would have to be revised in step.
          if (report instanceof JSONObject document)
            completed.setResultJson(document.toString());
          return completed.build();
        },
        listener -> {
          requireServerAdmin(authenticate(req.getCredentials()));
          requireLeader("ImportDatabase");

          return controlPlane.importDatabase(req.getDatabase(), req.getUrl(), listener);
        },
        e -> toStatus("importDatabase", e));
  }

  private static RestoreProgress restoreLine(final String message) {
    return RestoreProgress.newBuilder().setMessage(message).build();
  }

  // ------------------------------------------------------------------------------------
  // Server lifecycle and cluster
  // ------------------------------------------------------------------------------------

  @Override
  public void getServerEvents(final GetServerEventsRequest req, final StreamObserver<GetServerEventsResponse> resp) {
    respond(resp, "getServerEvents", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      final JSONObject result = controlPlane.getServerEvents(req.getFileName());
      final GetServerEventsResponse.Builder builder = GetServerEventsResponse.newBuilder()
          .setEventsJson(result.getJSONArray("events").toString());

      final JSONArray files = result.getJSONArray("files");
      for (int i = 0; i < files.length(); i++)
        builder.addFiles(files.getString(i));

      return builder.build();
    });
  }

  /**
   * Stops this server, or the named HA peer. The local branch is asynchronous - the shared
   * implementation schedules the stop a second out - so the response is written before the JVM exits
   * rather than the call failing with the connection.
   */
  @Override
  public void shutdown(final ShutdownRequest req, final StreamObserver<ShutdownResponse> resp) {
    respond(resp, "shutdown", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.shutdownServer(req.getServerName());
      return ShutdownResponse.newBuilder().build();
    });
  }

  @Override
  public void disconnectCluster(final DisconnectClusterRequest req, final StreamObserver<DisconnectClusterResponse> resp) {
    respond(resp, "disconnectCluster", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      controlPlane.disconnectCluster();
      return DisconnectClusterResponse.newBuilder().build();
    });
  }

  /**
   * The other half of the cluster pair (issue #7400), and the last verb of
   * {@code PostServerCommandHandler}'s dispatch chain that had no RPC.
   * <p>
   * A thin adapter over the same {@code ServerControlPlane.connectCluster} the HTTP {@code connect
   * cluster} verb calls, so the two transports cannot drift on what the verb does. Issue #7401 made
   * that shared method join the named server to the cluster; the refusals it can still raise reach the
   * caller as {@code FAILED_PRECONDITION} (HA not enabled, or an HA implementation with no runtime
   * membership - the {@code OperationNotAvailableException} arm of {@link #toStatusException}) or as
   * {@code INVALID_ARGUMENT} (a blank or malformed address - the {@code IllegalArgumentException} arm),
   * which are the same two answers the HTTP caller gets as 500 and 400 from the same method.
   * <p>
   * The address is passed through unvalidated <em>here</em> because the shared method validates it for
   * both transports; a gate of this handler's own would be the drift this pair exists to prevent.
   * Root-only, as {@code checkRootUser} makes the HTTP verb, and not leader-routed, because
   * {@code PostServerCommandHandler} does not forward either half of the pair to the leader and the
   * Raft client underneath the membership change reaches the leader itself.
   */
  @Override
  public void connectCluster(final ConnectClusterRequest req, final StreamObserver<ConnectClusterResponse> resp) {
    respond(resp, "connectCluster", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      final ServerControlPlane.ConnectClusterResult result = controlPlane.connectCluster(req.getServerAddress());
      // The join succeeded and part of the follow-up did not: UNAVAILABLE, which is this transport's 503 and
      // the status the HTTP add-peer route has answered the identical condition since issue #7521 (issue
      // #7532, absorbing #7550). Before this the RPC answered OK and the failure existed only as a SEVERE log
      // line, so an operator joining a peer over gRPC had nothing to branch on while one joining it over
      // POST /api/v1/cluster/peer got a hard failure. Re-issuing the RPC is idempotent on the membership
      // change and reissues the seed, which is what makes UNAVAILABLE the honest status rather than a
      // decorative one. Raised as a StatusException here rather than out of the control plane, which must keep
      // returning normally so the join stands: respond() catches it and toStatus() passes a StatusException
      // through unchanged, so this is the transport choosing the status for a result it was handed.
      if (result.hasFailedSeeds())
        throw seedFailureStatus(result);
      return ConnectClusterResponse.newBuilder().build();
    });
  }

  /**
   * The answer to a join that succeeded with a security document left unseeded: {@code UNAVAILABLE}, named as a
   * {@link NeedRetryException} in the class-name trailer (issue #10143). Without the trailer the status is
   * indistinguishable from a lost connection, which the client reads on a write as "may already have been applied, do not
   * retry" - the opposite of this answer, whose fix is to re-run the idempotent call.
   */
  // @VisibleForTesting
  static StatusException seedFailureStatus(final ServerControlPlane.ConnectClusterResult result) {
    final Metadata trailers = new Metadata();
    trailers.put(GrpcErrorMapper.EXCEPTION_CLASS_KEY, NeedRetryException.class.getName());
    return Status.UNAVAILABLE.withDescription(result.errorMessage() + " " + result.detailMessage()).asException(trailers);
  }

  /**
   * The operator's override of issue #9449, the twin of {@code POST /api/v1/cluster/accept-diverged/{database}}. A thin
   * adapter over {@code HAServerPlugin.acceptDivergedDatabase}, the method the HTTP route calls too, so the two transports
   * cannot drift on what the override does. Root-only, as {@code checkRootUser} makes the HTTP route, and not
   * leader-routed: the quarantine is this node's own. The refusals map through {@link #toStatus}: nothing standing is
   * {@code NOT_FOUND}, a node a peer could resync (or one running without HA) is {@code FAILED_PRECONDITION}, a malformed
   * name is {@code INVALID_ARGUMENT}.
   */
  @Override
  public void acceptDivergedDatabase(final AcceptDivergedDatabaseRequest req,
      final StreamObserver<AcceptDivergedDatabaseResponse> resp) {
    respond(resp, "acceptDivergedDatabase", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());
      requireServerAdmin(user);

      final HAServerPlugin ha = ha();
      if (ha == null)
        throw new ServerControlPlane.OperationNotAvailableException(
            "ArcadeDB is not running with High Availability module enabled: there is no quarantine to lift");

      final JSONObject result = ha.acceptDivergedDatabase(req.getDatabase(), "user '" + user.getName() + "' (over gRPC)");
      return AcceptDivergedDatabaseResponse.newBuilder()
          .setDatabase(result.getString("database", req.getDatabase()))
          .setLocalServer(result.getString("localServer", ""))
          .setAppliedIndex(result.getLong("appliedIndex", -1L))
          .setDivergenceCause(result.getString("divergenceCause", ""))
          .setReadFloor(result.getLong("readFloor", -1L))
          .build();
    });
  }

  /**
   * The operator's override of issue #9498, the twin of {@code POST /api/v1/cluster/accept-stale-snapshot}. A thin adapter
   * over {@code HAServerPlugin.acceptStaleSnapshot}, the method the HTTP route calls too. Root-only and not leader-routed:
   * the floor is this node's own. No floor standing is {@code NOT_FOUND}; a node a peer could resync, one running a
   * download, or one running without HA is {@code FAILED_PRECONDITION}.
   */
  @Override
  public void acceptStaleSnapshot(final AcceptStaleSnapshotRequest req,
      final StreamObserver<AcceptStaleSnapshotResponse> resp) {
    respond(resp, "acceptStaleSnapshot", () -> {
      final ServerSecurityUser user = authenticate(req.getCredentials());
      requireServerAdmin(user);

      final HAServerPlugin ha = ha();
      if (ha == null)
        throw new ServerControlPlane.OperationNotAvailableException(
            "ArcadeDB is not running with High Availability module enabled: there is no read floor to lift");

      final JSONObject result = ha.acceptStaleSnapshot("user '" + user.getName() + "' (over gRPC)");
      return AcceptStaleSnapshotResponse.newBuilder()
          .setLocalServer(result.getString("localServer", ""))
          .setReadFloor(result.getLong("readFloor", -1L))
          .setSnapshotIndex(result.getLong("snapshotIndex", -1L))
          .setAppliedIndex(result.getLong("appliedIndex", -1L))
          .build();
    });
  }

  /**
   * The server's open HTTP authentication sessions, the RPC equivalent of {@code GET /api/v1/sessions}
   * (issue #7310), root-only as {@code GetSessionsHandler}'s {@code checkRootUser} makes it.
   * <p>
   * This is not a session API. gRPC has no session of its own - every admin RPC authenticates from the
   * credentials on the request body - so there is no {@code Login}/{@code Logout} to go with it. What it
   * is, is an administrative read of server state like any other, and without it an operator driving the
   * server over gRPC alone cannot see who is logged in over HTTP.
   * <p>
   * The token is returned because {@code GET /api/v1/sessions} returns it, to the same root principal.
   * Redacting it here alone would make the two administrative views disagree while leaving the HTTP
   * disclosure exactly as it was.
   */
  @Override
  public void listSessions(final ListSessionsRequest req, final StreamObserver<ListSessionsResponse> resp) {
    respond(resp, "listSessions", () -> {
      requireServerAdmin(authenticate(req.getCredentials()));

      // Empty on a server running without the HTTP listener: no HTTP listener, no HTTP sessions.
      final List<HttpAuthSession> sessions = controlPlane.listHttpSessions();

      final ListSessionsResponse.Builder builder = ListSessionsResponse.newBuilder();
      for (final HttpAuthSession session : sessions)
        builder.addSessions(toSessionInfo(session));
      return builder.setCount(sessions.size()).build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Probes
  // ------------------------------------------------------------------------------------

  /**
   * Liveness. Unauthenticated, like {@code GET /api/v1/health}: {@link GrpcAuthInterceptor} exempts
   * this method from the admin authentication choke point so an orchestrator can probe the node
   * without credentials. It answers the same way whatever the server's status is - reaching here
   * proves the process is live, and a node still warming up must not be killed.
   */
  @Override
  public void health(final HealthRequest req, final StreamObserver<HealthResponse> resp) {
    respond(resp, "health", () -> HealthResponse.newBuilder().setOk(controlPlane.isLive()).build());
  }

  /**
   * Readiness. Unauthenticated for the same reason as {@link #health}. Unlike the HTTP probe, which
   * answers 503, this returns {@code ready=false} with the reason rather than an error status: a
   * not-ready node is a successful answer to "are you ready", and a gRPC health checker reads the
   * payload.
   */
  @Override
  public void ready(final ReadyRequest req, final StreamObserver<ReadyResponse> resp) {
    respond(resp, "ready", () -> {
      final String reason = controlPlane.notReadyReason();
      return ReadyResponse.newBuilder().setReady(reason == null).setReason(reason == null ? "" : reason).build();
    });
  }

  // ------------------------------------------------------------------------------------
  // Helpers
  // ------------------------------------------------------------------------------------

  /**
   * One progress entry as the wire message, field for field the document {@code OperationProgress.toJSON()}
   * emits over HTTP.
   * <p>
   * Each volatile is read ONCE, and {@code percentage} is computed from the values already read rather than
   * through {@code getPercentage()}, which would re-read {@code done} and {@code total}: that is what keeps
   * the three mutually consistent inside one message, the same rule {@code toJSON()} follows. The snapshot
   * stays weakly consistent across fields - the producer takes no lock - which is the documented contract
   * and harmless for a progress display.
   */
  private static OperationProgressInfo toProgressInfo(final OperationProgress operation) {
    final long done = operation.getDone();
    final long total = operation.getTotal();
    final long startedOn = operation.getStartedOn();

    return OperationProgressInfo.newBuilder()
        .setId(operation.getId())
        .setDatabase(nullToEmpty(operation.getDatabaseName()))
        .setOperation(nullToEmpty(operation.getOperation()))
        .setStepName(nullToEmpty(operation.getStepName()))
        .setStepIndex(operation.getStepIndex())
        .setTotalSteps(operation.getTotalSteps())
        .setDone(done)
        .setTotal(total)
        .setPercentage(total <= 0 ? -1 : (int) Math.min(100L, done * 100L / total))
        .setStartedOn(startedOn)
        .setElapsedMs(System.currentTimeMillis() - startedOn)
        .build();
  }

  /**
   * One session as the wire message, field for field the document {@code GetSessionsHandler} emits.
   * {@code sourceIp}, {@code userAgent}, {@code country} and {@code city} are null on a session logged in
   * without those client headers, and proto3 has no null, so they travel as empty strings.
   */
  private static SessionInfo toSessionInfo(final HttpAuthSession session) {
    return SessionInfo.newBuilder()
        .setToken(nullToEmpty(session.getToken()))
        .setUser(session.getUser() == null ? "" : nullToEmpty(session.getUser().getName()))
        .setCreatedAt(session.getCreatedAt())
        .setLastUpdate(session.getLastUpdate())
        .setElapsedMs(session.elapsedFromLastUpdate())
        .setSourceIp(nullToEmpty(session.getSourceIp()))
        .setUserAgent(nullToEmpty(session.getUserAgent()))
        .setCountry(nullToEmpty(session.getCountry()))
        .setCity(nullToEmpty(session.getCity()))
        .build();
  }

  /** proto3 string fields reject null; an absent value is the empty string on this wire. */
  private static String nullToEmpty(final String value) {
    return value == null ? "" : value;
  }

  /**
   * Every unary handler of this service goes through here so the call is terminated exactly once (issue #7035):
   * the same {@code responded} guard {@link ArcadeDbGrpcService} carries inline, applied by {@link GrpcUnaryCall}.
   * {@code operation} prefixes the description of an unexpected failure, as the inline catch blocks used to.
   */
  private <T> void respond(final StreamObserver<T> resp, final String operation, final GrpcUnaryCall.Body<T> body) {
    GrpcUnaryCall.respond(resp, body, e -> toStatus(operation, e));
  }

  /**
   * Maps a handler failure to the status the client receives. A {@link StatusException} raised by the body (the
   * NOT_FOUND of {@code getDatabaseInfo}) is sent as it is. Every classified failure is looked for along the whole cause
   * chain, never with an {@code instanceof} on the head frame: the engine and the control plane wrap what they raise (a
   * commit failure, a listener, the reflective backup call), and a wrapper must not change the answer (issue #10158). The
   * sentence sent is the one of the refusal that was found, not the wrapper's.
   * <p>
   * Package-private rather than private so the arms that answer a REFUSAL - where the status is the whole
   * contract with the client, not a detail of it - can be pinned without standing up a gRPC server.
   */
  // @VisibleForTesting
  StatusException toStatus(final String operation, final Exception e) {
    if (e instanceof StatusException se)
      return se;
    // Two verdicts the shared mapper owns, because they need trailers this ladder does not build. A leader-only operation
    // refused on a follower is routed there so the answer carries the LeaderRedirectProtocol trailers (issue #6183) and a
    // client can redirect itself, rather than reading prose: gRPC has no equivalent of the HTTP handler's
    // forwardToLeaderIfReplica, which proxies the request body to the leader, so naming the leader is how this transport
    // reproduces that gate. Found along the cause chain, as the mapper does: the engine wraps what it raises (issue
    // #10089). And a statement stopped on request is CANCELLED and named as a QueryTerminatedException whatever else the
    // chain carries (issue #9689): decided before the table, whose NeedRetryException arm would otherwise answer the
    // conflict its rollback ran into as a retryable UNAVAILABLE. A database named by the operation that is no database, or that the
    // server holds (a restore, a 'close database', a drop in progress), is answered as the data plane answers it, NOT_FOUND or
    // UNAVAILABLE named by its class (issue #10795): no arm of the table knows either, and the catch-all answered both INTERNAL, a
    // server fault, for an 'open database' or a backup of a mistyped name
    final ErrorCategory category = ErrorCategory.of(e);
    if (ServerIsNotTheLeaderException.refusalIn(e) != null || category == ErrorCategory.TERMINATED
        || category == ErrorCategory.DATABASE_NOT_FOUND || category == ErrorCategory.UNAVAILABLE)
      return answeredByCategory(operation, e);

    final StatusException refused = answeredByAnArm(operation, e);
    if (refused != null)
      return refused;

    // No arm names it, and ErrorCategory - the one authority over the engine's exception hierarchy - says it is not a server
    // fault: a duplicated key, a missing type, a refused value, an arithmetic error, a timeout, raised by what the operation
    // ran on the caller's data (an import or a restore wraps whatever the importer raises). The data plane answers each of
    // them a status the caller can act on, and this is the same answer, built by the same mapper: the status of the
    // category, the class-name trailer the client rebuilds the type from (without it an ALREADY_EXISTS would read as a taken
    // user, token or database name, and a NOT_FOUND as a missing record), and the mapper's own concealment of ENGINE text,
    // which these messages are. The table above used to be the whole classification, so every category it did not name
    // answered INTERNAL here, was logged as a server fault and lost its sentence in production mode, one exception type at a
    // time (issues #12464, #12550)
    if (category != ErrorCategory.SERVER)
      return answeredByCategory(operation, e);

    // THE CATCH-ALL: AN UNEXPECTED FAULT, WHOSE MESSAGE IS FREE-FORM ENGINE TEXT AND CAN CARRY FILE PATHS, SCHEMA
    // NAMES AND INTERNALS. THAT IS PRECISELY WHAT PRODUCTION MODE CONCEALS IN THE HTTP BODY'S 'detail' FIELD, AND
    // THIS SURFACE USED TO EMIT IT WHATEVER THE MODE SAID (ISSUE #7472). THE ARMS ABOVE ARE NOT CONCEALED: EACH IS
    // AN ARCADEDB-AUTHORED, BOUNDED SENTENCE FOR ONE CLASSIFIED OUTCOME - THE GRPC ANALOGUE OF THE HTTP BODY'S
    // 'error' FIELD, WHICH PRODUCTION MODE KEEPS BECAUSE IT IS WHAT MAKES THE REFUSAL ACTIONABLE.
    // DatabaseOperationInProgressException IS NAMED ON BOTH SIDES AND IS NOT A CONTRADICTION: HERE THE CALLER GAVE
    // THE DATABASE NAME IT IS BEING TOLD ABOUT, SO THE MESSAGE RETURNS ITS OWN INPUT; REACHING GrpcErrorMapper IT
    // ARRIVES FROM AN ARBITRARY DEPTH - A SQL 'BACKUP DATABASE' INSIDE ExecuteCommand - WHERE IT DOES NOT.
    // GrpcErrorMapper CONCEALS ITS CLASSIFIED BRANCHES TOO, AND THAT DIFFERENCE IS DELIBERATE: THE EXCEPTIONS IT
    // MAPS CARRY ENGINE TEXT (A DuplicatedKeyException EMBEDS THE OFFENDING KEY VALUE), WHILE THESE ARMS CARRY
    // SENTENCES THIS SERVER WROTE ABOUT THE REQUEST. SEE ITS JAVADOC BEFORE MAKING THE TWO MATCH
    // THROUGH THE SHARED HELPER, WHICH LOGS WHAT IT CONCEALS. BUILDING THE DESCRIPTION HERE MEANT THIS ARM - THE
    // TERMINAL PATH FOR EVERY ADMIN RPC - CONCEALED THE FAILURE FROM THE CLIENT AND WROTE NOTHING ANYWHERE, WHICH
    // IS WORSE THAN NOT CONCEALING: NOBODY HAD THE DETAIL AT ALL. NOTHING ELSE ON THIS PATH LOGS IT EITHER -
    // GrpcUnaryCall.respond ONLY LOGS THE CLIENT-CANCEL RACE, AND THE LOGGING INTERCEPTOR SEES THE MAPPED STATUS
    // RATHER THAN THE CAUSE (PR #7755 REVIEW)
    return Status.INTERNAL
        .withDescription(GrpcErrorMapper.concealableDescription(this, operation, e, concealErrors()))
        .asException();
  }

  /**
   * The answer the data plane gives {@code e}: status, trailers and description built by {@link GrpcErrorMapper} from the
   * {@link ErrorCategory} of the whole chain, concealed as the mapper conceals it.
   */
  private StatusException answeredByCategory(final String operation, final Exception e) {
    final StatusRuntimeException mapped = GrpcErrorMapper.toStatusRuntimeException(e, operation, ha(), concealErrors());
    return new StatusException(mapped.getStatus(), mapped.getTrailers());
  }

  /**
   * The answer of the first frame of {@code e}'s cause chain an arm of {@link #REFUSAL_ARMS} classifies, or {@code null}
   * when the table has no answer and {@link ErrorCategory} is to give it.
   * <p>
   * The chain is walked one frame at a time from the head, and the FIRST frame an arm classifies decides. So a wrapper - a
   * frame no arm classifies, put on by the engine or the control plane - never changes the answer (issue #10158), and a
   * failure raised as itself keeps the answer it always had whatever its cause carries, as the HTTP control plane answers a
   * typed exception: a "Cannot create database" IllegalArgumentException stays INVALID_ARGUMENT even when its cause is a
   * QuorumNotReachedException. A broad type found under a wrapper carries text nobody here wrote, which production mode
   * conceals like the catch-all's, while the status still says what the client is to do.
   * <p>
   * A frame a broad arm matches by inheritance alone, which the engine classifies apart from the arm's type, ends the walk
   * with no answer ({@link RefusalArm#leavesToCategory}): it is that frame's verdict, so nothing below it is asked either.
   */
  private StatusException answeredByAnArm(final String operation, final Exception e) {
    Throwable frame = e;
    for (int depth = 0; frame != null && depth < CauseChain.MAX_DEPTH; frame = frame.getCause(), depth++)
      for (final RefusalArm arm : REFUSAL_ARMS)
        if (arm.type().isInstance(frame)) {
          if (arm.leavesToCategory(frame))
            return null;
          final boolean conceal = arm.broad() && depth > 0 && concealErrors();
          return Status.fromCode(arm.code())
              .withDescription(conceal ? GrpcErrorMapper.concealableDescription(this, operation, frame, conceal) : frame.getMessage())
              .asException(arm.trailersFor(frame));
        }
    return null;
  }

  /**
   * Whether this server conceals the free-form part of an error from the client - see
   * {@code ArcadeDBServer.isProductionMode()}, the ONE place the decision is made so the setting means the same
   * thing on every surface (issue #7472).
   */
  private boolean concealErrors() {
    // NO NULL CHECK: THE CONSTRUCTOR REQUIRES A SERVER. ArcadeDbGrpcService's OWN concealErrors() DOES CHECK,
    // BECAUSE THAT CLASS DELIBERATELY TOLERATES A NULL SERVER FOR EMBEDDED AND TEST CONSTRUCTION
    return server.isProductionMode();
  }

  // Defense-in-depth: GrpcAuthInterceptor already authenticates these body credentials centrally
  // before the call reaches this handler. This handler-side check is intentionally kept (do not
  // remove it assuming the interceptor covers it) so the service stays safe even if the central
  // gate is ever bypassed or reconfigured.
  private ServerSecurityUser authenticate(DatabaseCredentials creds) {

    if (creds == null)
      throw new SecurityException("Authentication required");
    final String user = creds.getUsername(); // matches your proto (not getUser())
    final String pass = creds.getPassword();

    if (user == null || user.isBlank())
      throw new SecurityException("Authentication required");

    // Validate format first
    credentialsValidator.validateCredentials(user, pass);

    // Then authenticate against server security. Fail closed: treat a null result the same as an
    // authentication failure so callers never proceed (or reach the role check) unauthenticated.
    try {
      final ServerSecurityUser authenticatedUser = server.getSecurity().authenticate(user, pass, null);
      if (authenticatedUser == null)
        throw new SecurityException("Invalid credentials");
      return authenticatedUser;
    } catch (ServerSecurityException e) {
      throw new SecurityException("Invalid credentials");
    }
  }

  /**
   * Ensures the authenticated caller holds the server-admin (root) role before running a mutating
   * admin operation such as creating or dropping a database. Authentication (via {@link #authenticate})
   * proves identity only; without this gate any valid account could create or drop any database.
   * Mirrors the HTTP {@code PostServerCommandHandler} which restricts server administration to root.
   */
  /**
   * Refuses an operation that may only run on the cluster leader when this node is a follower.
   * <p>
   * The HTTP control plane forwards these same commands to the leader: create/drop database and create/drop user
   * (the set {@code PostServerCommandHandler.execute} hands to {@code forwardToLeaderIfReplica}), and since issue
   * #8109 the group and API-token routes too. gRPC has no such proxy, so the equivalent gate is a refusal that names
   * the leader - the pattern {@code graphBatchLoad} already established on this transport (issues #6091 and #6183).
   * Without it, {@code createUserClusterWide} would reach {@code HAServerPlugin.replicateSecurityUsers} on a follower,
   * which is exactly the state the HTTP path never gets into.
   * <p>
   * The backup RPCs take the same gate for a different reason (issue #12417): a backup directory is local to its
   * node and {@code RestoreBackup} reads the leader's, so an archive triggered, listed or deleted on a follower is
   * one no restore can reach.
   * <p>
   * A server with HA inactive is always allowed: there is no leader to be, and {@code getHA()} is null.
   */
  private void requireLeader(final String rpc) {
    final HAServerPlugin ha = ha();
    if (ha != null && !ha.isLeader())
      throw new ServerIsNotTheLeaderException(rpc + " must run on the cluster leader and this server is not it",
          ha.getLeaderForRefusal(), true);
  }

  /** This server's HA plugin, or null when HA is inactive: the source of the leader address on a refusal. */
  private HAServerPlugin ha() {
    return server.getHA();
  }

  private void requireServerAdmin(final ServerSecurityUser user) {
    if (user == null || !"root".equals(user.getName()))
      throw new AdminAuthorizationException("User is not authorized to execute server administration commands");
  }

  /**
   * Raised when an authenticated caller lacks the server-admin role. Mapped to
   * {@code Status.PERMISSION_DENIED} (the caller is authenticated but not authorized), distinct from
   * the {@code UNAUTHENTICATED} used for authentication failures.
   */
  static final class AdminAuthorizationException extends RuntimeException {
    AdminAuthorizationException(final String message) {
      super(message);
    }
  }

  /**
   * Get DB names from the server.
   */
  private Collection<String> getDatabaseNames() {
    return server.getDatabaseNames();
  }

  /**
   * Creates the database across the cluster, through the same control-plane method the HTTP
   * {@code create database} command uses: on a replicated database that also submits the Raft
   * install-database entry, so the peers install it too. This RPC created the database locally only
   * until issue #7389, and the {@link #requireLeader} gate above meant the divergence it produced
   * always landed on the node the followers treat as authoritative.
   *
   * @return the created database, so the {@code graph} branch of {@link #createDatabase} initialises
   * its default types on the instance the create already resolved rather than looking it up again
   */
  private Database createDatabasePhysical(final String name) {
    return controlPlane.createDatabase(name);
  }

  /**
   * Drops the database across the cluster, through the same control-plane method the HTTP
   * {@code drop database} command uses: Raft-first on a replicated database, local otherwise. See
   * {@link #createDatabasePhysical} for why this RPC no longer touches the embedded database itself.
   */
  private void dropDatabasePhysical(final String name) {
    controlPlane.dropDatabase(name);
  }

  /**
   * Open database for read ops.
   */
  private Database openDatabase(final String name) {
    return server.getDatabaseForClient(name);
  }

  /**
   * The records of a database's types and the types whose records could not be counted (issue #10877): the total is the sum
   * over the counted ones, so a client is told it is short instead of being handed a smaller number as the database's.
   */
  private record RecordCount(long records, List<String> uncountedTypes) {
  }

  /**
   * Counts the records of every type of {@code types}, the bucket counters rather than a scan ({@code countType(name, false)}).
   * A type dropped since the snapshot is no type of the database any more and is left out; a type that is there and cannot be
   * counted - a TimeSeries type whose engine did not open, for one - is named in the answer and logged, never folded into the
   * total as zero (issue #10877).
   */
  /**
   * One snapshot of the readable types answers the classes, the kind and the census of the count, so the three cannot describe two
   * schemas. Nothing here is caught: a schema that cannot be read fails the call through respond(), which classifies it, rather than
   * answering zero classes as if the database had none (issue #10877).
   */
  private GetDatabaseInfoResponse databaseInfo(final DatabaseInternal db, final String name) {
    final Collection<? extends DocumentType> types = SecurityHelper.readableTypes(db);

    boolean graph = false;
    for (final DocumentType t : types)
      if (t instanceof VertexType) {
        graph = true;
        break;
      }

    // the indexes of the readable types; a manual index belongs to no type and is counted as it always was
    int indexes = 0;
    for (final Index index : db.getSchema().getIndexes()) {
      final String typeName = index.getTypeName();
      if (typeName == null || !db.getSchema().existsType(typeName) || SecurityHelper.isReadable(db, db.getSchema().getType(typeName)))
        ++indexes;
    }

    final RecordCount count = approximateRecordCount(db, types);

    return GetDatabaseInfoResponse.newBuilder()
        .setDatabase(name)
        .setClasses(types.size()).setIndexes(indexes).setRecords(count.records()).setType(graph ? "graph" : "document")
        .addAllUncountedTypes(count.uncountedTypes())
        .build();
  }

  private RecordCount approximateRecordCount(final Database db, final Collection<? extends DocumentType> types) {
    long total = 0L;
    List<String> uncounted = List.of();
    for (final DocumentType t : types) {
      final String typeName = t.getName();
      try {
        total += db.countType(typeName, false);
      } catch (final RuntimeException e) {
        if (!db.getSchema().existsType(typeName))
          // dropped by a concurrent DDL between the snapshot and the count
          continue;
        LogManager.instance().log(this, Level.FINE, "getDatabaseInfo: cannot count the records of type '%s' of database '%s': %s",
            null, typeName, db.getName(), e.toString());
        if (uncounted.isEmpty())
          uncounted = new ArrayList<>();
        uncounted.add(typeName);
      }
    }
    return new RecordCount(total, uncounted);
  }

  // ---------- Server info helpers using direct API calls ----------

  private String getServerVersion() {
    return Constants.getVersion();
  }

  private long getServerStartMs() {
    // ArcadeDBServer does not expose start time directly
    // Return 0 to indicate "not available"
    return 0L;
  }

  private int getHttpPort() {
    final HttpServer httpServer = server.getHttpServer();
    return httpServer != null ? httpServer.getPort() : -1;
  }

  private int getGrpcPort() {
    // Find the GrpcServerPlugin in the registered plugins
    for (final ServerPlugin plugin : server.getPlugins()) {
      if (plugin instanceof GrpcServerPlugin grpcPlugin) {
        final GrpcServerPlugin.ServerStatus status = grpcPlugin.getStatus();
        return status.standardPort;
      }
    }
    return -1;
  }

  private int getBinaryPort() {
    // ArcadeDB does not have a separate binary server plugin
    // Binary communication is part of HA (High Availability) infrastructure
    return -1;
  }
}
