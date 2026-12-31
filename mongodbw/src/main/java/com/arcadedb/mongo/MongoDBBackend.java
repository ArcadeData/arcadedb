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
package com.arcadedb.mongo;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.MongoVersion;
import de.bwaldvogel.mongo.ServerVersion;
import de.bwaldvogel.mongo.backend.AbstractMongoBackend;
import de.bwaldvogel.mongo.backend.QueryResult;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.BinData;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerError;
import de.bwaldvogel.mongo.exception.MongoServerException;
import de.bwaldvogel.mongo.wire.message.MongoMessage;
import de.bwaldvogel.mongo.wire.message.MongoQuery;
import io.netty.channel.Channel;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * The ArcadeDB side of the bundled mongo-java-server. Every call the library's Netty handler makes with a client's request
 * enters through one of the {@code MongoBackend} methods overridden here, and each of them tags the thread with the
 * {@value #MONGO_PROTOCOL} protocol for its duration (issue #10390). The tag lives here, where the module's work begins,
 * and not on one of the {@code MongoDatabase} methods the library calls next: it reaches the database wrapper through
 * several doors ({@code handleCommand}; {@code handleQuery} for an OP_QUERY; {@code drop} for a {@code dropDatabase}), and a thread
 * that reaches one of them untagged reads {@link ProtocolContext#INTERNAL}, which exempts it from the HA gate that refuses client work on a
 * database whose directory is being replaced from the leader's snapshot, and reports it as the engine's own work.
 */
public class MongoDBBackend extends AbstractMongoBackend {
  /** The protocol a MongoDB client's work is attributed to by the query metrics, the trace spans and the HA gate. */
  static final String MONGO_PROTOCOL = "mongo";

  // MongoDB error codes (see https://github.com/mongodb/mongo/blob/master/src/mongo/base/error_codes.yml)
  private static final int    AUTHENTICATION_FAILED = 18;
  private static final int    UNAUTHORIZED          = 13;
  // THE RETRYABLE CODE THE DRIVERS RETRY READS AND WRITES ON: THE CLOSEST TO "BUSY, TRY AGAIN" THE PROTOCOL HAS (ISSUE #9518)
  private static final int    EXCEEDED_TIME_LIMIT   = 262;
  private static final int    MECHANISM_UNAVAILABLE = 334;
  private static final int    NOT_IMPLEMENTED       = 238;
  private static final int    COMMAND_NOT_FOUND     = 59;

  // The only SASL mechanism ArcadeDB can support: ArcadeDB stores passwords as one-way PBKDF2 hashes, so
  // challenge-response mechanisms (SCRAM-SHA-1/256) that require the clear-text password server-side are not feasible.
  private static final String PLAIN_MECHANISM       = "PLAIN";

  // SASL PLAIN (RFC 4616) separates [authzid] NUL authcid NUL passwd with the NUL character.
  private static final String SASL_PLAIN_SEPARATOR  = "\u0000";

  private static final String ADMIN_DATABASE = "admin";

  /** What a request of a connection that has not logged in is refused for: "Command 'find' requires authentication". */
  private static final String COMMAND = "Command";

  /**
   * The lowest wire version current drivers accept: 9, MongoDB 4.4. PyMongo 4.x refuses a server below it.
   */
  static final int WIRE_VERSION = 9;

  /**
   * What the handshake advertises. The library's newest version, {@code MONGO_5_0}, reports wire version 8, so every current
   * PyMongo refused to connect (issue #11373). The version array stays the library's, only the wire version is raised.
   */
  static final MongoVersion SERVER_VERSION = new MongoVersion() {
    @Override
    public List<Integer> getVersionArray() {
      return ServerVersion.MONGO_5_0.getVersionArray();
    }

    @Override
    public int getWireVersion() {
      return WIRE_VERSION;
    }
  };

  /**
   * Answered by {@code AbstractMongoBackend.handleCommand} itself, before it resolves any database, on whatever database
   * the client names. Lower case.
   */
  private static final Set<String> NO_DATABASE_COMMANDS = Set.of("whatsmyuri", "ismaster", "buildinfo", "ping", "serverstatus");

  /**
   * The admin commands a driver or shell sends while it connects, before it authenticates: answered from constants or not
   * at all, reading no database and no cursor. Lower case.
   */
  private static final Set<String> ADMIN_HANDSHAKE_COMMANDS = Set.of("hello", "getlasterror", "endsessions",
      "connectionstatus", "hostinfo", "getcmdlineopts", "getfreemonitoringstatus", "getlog", "replsetgetstatus",
      "getparameter", "atlasversion");

  /**
   * The commands on a cursor, which {@link #handleCommandOrCursor} serves without going through the dispatch of
   * {@link MongoDBDatabaseWrapper#handleCommand}: lower case, to the name {@code mongod} gives each, which is the name of its
   * {@link MongoCommandFields} table. Their fields are checked before either is served, as the dispatch checks the fields of the
   * commands it routes (issue #13532: they were the two commands served and never checked).
   */
  private static final Map<String, String> CURSOR_COMMANDS = Map.of("getmore", "getMore", "killcursors", "killCursors");

  private final ArcadeDBServer        server;
  private final MongoDBProtocolPlugin plugin;

  // Per-connection authenticated principal. SASL authentication runs once per channel (handleSaslStart)
  // and every subsequent data command is gated on this state, so the principal survives across commands
  // on the same connection. The entry is removed on channel close (handleClose).
  private final Map<Channel, ServerSecurityUser> authenticatedUsers = new ConcurrentHashMap<>();

  public MongoDBBackend(final ArcadeDBServer server, final MongoDBProtocolPlugin plugin) {
    this.server = server;
    this.plugin = plugin;
    version(SERVER_VERSION);
  }

  @Override
  protected MongoDatabase openOrCreateDatabase(final String databaseName) throws MongoServerException {
    return new MongoDBDatabaseWrapper(databaseForClient(databaseName), plugin, this);
  }

  /** The commands on a cursor this backend serves itself: read by the census of their field tables (issue #13532). */
  static Set<String> cursorCommands() {
    return Set.copyOf(CURSOR_COMMANDS.values());
  }

  /** The wrapper that serves a database, whichever connection it was opened for. */
  MongoDBDatabaseWrapper wrapperOf(final String databaseName) {
    return resolveDatabase(databaseName) instanceof MongoDBDatabaseWrapper wrapper ? wrapper : null;
  }

  /**
   * The database a client names, resolved the way every wire protocol does (it honours the marks an operator puts on a name: a restore,
   * a {@code close database}). A database the server HAS and cannot serve now is answered with the code MongoDB gives a server in that
   * state, {@code TemporarilyUnavailable}: the library would report the bare exception as an uncoded "Unknown error", which a driver
   * reads as a server fault (issue #10553). A name that is no database is answered {@code NamespaceNotFound} (issue #10795), and for
   * the same reason: the bare exception went out uncoded too.
   */
  private ServerDatabase databaseForClient(final String databaseName) {
    try {
      return server.getDatabaseForClient(databaseName);
    } catch (final DatabaseOperationException e) {
      final ErrorCategory category = ErrorCategory.of(e);
      if (category == ErrorCategory.UNAVAILABLE)
        throw MongoDBDatabaseWrapper.wireException("Database '" + MongoWireText.clean(databaseName) + "' is not available", e);
      if (category == ErrorCategory.DATABASE_NOT_FOUND)
        throw MongoDBDatabaseWrapper.wireException("Database '" + MongoWireText.clean(databaseName) + "' does not exist", e);
      throw e;
    }
  }

  @Override
  public Document handleCommand(final Channel channel, final String databaseName, final String command, final Document query) {
    // the first request on a connection is the driver's handshake, a command: from here on its w=0 writes run (issue #11375)
    MongoUnacknowledgedWrites.install(channel);
    final String enclosing = tagAsMongo();
    try {
      return handleClientCommand(channel, databaseName, command, query);
    } finally {
      restoreProtocol(enclosing);
    }
  }

  /**
   * An OP_QUERY on a collection: the library hands it to the database's {@code handleQuery}, past every command, so it is
   * authorized here exactly as a command on that database is. Whatever the database is called: the library resolves (and
   * opens) it by name, so an {@code admin}, {@code local} or {@code $}-prefixed name is no exemption on this door.
   */
  @Override
  public QueryResult handleQuery(final MongoQuery query) {
    final String enclosing = tagAsMongo();
    try {
      final Channel channel = query.getChannel();
      MongoUnacknowledgedWrites.install(channel);
      final String databaseName = query.getDatabaseName();
      final ServerSecurityUser user = authorizeOnDatabase(channel, databaseName, "Query on", query.getFullCollectionName());
      return runAuthorized(channel, databaseName, user, true, () -> "query " + query.getFullCollectionName() + " " + query.getQuery(),
          () -> super.handleQuery(query));
    } finally {
      restoreProtocol(enclosing);
    }
  }

  /**
   * An OP_MSG: the library unwraps it into {@link #handleCommand}, which gives this tag back when it returns.
   * <p>
   * A request that fails is answered here, with the reply the library would build from the exception, and not by throwing it to the
   * library, which would report it together with the whole request document. The request is reported by its command name only
   * ({@link #logFailure}).
   */
  @Override
  public Document handleMessage(final MongoMessage message) {
    final String enclosing = tagAsMongo();
    try {
      return super.handleMessage(message);
    } catch (final RuntimeException e) {
      return failureReply(message, e);
    } finally {
      restoreProtocol(enclosing);
    }
  }

  /**
   * The reply the library builds for a request that failed ({@code $err}, {@code errmsg}, the code and its name when the error has
   * one, {@code ok} 0), so a client is answered exactly as before.
   */
  private Document failureReply(final MongoMessage message, final RuntimeException failure) {
    final MongoServerException error =
        failure instanceof MongoServerException known ? known : new MongoServerException("Unknown error: " + failure.getMessage(), failure);
    logFailure(message, error);

    final Document reply = new Document();
    reply.put("$err", error.getMessageWithoutErrorCode());
    reply.put("errmsg", error.getMessageWithoutErrorCode());
    if (error instanceof MongoServerError coded) {
      reply.put("code", coded.getCode());
      reply.putIfNotNull("codeName", coded.getCodeName());
    }
    reply.put("ok", Integer.valueOf(0));
    return reply;
  }

  /**
   * Reports a failed request by its command name and the reason, never by its document. An error with a code, and one the library
   * marks as silent, is an answer to a client (a login that fails, a command that does not exist): a FINE line without a stack
   * trace. What is not (an uncoded error is a fault of the server) is a SEVERE line with the stack trace for a client that has
   * logged in, and FINE for one that has not. The stack trace is the one of a copy whose messages are shown as the reason is.
   */
  private void logFailure(final MongoMessage message, final MongoServerException error) {
    final boolean fault = !(error instanceof MongoServerError) && error.isLogError();
    final boolean severe = fault && authenticatedUsers.containsKey(message.getChannel());
    final Level level = severe ? Level.SEVERE : Level.FINE;
    if (!LogManager.instance().isLoggable(this, level))
      return;

    final Document request = message.getDocument();
    final String command = request == null || request.isEmpty() ? "" : MongoWireText.clean(request.keySet().iterator().next());
    final String reason = MongoWireText.clean(error.getMessageWithoutErrorCode(), MongoWireText.MAX_MESSAGE_LENGTH);
    if (error instanceof MongoServerError coded)
      LogManager.instance()
          .log(this, level, "MongoDB command '%s' failed with code %d (%s): %s", null, command, coded.getCode(), coded.getCodeName(),
              reason);
    else
      LogManager.instance()
          .log(this, level, "MongoDB command '%s' failed: %s", severe ? MongoWireText.forLog(error) : null, command, reason);
  }

  /**
   * Reads no database today ({@code AbstractMongoBackend} answers with an empty list), and is tagged anyway so that a
   * library version that starts reading one here does not run untagged.
   */
  @Override
  public Collection<Document> getCurrentOperations(final MongoQuery query) {
    final String enclosing = tagAsMongo();
    try {
      return super.getCurrentOperations(query);
    } finally {
      restoreProtocol(enclosing);
    }
  }

  private Document handleClientCommand(final Channel channel, final String databaseName, final String command,
      final Document query) {
    // The checks below lower-case the name and compare it, and the library finds a command with String.equalsIgnoreCase: the two agree
    // on ASCII and only there (the dotless i U+0131 and the dotted capital U+0130 are an "i" to the library and no "i" here, the long
    // s U+017F an "s"), so a name that passed these checks as another command could still be one the library runs. No command of the
    // server has a name that is not ASCII, so such a name is refused before it is looked at by anyone.
    if (!isAscii(command))
      throw new Refusal(COMMAND_NOT_FOUND, "CommandNotFound", "no such command: '" + MongoWireText.clean(command) + "'");

    if ("saslStart".equalsIgnoreCase(command))
      return handleSaslStart(channel, databaseName, query);
    else if ("saslContinue".equalsIgnoreCase(command))
      // A single round-trip is enough for PLAIN, so a saslContinue is unexpected: treat it as a failed conversation.
      throw new Refusal(AUTHENTICATION_FAILED, "AuthenticationFailed", "Authentication conversation already completed");

    // The handshake and diagnostic commands the library answers itself, without resolving any database: let through so
    // drivers can complete the connection handshake before authenticating.
    final String normalizedCommand = command.toLowerCase(Locale.ENGLISH);
    if (NO_DATABASE_COMMANDS.contains(normalizedCommand))
      return super.handleCommand(channel, databaseName, command, query);

    // Commands that address a database read or write stored data: they require an authenticated principal that is
    // authorized for that database, and the principal is bound into the engine so per-type ACLs enforce - mirroring the
    // Postgres and BOLT transports. Every name but the virtual admin one is such a database: the library resolves (and
    // opens) "local" or "config" by name exactly like any other, so a database called that is no exemption.
    if (!isAdminDatabase(databaseName)) {
      final ServerSecurityUser user = authorizeOnDatabase(channel, databaseName, COMMAND, command);
      // a field a getMore or a killCursors would not read is refused, not ignored, as the fields of every other command are (issue
      // #13532). Refused before the request is admitted or a cursor is looked up, whichever cursor it names: one of a find, one of
      // the library, or none
      final String cursorCommand = CURSOR_COMMANDS.get(normalizedCommand);
      if (cursorCommand != null)
        MongoCommandFields.check(cursorCommand, query);
      // A getMore of the cursor of a find is admitted like the find: it reads, filters and converts the rows of its batch (a filtered
      // cursor scans the collection to find the next matches), so it is bounded by the gate, listed as a running query and stopped
      // by a terminate. A refused one leaves the cursor where it was. What is not that, a killCursors that only releases and a
      // getMore of a cursor of the library (its rows are read already), is not admitted
      final boolean admit = !"killCursors".equals(cursorCommand) && (!"getMore".equals(cursorCommand) || readsFindCursor(databaseName,
          query));
      return runAuthorized(channel, databaseName, user, admit, () -> command + " " + query, () -> handleCommandOrCursor(channel,
          databaseName, command, cursorCommand, query));
    }

    // The virtual admin database: the handshake commands stay public, anything else (listDatabases, renameCollection,
    // getMore, killCursors, dropDatabase...) touches the server's databases or another client's cursors and needs a login
    if (!ADMIN_HANDSHAKE_COMMANDS.contains(normalizedCommand)) {
      final ServerSecurityUser user = authenticated(channel, COMMAND, command);
      // answered here, where the logged-in user is known, so that its grants apply to the names
      if ("listdatabases".equals(normalizedCommand))
        return listAuthorizedDatabases(user);
      // the cursors of the admin namespace are the library's: it reads the fields it knows and would acknowledge the others
      final String cursorCommand = CURSOR_COMMANDS.get(normalizedCommand);
      if (cursorCommand != null)
        MongoCommandFields.check(cursorCommand, query);
      // these two resolve the database the library is told about, which for the admin namespace is one named "admin"
      if (("dropdatabase".equals(normalizedCommand) || "getmore".equals(normalizedCommand)) && !user.canAccessToDatabase(
          databaseName))
        throw notAuthorizedOn(user, databaseName);
      // the library resolves the source collection through the database and then drops the target when dropTarget is set, before it
      // asks the database to move the collection, which the wrapper cannot: refused here, with the collections untouched
      if ("renamecollection".equals(normalizedCommand))
        throw new Refusal(NOT_IMPLEMENTED, "NotImplemented", "renameCollection is not supported by ArcadeDB");
    }
    return super.handleCommand(channel, databaseName, command, query);
  }

  /**
   * The reply to a {@code listDatabases}: the databases the library holds open for the clients of this server that {@code user} has a
   * grant on, sorted by name, in the shape the library answers ({@code name} and {@code empty} of each, which a database never is
   * here, as {@link MongoDBDatabaseWrapper#isEmpty} answers). The grants apply to the names as they do to the list of the HTTP, Bolt
   * and gRPC protocols. No wrapper is built to answer.
   */
  private Document listAuthorizedDatabases(final ServerSecurityUser user) {
    final List<String> names = new ArrayList<>();
    for (final String name : listDatabaseNames())
      if (user.canAccessToDatabase(name))
        names.add(name);
    Collections.sort(names);

    final List<Document> databases = new ArrayList<>(names.size());
    for (final String name : names) {
      final Document database = new Document("name", name);
      database.put("empty", Boolean.FALSE);
      databases.add(database);
    }

    final Document reply = new Document();
    reply.put("databases", databases);
    Utils.markOkay(reply);
    return reply;
  }

  /** Whether a {@code getMore} names a cursor of a {@code find} of the database: the rows of its batch are read by the request itself. */
  private boolean readsFindCursor(final String databaseName, final Document getMore) {
    return resolveDatabase(databaseName) instanceof MongoDBDatabaseWrapper wrapper && wrapper.holdsFindCursor(getMore.get("getMore"));
  }

  /**
   * A {@code getMore} or {@code killCursors} on a cursor of a {@code find} is served by the database that holds it, for the user that
   * opened it; anything else (a change stream's cursor, an unknown id) is the library's.
   *
   * @param cursorCommand the name of the command in {@link #CURSOR_COMMANDS} when it is one of them, whose fields the caller has
   *                      checked, or {@code null}
   */
  private Document handleCommandOrCursor(final Channel channel, final String databaseName, final String command,
      final String cursorCommand, final Document query) {
    if ("getMore".equals(cursorCommand)) {
      if (resolveDatabase(databaseName) instanceof MongoDBDatabaseWrapper wrapper) {
        final Document reply = wrapper.getMore(query);
        if (reply != null)
          return reply;
      }
    } else if ("killCursors".equals(cursorCommand) && query.get("cursors") instanceof List<?> ids
        && resolveDatabase(databaseName) instanceof MongoDBDatabaseWrapper wrapper) {
      final List<Object> killed = new ArrayList<>();
      final List<Object> notFound = new ArrayList<>();
      wrapper.killCursors(ids, killed, notFound);
      if (!notFound.isEmpty()) {
        // what is not a cursor of a find: the library closes its own kinds, and tells the ones it does not know
        final Document rest = new Document();
        rest.putAll(query);
        rest.put("cursors", notFound);
        final Document reply = super.handleCommand(channel, databaseName, command, rest);
        if (reply.get("cursorsKilled") instanceof List<?> libraryKilled)
          killed.addAll(libraryKilled);
        reply.put("cursorsKilled", killed);
        return reply;
      }
      final Document reply = new Document();
      reply.put("cursorsKilled", killed);
      reply.put("cursorsNotFound", notFound);
      Utils.markOkay(reply);
      return reply;
    }
    return super.handleCommand(channel, databaseName, command, query);
  }

  /**
   * The principal authenticated on {@code channel}, revalidated against the live security configuration, and authorized for
   * {@code databaseName}.
   *
   * @throws MongoServerError {@code Unauthorized} when the connection has not authenticated, when its user no longer
   *                          validates, or when the user has no grant on the database
   */
  private ServerSecurityUser authorizeOnDatabase(final Channel channel, final String databaseName, final String what,
      final String name) {
    final ServerSecurityUser user = authenticated(channel, what, name);
    if (!user.canAccessToDatabase(databaseName))
      throw notAuthorizedOn(user, databaseName);
    return user;
  }

  /**
   * The principal authenticated on {@code channel}, revalidated: a user deleted, re-passworded or stripped of a grant since
   * the SASL login must not keep the access it had when it authenticated. {@code what} and {@code name} say what the connection
   * asked for, a name the client chose: the message shows it with printable characters only.
   */
  private ServerSecurityUser authenticated(final Channel channel, final String what, final String name) {
    final ServerSecurityUser user = authenticatedUsers.get(channel);
    if (user == null)
      throw requiresAuthentication(what, name);

    try {
      final ServerSecurityUser current = server.getSecurity().revalidate(user);
      if (current != user)
        authenticatedUsers.put(channel, current);
      return current;
    } catch (final ServerSecurityException e) {
      authenticatedUsers.remove(channel);
      throw requiresAuthentication(what, name);
    }
  }

  private static MongoServerError requiresAuthentication(final String what, final String name) {
    return new Refusal(UNAUTHORIZED, "Unauthorized", what + " '" + MongoWireText.clean(name) + "' requires authentication");
  }

  private static MongoServerError notAuthorizedOn(final ServerSecurityUser user, final String databaseName) {
    return new Refusal(UNAUTHORIZED, "Unauthorized",
        "User '" + user.getName() + "' is not authorized to access database '" + MongoWireText.clean(databaseName) + "'");
  }

  /**
   * A request the server turns down, an answer to a client and not a fault of the server. Over OP_MSG it is answered as a reply
   * document; over the legacy OP_QUERY the library can only log what is thrown and close the connection, and a stack trace adds
   * nothing to that line, so it carries none.
   */
  private static final class Refusal extends MongoServerError {
    private static final long serialVersionUID = 1L;

    Refusal(final int code, final String codeName, final String message) {
      super(code, codeName, message);
    }

    @Override
    public synchronized Throwable fillInStackTrace() {
      return this;
    }
  }

  /**
   * Runs {@code work} for an authorized principal: through the query admission gate when {@code admit}, listed as a running
   * query, and with the principal bound into {@link DatabaseContext} for the target database so the engine's per-database and
   * per-type ACLs enforce, then cleared. The MongoDB backend processes each connection's requests synchronously on its Netty
   * channel thread, so the binding is confined to the current request.
   */
  private <T> T runAuthorized(final Channel channel, final String databaseName, final ServerSecurityUser user,
      final boolean admit, final Supplier<String> statement, final Supplier<T> work) {
    // The query admission gate (issue #9518), WITHOUT waiting: this runs on the Netty channel thread, which also serves the
    // other connections assigned to it, so it must never park. A request that cannot start at once is refused with a code
    // the drivers retry
    final QueryAdmissionGate.Ticket admission;
    try {
      admission = admit ? QueryAdmissionGate.getInstance().admit(0) : null;
    } catch (final QueryAdmissionException e) {
      throw new MongoServerError(EXCEEDED_TIME_LIMIT, "ExceededTimeLimit", e.getMessage());
    }

    // Listed by "list queries" / SHOW TRANSACTIONS and stopped by a terminate (issue #9689), over the same window as the
    // slot. The request is described only if somebody lists it
    final RunningQuery runningQuery = admission != null ? registerRunningQuery(channel, databaseName, statement, user) : null;
    try {
      final DatabaseInternal database = (DatabaseInternal) databaseForClient(databaseName);
      // THE WRAPPER THE LIBRARY CACHES FOR THIS NAME SERVES THE INSTANCE JUST RESOLVED, NOT ONE A RESTORE, A CLOSE + OPEN OR A
      // DROP + CREATE HAS SINCE REPLACED AND CLOSED (ISSUE #10562). THE NAME IS A DATABASE THE LINE ABOVE JUST RESOLVED, SO THIS
      // NEVER BUILDS A WRAPPER FOR A NAME THAT IS NOT ONE
      if (resolveDatabase(databaseName) instanceof MongoDBDatabaseWrapper wrapper)
        wrapper.bind(database);
      final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.init(database);
      ctx.setCurrentUser(user.getDatabaseUser(database));
      try {
        return work.get();
      } finally {
        ctx.setCurrentUser(null);
      }
    } finally {
      try {
        if (admission != null)
          admission.close();
      } finally {
        // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
        if (runningQuery != null)
          runningQuery.close();
      }
    }
  }

  private RunningQuery registerRunningQuery(final Channel channel, final String databaseName, final Supplier<String> statement,
      final ServerSecurityUser user) {
    final RunningQuery runningQuery = server.getRunningQueries().register(databaseName, user.getName(), "mongodb", null, null,
        RunningQuery.Client.of(channel.id().asShortText(), channel.remoteAddress()));
    // Read on the listing thread while the request runs: a document the backend changes meanwhile can at worst fail the
    // read, which RunningQuery.getText() turns into an entry listed without its text
    runningQuery.setStatement("mongo", statement);
    return runningQuery;
  }

  @Override
  public void handleClose(final Channel channel) {
    final String enclosing = tagAsMongo();
    try {
      authenticatedUsers.remove(channel);
      super.handleClose(channel);
    } finally {
      restoreProtocol(enclosing);
    }
  }

  /**
   * Tags the current thread as serving a MongoDB client and returns the tag it carried before, for
   * {@link #restoreProtocol}. The entry points nest (an OP_MSG is unwrapped into a command), so the inner one must give the
   * outer one its tag back rather than clear it.
   */
  private static String tagAsMongo() {
    final String enclosing = ProtocolContext.get();
    ProtocolContext.set(MONGO_PROTOCOL);
    return enclosing;
  }

  private static void restoreProtocol(final String enclosing) {
    if (ProtocolContext.INTERNAL.equals(enclosing))
      // THE SAME VALUE AS set(INTERNAL), WHICH IS THE THREAD-LOCAL'S DEFAULT, BUT WITHOUT AN ENTRY LEFT ON THE POOLED NETTY THREAD
      ProtocolContext.clear();
    else
      ProtocolContext.set(enclosing);
  }

  /**
   * The virtual administrative namespace the library answers its admin commands on: {@code admin} exactly, as the library
   * compares it, and a request that names no database at all, which the library cannot resolve to one. Any other name, whatever
   * its first character, is resolved (and opened) as a database by the library, so it requires authorization and principal
   * binding. An authentication source such as {@code $external} is only the name a login is made on ({@link #handleSaslStart}).
   */
  private static boolean isAdminDatabase(final String databaseName) {
    return databaseName == null || ADMIN_DATABASE.equals(databaseName);
  }

  private static boolean isAscii(final String text) {
    for (int i = 0; i < text.length(); i++)
      if (text.charAt(i) > 0x7F)
        return false;
    return true;
  }

  /**
   * Implements the SASL PLAIN mechanism (RFC 4616). The payload carries {@code [authzid] NUL authcid NUL passwd}; the
   * credentials are validated against ArcadeDB server security.
   */
  private Document handleSaslStart(final Channel channel, final String databaseName, final Document query) {
    final Object mechanism = query.get("mechanism");
    if (!(mechanism instanceof String name) || !PLAIN_MECHANISM.equalsIgnoreCase(name))
      throw new Refusal(MECHANISM_UNAVAILABLE, "MechanismUnavailable",
          "Unsupported authentication mechanism '" + MongoWireText.describe(mechanism)
              + "'. The ArcadeDB MongoDB plugin only supports the PLAIN (SASL) mechanism");

    final Object payload = query.get("payload");
    if (!(payload instanceof BinData))
      throw new Refusal(AUTHENTICATION_FAILED, "AuthenticationFailed", "Missing or invalid SASL payload");

    final byte[] data = ((BinData) payload).getData();
    final String decoded = new String(data, StandardCharsets.UTF_8);
    final String[] parts = decoded.split(SASL_PLAIN_SEPARATOR, -1);
    if (parts.length != 3)
      throw new Refusal(AUTHENTICATION_FAILED, "AuthenticationFailed", "Malformed SASL PLAIN payload");

    // parts[0] = authorization identity (optional, ignored), parts[1] = user, parts[2] = password
    final String userName = parts[1].isEmpty() ? parts[0] : parts[1];
    final String userPassword = parts[2];

    // An auth source of "admin" or "$external" maps to a server-wide credential check (database access is verified later).
    final String authDatabase =
        databaseName == null || "admin".equals(databaseName) || databaseName.startsWith("$") ? null : databaseName;

    try {
      final ServerSecurityUser user = server.getSecurity().authenticate(userName, userPassword, authDatabase);
      authenticatedUsers.put(channel, user);
      MongoConnectionAdmission.authenticated(channel);
    } catch (final ServerSecurityException e) {
      authenticatedUsers.remove(channel);
      throw new Refusal(AUTHENTICATION_FAILED, "AuthenticationFailed", "Authentication failed");
    }

    final Document response = new Document();
    response.put("conversationId", 1);
    response.put("done", Boolean.TRUE);
    response.put("payload", new BinData(new byte[0]));
    Utils.markOkay(response);
    return response;
  }
}
