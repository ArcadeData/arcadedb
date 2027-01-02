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
package com.arcadedb.postgres;

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.QueryMetricsRecorder;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.EquivalentIndexException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.ValueOutOfRangeException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ChannelBinaryServer;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.BaseExpression;
import com.arcadedb.query.sql.parser.BeginStatement;
import com.arcadedb.query.sql.parser.CommitStatement;
import com.arcadedb.query.sql.parser.DeleteStatement;
import com.arcadedb.query.sql.parser.BaseIdentifier;
import com.arcadedb.query.sql.parser.EmptyStatement;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.FunctionCall;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.InsertStatement;
import com.arcadedb.query.sql.parser.LevelZeroIdentifier;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.MatchStatement;
import com.arcadedb.query.sql.parser.MathExpression;
import com.arcadedb.query.sql.parser.Projection;
import com.arcadedb.query.sql.parser.ProjectionItem;
import com.arcadedb.query.sql.parser.RollbackStatement;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.UpdateStatement;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeHierarchy;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.HAReplicatedDatabase;
import com.arcadedb.server.monitor.QueryProfile;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.server.network.PreAuthConnectionGate;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import io.micrometer.core.instrument.Metrics;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.StringUtils;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.time.DateTimeException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.security.SecureRandom;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.arcadedb.schema.Property.CAT_PROPERTY;
import static com.arcadedb.schema.Property.IN_PROPERTY;
import static com.arcadedb.schema.Property.OUT_PROPERTY;
import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

/**
 * Postgres Reference for Protocol Messages: https://www.postgresql.org/docs/9.6/protocol-message-formats.html
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class PostgresNetworkExecutor extends Thread {
  public enum ERROR_SEVERITY {FATAL, ERROR}

  public static final String PG_SERVER_VERSION = "12.0";

  /**
   * The frontend protocol version this server speaks, as PostgreSQL names it: the major version in the high half of the
   * 32-bit value the startup packet carries, the minor one in the low half. PostgreSQL refuses a startup packet that
   * announces any other major version (issue #12974), and so does this one.
   */
  static final int PG_PROTOCOL_MAJOR = 3;
  static final int PG_PROTOCOL_MINOR = 0;

  /**
   * protocol_violation: the SQLSTATE PostgreSQL answers an unsupported frontend protocol version with.
   */
  static final String SQLSTATE_PROTOCOL_VIOLATION = "08P01";
  static final String SQLSTATE_PROGRAM_LIMIT_EXCEEDED = "54000";
  static final String SQLSTATE_INVALID_PARAMETER_VALUE = "22023";
  static final String SQLSTATE_FEATURE_NOT_SUPPORTED = "0A000";

  /** cannot_connect_now: the server is up but the database cannot take the connection at the moment (issue #10533). */
  static final String SQLSTATE_CANNOT_CONNECT_NOW = "57P03";
  /**
   * admin_shutdown: what PostgreSQL terminates a backend with when an administrator takes its database away under it - here, a
   * database closed, restored or dropped under a transaction the connection had open (issue #10692).
   */
  static final String SQLSTATE_ADMIN_SHUTDOWN       = "57P01";
  /** invalid_catalog_name: what PostgreSQL answers a connection to a database that does not exist (issue #10795). */
  static final String SQLSTATE_INVALID_CATALOG_NAME = "3D000";

  private static final int                                            BUFFER_LENGTH    = 32 * 1024;
  /**
   * The cap PostgreSQL itself puts on a startup packet ({@code PQ_STARTUP_MSG_LIMIT} in {@code pqcomm.c}).
   */
  private static final int                                            MAX_STARTUP_MESSAGE_LENGTH = 10000;
  /**
   * The longest length a password message may declare: the length field itself and a string that fits the read buffer, which is
   * the longest password there is. Read before the client has authenticated, so it is refused on its declared length alone.
   */
  private static final long                                           MAX_PASSWORD_MESSAGE_LENGTH = 4L + BUFFER_LENGTH;
  /** The longest statement text the read buffer took, its terminator apart: the configured statement limit is never less. */
  private static final int                                            MIN_STATEMENT_TEXT_LIMIT = BUFFER_LENGTH - 1;
  /**
   * The longest CopyDone or CopyFail PostgreSQL reads ({@code PQ_SMALL_MESSAGE_LIMIT} in {@code pqcomm.h}), and the most that is read
   * of the body of a message whose type is refused.
   */
  private static final long                                           MAX_SMALL_MESSAGE_LENGTH = 10000;
  /** The longest CopyData PostgreSQL reads ({@code PQ_LARGE_MESSAGE_LIMIT} in {@code pqcomm.h}, 1 GB - 1). */
  private static final long                                           MAX_COPY_DATA_LENGTH = (1L << 30) - 1;
  /** For the messages of an authenticated client: each handler bounds what it reads, not the length the message declares. */
  private static final long                                           NO_LENGTH_LIMIT = Long.MAX_VALUE;
  /**
   * The authenticated connections by backend process id, what a {@code CancelRequest} and {@code pg_cancel_backend} name a
   * connection by. One id space for the JVM: it used to be a counter per connection, so every connection got pid 0, each
   * registration replaced the last, and a cancel quoting one connection's key reached whichever registered last (#9689).
   */
  private static final Map<Integer, PostgresNetworkExecutor>         ACTIVE_SESSIONS  = new ConcurrentHashMap<>();
  private static final AtomicInteger                                  LAST_PROCESS_ID  = new AtomicInteger();
  /** The secret a CancelRequest has to quote: it is the request's only credential, so it must not be guessable. */
  private static final SecureRandom                                   CANCEL_SECRETS   = new SecureRandom();
  /** At most one WARNING per interval for refused cancel keys: a guessing client must not be able to flood the log. */
  private static final long                                           REFUSED_CANCEL_WARNING_MS = 60_000L;
  private static final AtomicLong                                     LAST_REFUSED_WARNING      = new AtomicLong();
  private static final AtomicLong                                     REFUSED_SINCE_WARNING     = new AtomicLong();
  /** Bind-message parameter length denoting a NULL value (wire value -1, read unsigned). */
  private static final long                                           NULL_PARAM_LENGTH = 0xFFFFFFFFL;
  /**
   * A Bind parameter value longer than this is read in pieces of this size, so what is held while it arrives is what has been
   * received and not the length the message declared for it.
   */
  private static final int                                            BIND_VALUE_READ_STEP = 64 * 1024;
  /** What a Bind message holds after its two names at the least: the three int16 counts of format codes, values and result formats. */
  private static final int                                            BIND_MIN_FIELDS_LENGTH = 6;
  /** How far an HA replica looks ahead in the received bytes for the Sync that ends a pipeline's block (issue #13760). */
  private static final int                                            SYNC_LOOK_AHEAD_BYTES = 1024;
  private static final Object[]                                       NO_PARAMETERS     = new Object[0];
  /** What holds the rows read ahead of the client, as a refusal of the query heap budget names it. */
  private static final String                                         ROWS_OPERATION    = "Postgres result";
  /** A buffer that grew larger than this for one row is not kept for the next. */
  private static final int                                            MAX_REUSED_BUFFER = 256 * 1024;
  /** The estimated heap of a prepared statement and of a portal, without what follows from their text and values. */
  private static final int                                            STATEMENT_BYTES   = 1024;
  private static final int                                            PORTAL_BYTES      = 512;
  /** The estimated heap of the parsed form of a statement, for each token of its text: measured between 85 and 170 bytes. */
  private static final int                                            TOKEN_BYTES       = 128;
  /** The estimated heap of a declared parameter type. */
  private static final int                                            PARAMETER_BYTES   = 24;
  /** PostgreSQL itself caps a statement at 65535 parameters. */
  static final int                                                    MAX_STATEMENT_PARAMETERS = 65535;
  /** Shared between the simple and extended query protocol's identical ROLLBACK TO refusal (issue #7846). */
  private static final String                                         ROLLBACK_TO_NOT_SUPPORTED_MESSAGE =
      "ROLLBACK TO SAVEPOINT is not supported by this server: it cannot discard the writes made since the savepoint";
  /** Shared between every path that refuses a statement inside an aborted transaction block (SQLSTATE 25P02). */
  private static final String                                         ABORTED_TRANSACTION_MESSAGE       =
      "current transaction is aborted, commands ignored until end of transaction block";
  /**
   * Case-insensitive {@code TO} separator for the {@code SET <param> TO <value>} syntax. A separator starts at the first blank of
   * a run, so a long run of blanks that is not followed by {@code TO} is read once and not once per blank it holds.
   */
  private static final Pattern                                        SET_TO_SEPARATOR  = Pattern.compile("(?i)(?<!\\s)\\s++TO\\s++");
  /** Case-insensitive {@code SESSION}/{@code LOCAL} scope modifier leading a {@code SET} command (issue #6701). */
  private static final Pattern                                        SET_SCOPE_MODIFIER = Pattern.compile("(?i)^(SESSION|LOCAL)\\s+");
  private static final Pattern                                        SET_TIME_ZONE      = Pattern.compile("(?i)^TIME\\s+ZONE\\s+");
  private static final Pattern                                        TIME_ZONE_NAME     = Pattern.compile("(?i)^TIME\\s+ZONE$");
  private static final Pattern                                        SESSION_AUTHORIZATION_NAME = Pattern.compile("(?i)^SESSION\\s+AUTHORIZATION$");
  private static final Pattern                                        TRANSACTION_ISOLATION_LEVEL_NAME = Pattern.compile("(?i)^TRANSACTION\\s+ISOLATION\\s+LEVEL$");
  /**
   * The {@code SET} forms PostgreSQL spells with keywords instead of a {@code =}/{@code TO} separator (issue #8392).
   * Group 1 is the optional scope modifier, group 2 the keyword, group 3 the rest. The negative lookahead keeps the
   * parameter forms of the same names ({@code SET role = x}, {@code SET role TO x}) on the ordinary path.
   */
  private static final Pattern                                        SET_KEYWORD_FORM   = Pattern.compile(
      "(?is)^(?:(SESSION|LOCAL)\\s+)?(SESSION\\s+AUTHORIZATION|ROLE|NAMES|SCHEMA|SESSION\\s+CHARACTERISTICS\\s+AS\\s+TRANSACTION|TRANSACTION|CONSTRAINTS)\\s+(?!=|TO\\s)(.+)$");
  private static final Pattern                                        TRANSACTION_MODE_SEPARATOR = Pattern.compile("[\\s,]+");

  private final ArcadeDBServer              server;
  // Replaced once, by the TLS upgrade of the startup phase and before the session is registered in ACTIVE_SESSIONS, whose
  // map publishes it to the cancel path. Not volatile, as it is read on every message. A stale reference could only be the
  // pre-upgrade channel, and closing that closes the raw socket under the TLS one.
  private ChannelBinaryServer               channel;
  /** The accepted connection itself, below the TLS layer when there is one: see {@link #disconnect()}. */
  private final Socket                      connection;
  private final PostgresSslHelper           sslHelper;
  private boolean                           tlsActive;
  private boolean                           gssEncRequestAnswered;
  private final byte[]                      buffer                = new byte[BUFFER_LENGTH];
  // True while replies written to the channel have not been flushed: they go out when the message that ends a statement is written
  // (ReadyForQuery), at a Flush message, after an ErrorResponse, and before the connection blocks on the client with nothing more
  // of it already read (readMessage(), the only place this executor waits for the client once the startup packet is read). What is
  // still pending when the connection ends, a Terminate or a protocol error included, is sent by Channel.close(), which flushes
  // its output before it closes the socket
  private boolean                           unflushedReplies;
  // The bytes the last readString() took off the wire, its terminator included, for the messages that account for their own length
  private int                               lastStringBytes;
  // Why readStatementText() answered null: the text is longer than the maximum, and not only unterminated within its message
  private boolean                           statementTextTooLong;
  private final Map<String, PostgresPortal> portals               = new HashMap<>();
  // Prepared statements registered by PARSE, keyed by statement name (issue #6660 / CodeRabbit on #6658).
  // Read-only after PARSE creates the entry - bindCommand() clones from here via PostgresPortal.bindFrom()
  // rather than handing out this same instance, so that two portal names bound from one statement (or the
  // same portal name re-bound without a new Parse) never share mutable per-execution state. `portals` above
  // holds only the independent, already-bound portals that describeCommand('P')/executeCommand() operate on.
  private final Map<String, PostgresPortal> preparedStatements    = new HashMap<>();
  // The portal the message being served runs or describes, see usePortal()
  private PostgresPortal                    portalInUse;
  // What this connection holds on the heap: its prepared statements, its portals, the rows read ahead of the client
  private final PostgresSessionHeap         heap                  = new PostgresSessionHeap();
  // Assigned in the constructor from the SERVER's configuration, not at field initialisation off the
  // GlobalConfiguration enum: both settings are SCOPE.SERVER, and the enum holds only what a system property or
  // an environment variable put there, so a server configuration file or a SET SERVER SETTING never reached them
  // (issue #7233). Still sampled once per connection, which is what they always were.
  private final boolean                     DEBUG;
  private final boolean                     QUOTED_IDENTIFIERS;
  private final PostgresQueryLanguages      languages;
  // What this connection's SET commands and startup packet established, and what SHOW answers (issue #8217). Per
  // connection, as a PostgreSQL SET is session-scoped: nothing a client sets here reaches the schema or another session.
  private final PostgresSessionSettings     sessionSettings       = new PostgresSessionSettings();
  // The exact query spellings to answer with nothing, and the application_name values that gated them, used
  // to be listed here: see PostgresCatalog, which answers those questions by shape for every client (#6412).

  private volatile boolean shutdown = false;
  /**
   * Set once a FATAL ErrorResponse has been written: PostgreSQL closes the connection after one and sends nothing
   * else, a ReadyForQuery included, so {@link #writeReadyForQueryMessage()} stops answering (issue #8264).
   */
  private          boolean fatalErrorSent = false;
  /**
   * Test-only hook (issue #8264): when set, run by {@link #rollbackActiveTransaction()} right before it rolls back, so
   * a test can make the rollback that follows a failed statement throw.
   */
  static volatile Runnable TEST_ROLLBACK_HOOK = null;

  /**
   * The listener's permit for a connection that has not authenticated yet, handed back the moment it does -
   * or when it goes away without ever doing so (issue #6412). Null when the connection was not created by a
   * listener that caps them.
   */
  private final PreAuthConnectionGate.Ticket preAuthTicket;

  /**
   * {@code standard_conforming_strings} for the statement being served: the setting when its text was received, which may differ
   * from the one of the session when a portal is run later (see {@link PostgresPortal#standardConformingStrings}). Set
   * again by every message that reads a statement, and used only by the thread of the connection.
   */
  private boolean  statementConformingStrings = true;

  private Database database;
  private int      nextByte                   = 0;
  private boolean  reuseLastByte              = false;
  private String   userName                   = null;
  private String   databaseName               = null;
  private String   userPassword               = null;
  private ServerSecurityUser authenticatedUser;
  private int      consecutiveErrors          = 0;
  /**
   * BackendKeyData of this connection: its process id and the secret a CancelRequest must quote to reach it. Volatile:
   * the connection thread writes them while {@link #ACTIVE_SESSIONS} publishes the connection, and a CancelRequest or a
   * {@code pg_*_backend} call on another thread reads them.
   */
  private volatile int processId;
  private volatile int cancelSecret;
  /** The statement this connection is running, which a CancelRequest stops; null between statements (issue #9689). */
  private volatile RunningQuery runningStatement;
  private boolean  explicitTransactionStarted = false;
  private boolean  errorInTransaction         = false;
  /**
   * The extended query protocol's "discard every message until Sync" state (issue #7775). PostgreSQL enters it on
   * EVERY ErrorResponse raised by a Parse/Bind/Describe/Execute/Close, whether or not a transaction block is open,
   * and leaves it only at the next Sync; the run of messages a Sync terminates is an implicit transaction block,
   * so that Sync discards the block instead of committing it.
   * <p>
   * It is deliberately NOT the same flag as {@link #errorInTransaction}, which is the aborted-block state an
   * explicit BEGIN puts the session in (SQLSTATE 25P02, ReadyForQuery 'E') and which only the client's own
   * COMMIT/ROLLBACK/END can clear (issue #7851). The two coincide inside an explicit transaction and come apart
   * in autocommit - where only this one is set - and after a Sync inside an aborted block - where only
   * {@code errorInTransaction} survives.
   */
  private boolean  skipUntilSync              = false;
  /**
   * The Syncs received on this connection: each closes one exchange of extended-protocol messages. Tells a statement a client
   * parsed and bound in the same exchange from one it prepared on its own (issue #11838), see
   * {@link PostgresPortal#preparedWhileRunning}.
   */
  private long     syncs                      = 0;
  /**
   * True while a simple-query message holding several statements is being run (issue #11483): its statements form one
   * implicit transaction block, as in PostgreSQL.
   */
  private boolean  multiStatementQuery        = false;
  /**
   * True while a statement of a multi-statement simple query runs that more statements of the same message follow: its
   * success must leave the message's implicit block open for them instead of committing it (issue #11483).
   */
  private boolean  simpleQueryBlockContinues  = false;
  /**
   * The type of the frontend message being handled, for the main loop's catch-all: it decides whether an exception
   * escaping a handler raises {@link #skipUntilSync} (extended protocol) or not (simple query protocol).
   */
  private char     currentMessageType         = 0;

  private interface ReadMessageCallback {
    void read(char type, long length) throws IOException;
  }

  private interface WriteMessageCallback {
    void write() throws IOException;
  }

  public PostgresNetworkExecutor(final ArcadeDBServer server, final Socket socket, final Database database,
      final PreAuthConnectionGate.Ticket preAuthTicket, final PostgresSslHelper sslHelper) throws IOException {
    setName(Constants.PRODUCT + "-postgres/" + socket.getInetAddress());
    this.server = server;
    this.connection = socket;
    this.channel = new ChannelBinaryServer(socket, server.getConfiguration());
    this.database = database;
    this.preAuthTicket = preAuthTicket;
    this.sslHelper = sslHelper;
    this.DEBUG = server.getConfiguration().getValueAsBoolean(GlobalConfiguration.POSTGRES_DEBUG);
    this.QUOTED_IDENTIFIERS = server.getConfiguration().getValueAsBoolean(GlobalConfiguration.POSTGRES_QUOTED_IDENTIFIERS);
    this.languages = new PostgresQueryLanguages(server.getConfiguration().getValueAsString(GlobalConfiguration.POSTGRES_LANGUAGES));

    // Bound the pre-authentication window (issue #6377). One thread and one file descriptor are committed
    // per accepted connection, before anyone has proved who they are, and the listener caps neither; without
    // a read timeout a client that connects and then says nothing - or trickles bytes arbitrarily slowly -
    // holds both for as long as it likes. Lifted back to infinite once the database is open (see
    // markAuthenticated), because an authenticated client is expected to keep a long-lived, often idle
    // connection between statements. This is the same setSoTimeout(NETWORK_SOCKET_TIMEOUT)-then-
    // setSoTimeout(0) idiom RedisNetworkExecutor (#5912) and BoltNetworkExecutor (#5978) already use.
    final int handshakeTimeout = server.getConfiguration().getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
    if (handshakeTimeout > 0)
      channel.socket.setSoTimeout(handshakeTimeout);
  }

  /**
   * Lifts the pre-authentication read timeout armed in the constructor (issue #6377).
   */
  private void markAuthenticated() {
    releasePreAuthTicket();
    try {
      channel.socket.setSoTimeout(0);
    } catch (final SocketException e) {
      // setSoTimeout() only throws on an already-broken/closed socket: there is nothing left to hold open in
      // that case, so logging and moving on - rather than failing the whole authentication - is safe. The
      // connection dies on its next read or write either way.
      LogManager.instance().log(this, Level.FINE, "PSQL: unable to lift the idle read timeout after authentication", e);
    }
  }

  /**
   * Reports a CancelRequest that quoted a live backend with the wrong secret: at WARNING at most once a minute, with how
   * many were refused since the last report, and at FINE otherwise, so guessing is visible and cannot flood the log. The
   * count is approximate - two counters updated apart - which is all a report of a guessing rate needs.
   */
  private void logRefusedCancel(final int pid) {
    final long refused = REFUSED_SINCE_WARNING.incrementAndGet();
    final long now = System.currentTimeMillis();
    final long last = LAST_REFUSED_WARNING.get();
    if (now - last >= REFUSED_CANCEL_WARNING_MS && LAST_REFUSED_WARNING.compareAndSet(last, now)) {
      REFUSED_SINCE_WARNING.set(0);
      LogManager.instance().log(this, Level.WARNING,
          "PSQL: cancel request for backend %d from %s refused: the secret key does not match (%d refused in the last minute)",
          pid, channel.socket.getRemoteSocketAddress(), refused);
    } else
      LogManager.instance().log(this, Level.FINE, "PSQL: cancel request for backend %d from %s refused: the secret key does not match",
          pid, channel.socket.getRemoteSocketAddress());
  }

  /**
   * Gives the connection a process id no other open connection holds. The counter wraps, and an id still held by a
   * connection that outlived a whole lap is skipped rather than shared.
   */
  private void registerProcessId() {
    while (true) {
      final int candidate = LAST_PROCESS_ID.updateAndGet(i -> i == Integer.MAX_VALUE ? 1 : i + 1);
      if (ACTIVE_SESSIONS.putIfAbsent(candidate, this) == null) {
        processId = candidate;
        return;
      }
    }
  }

  /** The connection with this backend process id, or {@code null}: for {@code pg_cancel_backend} / {@code pg_terminate_backend}. */
  static PostgresNetworkExecutor getBackend(final int processId) {
    return ACTIVE_SESSIONS.get(processId);
  }

  int getProcessId() {
    return processId;
  }

  String getUserName() {
    return userName;
  }

  ArcadeDBServer getServer() {
    return server;
  }

  /**
   * Stops the statement this connection is running, if it runs one (issue #9689): it fails at its next check with
   * {@code 57014 query_canceled} and its transaction rolls back as after any other failure. The connection stays open.
   * Best effort, as on PostgreSQL: a cancel that arrives between two statements stops nothing, and one that crosses the
   * start of the next statement may stop that one.
   *
   * @return whether a statement was running and has been asked to stop
   */
  boolean cancelRunningStatement(final String by) {
    final RunningQuery statement = runningStatement;
    return statement != null && statement.terminate(by);
  }

  /**
   * Opens the registry entry of a statement this connection runs (issue #9689): it is listed by {@code list queries} and
   * {@code SHOW TRANSACTIONS} with this connection's process id, and a {@code CancelRequest} stops it. Close it once the
   * statement's work - its commit included - is over. The rows are materialized inside that window, so writing them to
   * the client afterwards is not the statement's work and is not covered; COPY TO STDOUT, which streams rows as the
   * statement produces them, keeps its entry until the last one is written (see {@link RowStream}).
   */
  private RunningStatement startStatement(final String language, final String text) {
    final RunningQuery entry = server.getRunningQueries()
        .register(database != null ? database.getName() : databaseName, userName, "postgres", null, null,
            RunningQuery.Client.of(String.valueOf(processId), clientSocketAddress()));
    entry.setStatement(language, text);
    runningStatement = entry;
    return new RunningStatement(entry);
  }

  private SocketAddress clientSocketAddress() {
    final ChannelBinaryServer current = channel;
    return current != null && current.socket != null ? current.socket.getRemoteSocketAddress() : null;
  }

  /** The entry of the statement running on this connection, closed once its work is over. Closing twice is harmless. */
  private final class RunningStatement implements AutoCloseable {
    private final RunningQuery entry;

    private RunningStatement(final RunningQuery entry) {
      this.entry = entry;
    }

    @Override
    public void close() {
      if (runningStatement == entry)
        runningStatement = null;
      entry.close();
    }
  }

  public void close() {
    shutdown = true;
    releasePreAuthTicket();
    if (channel != null)
      channel.close();
  }

  /**
   * Ends the connection from another thread, at once: its own thread fails out of the read or the write it is in and cleans up,
   * the rollback of its transaction included. Unlike {@link #close()} it sends nothing that is still pending and never waits for a
   * write in progress: it closes the accepted socket itself rather than the streams, or the TLS layer, that write goes through.
   */
  void disconnect() {
    shutdown = true;
    try {
      connection.close();
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.FINE, "PSQL: error on closing the socket of backend %d", e, processId);
    }
  }

  /**
   * Hands the listener's pre-authentication permit back. Idempotent, so authenticating and then closing -
   * the normal life of a connection - releases exactly one permit.
   */
  private void releasePreAuthTicket() {
    if (preAuthTicket != null)
      preAuthTicket.release();
  }

  @Override
  public void run() {
    ProtocolContext.set("postgres");
    try {
      try {
        if (!readStartupMessage(true))
          return;

        writeMessage("request for password", () -> channel.writeUnsignedInt(3), 'R', 8);

        // The password read blocks on the socket, under the handshake timeout armed in the constructor: a
        // client that connects, receives the password request and then goes silent is closed by that timeout
        // (issue #6377). It used to need a deadline of its own here, because readMessage could not block
        // (issue #6410).
        if (!readMessage("password", (type, length) -> userPassword = readString(), MAX_PASSWORD_MESSAGE_LENGTH, 'p'))
          return;

        if (!openDatabase())
          return;
      } catch (final PostgresProtocolException e) {
        if (e instanceof UnexpectedMessageTypeException unexpected) {
          // PostgreSQL's recv_password_packet() names what it was waiting for
          writeError(ERROR_SEVERITY.FATAL, "expected password response, got message type " + (int) unexpected.type,
              SQLSTATE_PROTOCOL_VIOLATION);
          drainRefusedMessage(unexpected.bodyLength);
        }
        // A client that never finished the handshake is a non-event: beyond the refusal above it gets no error message it
        // could read anyway, and the connection is closed by the enclosing finally.
        LogManager.instance().log(this, Level.FINE, "PSQL: connection closed before authentication completed: %s", e,
            e.getMessage());
        return;
      }

      markAuthenticated();

      writeMessage("authentication ok", () -> channel.writeUnsignedInt(0), 'R', 8);

      try {
        // BackendKeyData: registered before it is sent, so a client cancelling as soon as it has the key is not refused,
        // and inside the block whose finally removes it, so a client gone before it arrives leaves nothing registered
        cancelSecret = CANCEL_SECRETS.nextInt();
        registerProcessId();
        writeMessage("backend key data", () -> {
          channel.writeUnsignedInt(processId);
          channel.writeUnsignedInt(cancelSecret);
        }, 'K', 12);

        // Every reported parameter, the ones the startup packet set included, goes out as a ParameterStatus ahead of
        // the first ReadyForQuery: writeReadyForQueryMessage() reports them (issue #8241).
        writeReadyForQueryMessage();

        while (!shutdown) {
          try {

            // False means the connection is finished - the client closed it, or it was closed under this
            // thread's blocked read. There is nothing left to read from it, so the loop must not go round
            // again (issue #6410): before the read blocked, false only meant "no byte yet".
            if (!readMessage("any", (type, length) -> {
              consecutiveErrors = 0;
              currentMessageType = type;

              if (type != 'X' && (!revalidateUser() || !rebindReplacedDatabase()))
                return;

              try {
                handleMessage(type, length);
              } finally {
                suspendPortalInUse();
              }
            }, NO_LENGTH_LIMIT, 'P', 'B', 'E', 'Q', 'S', 'D', 'C', 'H', 'X', 'd', 'c', 'f'))
              return;

          } catch (final Exception e) {
            // An exception escaping a handler outright, rather than through its own catch. For an extended-protocol
            // message, raising skipUntilSync means the Sync that ends the pipeline discards it instead of committing
            // a block one of whose messages blew up unanswered. Not for a 'Q' (issue #8175): queryCommand() discards
            // every simple query while skipUntilSync is set, and a client that only speaks the simple protocol never
            // sends the Sync that would clear it, so every statement it sent afterwards would go unanswered.
            // currentMessageType is stale when readMessage() fails before its callback runs, but every such failure
            // is a PostgresProtocolException, which closes the connection just below: the stale value picks a flag
            // nothing reads again. A 'Q' also aborts the transaction it ran in outside an explicit block (issue #8214),
            // exactly as queryCommand()'s own failure arms do.
            if (currentMessageType == 'Q')
              abortOrCloseConnection(this::abortSimpleQueryTransaction);
            else
              setExtendedProtocolError();

            if (e instanceof UnexpectedMessageTypeException unexpected) {
              // Told to the client before the connection ends, as PostgreSQL does, and logged in one line: the client was answered,
              // and a stack trace at SEVERE for each such connection let a client fill the log at the rate it can open them.
              // FunctionCall is a message of the protocol, one this server does not implement: it is not called invalid
              // Unless the rollback above failed and has already ended the connection with a FATAL of its own
              if (!fatalErrorSent) {
                final boolean functionCall = unexpected.type == 'F';
                writeError(ERROR_SEVERITY.FATAL,
                    functionCall ? "fastpath function calls are not supported" : "invalid frontend message type " + (int) unexpected.type,
                    functionCall ? SQLSTATE_FEATURE_NOT_SUPPORTED : SQLSTATE_PROTOCOL_VIOLATION);
              }
              fatalErrorSent = true;
              drainRefusedMessage(unexpected.bodyLength);
              LogManager.instance().log(this, Level.WARNING, "PSQL: %s, closing connection with client", null, e.getMessage());
              return;
            } else if (e instanceof PostgresProtocolException) {
              LogManager.instance().log(this, Level.SEVERE, e.getMessage(), e);
              LogManager.instance().log(this, Level.SEVERE, "PSQL: Closing connection with client");
              return;
            } else {
              LogManager.instance().log(this, Level.SEVERE, "PSQL: Error on reading request: %s", e, e.getMessage());
              if (++consecutiveErrors > 3) {
                LogManager.instance().log(this, Level.SEVERE, "PSQL: Closing connection with client");
                return;
              }
            }
          }
        }
      } finally {
        ACTIVE_SESSIONS.remove(processId, this);
        // A client that drops the connection in the middle of a fetch leaves its cursors open (issue #6659)
        dropPortals();
        heap.close();
        rollbackPendingTransaction();
      }

    } finally {
      ProtocolContext.clear();
      close();
    }
  }

  private void handleMessage(final char type, final long length) throws IOException {
    switch (type) {
    case 'P' -> parseCommand(length);
    case 'B' -> bindCommand(length);
    case 'E' -> executeCommand(length);
    case 'Q' -> queryCommand(length);
    case 'S' -> syncCommand();
    case 'D' -> describeCommand(length);
    case 'C' -> closeCommand(length);
    case 'H' -> flushCommand();
    // CopyData, CopyDone and CopyFail outside a COPY: a client that is still sending a COPY's data after the server failed it. PostgreSQL
    // reads and ignores them, and the client then reads the error that ended the COPY; closing the connection lost that error.
    case 'd', 'c', 'f' -> ignoreCopyMessage(type, length);
    // TERMINATE
    case 'X' -> shutdown = true;
    default -> throw new PostgresProtocolException("Message '" + type + "' not managed");
    }
  }

  /**
   * Takes back the rows of a portal an Execute or a Describe is about to use ({@link PostgresPortal#resume()}), until the message is
   * answered. Answers the error and false when they were closed while the portal waited.
   */
  private boolean usePortal(final PostgresPortal portal) {
    if (portal.resume()) {
      portalInUse = portal;
      return true;
    }
    final RuntimeException failure = portal.closedFailure();
    setExtendedProtocolError();
    // The text of a cursor closed for its room is this protocol's own: it names nothing a concealing server keeps to itself
    writeError(ERROR_SEVERITY.ERROR,
        portal.wasTerminated() ? statementErrorMessage("executing", failure, portal.language, portal.query) : failure.getMessage(),
        sqlStateFor(failure));
    return false;
  }

  /** The message is answered: a portal it left with rows waits for its next Execute, and its rows can be closed meanwhile. */
  private void suspendPortalInUse() {
    final PostgresPortal portal = portalInUse;
    portalInUse = null;
    if (portal != null)
      portal.suspend();
  }

  private void syncCommand() {
    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL: sync (thread=%s)", Thread.currentThread().threadId());

    ++syncs;
    if (skipUntilSync || errorInTransaction) {
      // DISCARDED PREVIOUS MESSAGES TILL THIS POINT. The block the discarded messages belonged to goes with
      // them: PostgreSQL rolls back the WHOLE run of extended-protocol messages this Sync terminates when any
      // one of them failed, whether that run was an explicit BEGIN block or the implicit one a pipeline in
      // autocommit forms (issue #7775) - which is what a JDBC executeBatch() or a psycopg3 pipeline sends.
      // Committing it persisted the statements that ran before the failure.
      skipUntilSync = false;
      // The failure that got here was answered by the message that raised it: a rollback that cannot complete now
      // has no earlier ErrorResponse left to protect, and closes the connection (issue #8264)
      if (!abortOrCloseConnection(this::rollbackActiveTransaction))
        return;
      if (!explicitTransactionStarted)
        // The SETs of the discarded implicit block go with it (issue #8242); an explicit block's wait for its ROLLBACK
        sessionSettings.rollback();
      // errorInTransaction is deliberately NOT cleared here (issue #7851): Sync does not end a transaction
      // block, so an explicit BEGIN whose statement failed stays aborted - status 'E', every further statement
      // refused with 25P02 - until the client sends COMMIT/ROLLBACK/END, exactly as real PostgreSQL requires and
      // exactly as queryCommand()'s own aborted branch already behaves on the simple query protocol.
    } else if (!explicitTransactionStarted) {
      try {
        if (database.isTransactionActive())
          database.commit();
        sessionSettings.commit();
      } catch (final Exception e) {
        // The commit of an implicit block is where ArcadeDB checks unique keys, so a duplicate an autocommit INSERT
        // or a JDBC executeBatch() sent fails HERE. It escaped to the main loop, which answered nothing - no
        // ErrorResponse, no ReadyForQuery - and the client waited for the Sync's answer until it timed out. Reported
        // first, then the block is discarded, as PostgreSQL does for a commit that fails at Sync (issue #8264).
        writeError(ERROR_SEVERITY.ERROR, clientMessage("Error on committing transaction: " + e.getMessage(), e), sqlStateFor(e));
        if (!abortOrCloseConnection(() -> {
          rollbackActiveTransaction();
          sessionSettings.rollback();
        }))
          return;
      }
    }
    if (!explicitTransactionStarted)
      // The implicit block this Sync terminates is over, committed or discarded, and its portals end with it
      // (issue #8212). Inside an explicit block they live on until COMMIT/ROLLBACK/END: see endTransactionBlockState().
      dropPortals();
    writeReadyForQueryMessage();
  }

  private void flushCommand() throws IOException {
    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL: flush (thread=%s)", Thread.currentThread().threadId());
    // Flush message does NOT generate any response according to PostgreSQL protocol.
    // It just forces the backend to deliver any data pending in its output buffers.
    // See: https://www.postgresql.org/docs/current/protocol-message-formats.html
    flushReplies();
  }

  /** Sends what has been written to the channel since the last flush. */
  private void flushReplies() throws IOException {
    unflushedReplies = false;
    channel.flush();
  }

  private void closeCommand(final long messageBodyLength) throws IOException {
    if (messageBodyLength < 1) {
      refuseMessageAndClose("close message is shorter than its contents");
      return;
    }
    final byte closeType = channel.readByte();
    final String prepStatementOrPortal = readLastString(messageBodyLength - 1, "close");
    if (prepStatementOrPortal == null)
      return;

    if (skipUntilSync)
      return;
    // No errorInTransaction check: PostgreSQL runs Close inside an aborted transaction block like any other -
    // it ends no transaction command and touches no data - and a client cleaning up its portals while it
    // recovers is owed the CloseComplete it is waiting for.

    if (closeType == 'P')
      releasePortal(getPortal(prepStatementOrPortal, true));
    else if (closeType == 'S')
      // The portals bound from the statement stay executable (issue #11034). The protocol documentation says closing a statement
      // closes them, but PostgreSQL does not: DropPreparedStatement() only releases the plan source, each portal holds its own
      // reference to the plan, and its Execute keeps answering. A portal here is likewise a copy of the statement (bindFrom())
      dropPreparedStatement(prepStatementOrPortal);

    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL: close '%s' type=%s (thread=%s)", prepStatementOrPortal, (char) closeType,
          Thread.currentThread().threadId());

    writeMessage("close complete", null, '3', 4);
  }

  private void describeCommand(final long messageBodyLength) throws IOException {
    if (messageBodyLength < 1) {
      refuseMessageAndClose("describe message is shorter than its contents");
      return;
    }
    final byte type = channel.readByte();
    final String portalName = readLastString(messageBodyLength - 1, "describe");
    if (portalName == null)
      return;

    if (DEBUG)
      LogManager.instance()
          .log(this, Level.INFO, "PSQL: describe '%s' type=%s (skipUntilSync=%s errorInTransaction=%s thread=%s)",
              portalName, (char) type, skipUntilSync, errorInTransaction, Thread.currentThread().threadId());

    if (skipUntilSync)
      return;

    // Describe('S') names a PREPARED STATEMENT (registered by PARSE); Describe('P') names a bound PORTAL
    // (registered by BIND) - two different registries since #6660 / CodeRabbit split them apart so portals
    // stop sharing mutable state. A statement's column info, once resolved here from its schema, is a
    // property of the statement itself (independent of any parameter values), so it is cached directly on
    // the template - every portal bound from it afterwards inherits it via PostgresPortal.bindFrom(), the
    // same way queryTargetType/aliasToSourceProperty are already memoized per statement.
    final PostgresPortal portal = type == 'S' ? preparedStatements.get(portalName) : getPortal(portalName, false);

    if (errorInTransaction && !endsTransactionBlock(portal)) {
      // The block is aborted and only the client's COMMIT/ROLLBACK/END ends it, so this Describe never runs -
      // but it is owed a reply, and PostgreSQL's own exec_describe_*_message answers 25P02 rather than nothing.
      // Returning silently here left a client that had recovered past a Sync waiting for a RowDescription that
      // was never coming (issue #7851 review).
      // A prepared COMMIT/ROLLBACK/END is the exception (issue #8029): PostgreSQL refuses to describe only what
      // returns rows while aborted, precisely so that a client which blindly Describes everything it runs - libpq's
      // PQexecPrepared, and psycopg3 with it - can still end the block. It falls through to the NoData answer
      // every transaction-control statement gets.
      refuseInAbortedTransaction();
      return;
    }

    if (portal == null) {
      // NoData would tell the client the statement/portal exists and returns no rows (issue #8211)
      if (type == 'S')
        refuseMissingPreparedStatement(portalName);
      else
        refuseMissingPortal(portalName);
      return;
    }
    if (type == 'P' && !usePortal(portal))
      return;
    statementConformingStrings = portal.standardConformingStrings;

    if (portal.copyStatement != null) {
      // A COPY returns no result set (issue #7188): a statement Describe still owes the parameter description, and
      // both kinds answer NoData for the rows - the client reads those from the CopyData stream Execute sends.
      if (type == 'S')
        writeParameterDescription(portal);
      else if (type != 'P')
        throw new PostgresProtocolException("Unexpected describe type '" + type + "'");
      writeNoData();
      return;
    }

    if (type == 'P') {
      // Every Describe is owed exactly one reply - RowDescription or NoData - and a client counting one reply
      // per request desynchronizes on anything else, so the three arms below are exhaustive by construction
      // (issue #6996). Which one applies is decided by whether rows are still coming, NOT by whether PARSE
      // left a parsed SQL statement behind: a portal in a non-"sql" language (cypher/gremlin/graphql) and a
      // catalog query whose filters are bound parameters both arrive here with no statement and no columns,
      // and both do produce rows.
      if (portal.isExpectingResult && !portal.executed && !portal.ignoreExecution) {
        // Runs the query now and answers from the rows it actually produced - the truthful answer, and the
        // only one available for a language whose columns no schema resolution can name ahead of execution.
        // Guarded on !executed so a second Describe('P') on the same portal (or one arriving after an Execute
        // already ran it) reuses the materialized result instead of running it again: issue #6458's follow-up
        // Execute(s) depend on this same fullResultSet being run exactly once.
        try {
          beginImplicitTransactionBlock(portal, portalName);
          final Map<String, PostgresType> fixedColumns = fixedColumnsOf(portal, true);
          if (fixedColumns != null)
            // A projection of declared properties names its columns from the schema (issue #6659): the statement is
            // run, as a Describe('P') always runs it, but no row is read until an Execute asks for it
            try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit()) {
              openPortalCursor(portal, fixedColumns);
            }
          else
            // Materializes the whole result now (issue #6458): Describe needs every row's columns, not just the
            // first, to catch a property that only shows up on a later row (documents can be sparse) - and the
            // portal keeps this list so the Execute(s) that follow slice it by their own row-limit instead of
            // re-running the statement or losing what Describe already had to read. Bounded by the same cap as
            // the simple-query path (issue #7034): the portal's row limit bounds what each Execute SENDS, not
            // what is held here. Marked executed only once the rows are held, so a refused portal is not left
            // looking like a drained one.
            // The query admission slot (issue #9518) covers the query and its column resolution, which may replay the query for an
            // empty result, and goes back before anything is written to the client
            try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit();
                final RunningStatement ignoredStatement = startStatement(portal.language, portal.query)) {
              materializePortal(portal);
              portal.executed = true;
              if (!isRowlessWrite(portal.sqlStatement))
                resolvePortalColumns(portal, true);
            }
          if (isRowlessWrite(portal.sqlStatement))
            // PostgreSQL describes a write with no RETURN as NoData, and Execute answers it with a bare tag (issue #11017)
            writeNoData();
          else {
            answerWithColumns(portal);
            portal.rowsDescribed = true;
            rememberDescribedLayout(portal);
          }
        } catch (final PostgresProtocolException e) {
          throw e;
        } catch (final Exception e) {
          // The one reply Describe is owed is an ErrorResponse here; the client discards everything up to its
          // Sync, exactly as after a failed Execute. Without it the refusal (or any other failure of the query)
          // reached the server log only and the client waited for a RowDescription that never came.
          setExtendedProtocolError();
          writeError(ERROR_SEVERITY.ERROR, statementErrorMessage("executing", e, portal.language, portal.query), sqlStateFor(e));
        } finally {
          CommandTimeoutOverride.clear();
        }
      } else if (portal.isExpectingResult && portal.columns != null && !isRowlessWrite(portal.sqlStatement)) {
        // Already materialized: a synthetic answer fixed at PARSE (SHOW/system/catalog), or a portal a
        // previous Describe/Execute already ran. Its columns are answered as they stand rather than
        // re-derived: the rows they came from cannot have changed - the portal is run exactly once - so a
        // rescan of fullResultSet could only produce the same map, and where it would NOT, it would be
        // wrong to: a shape promised by an earlier Describe('S') (portal.columnsDescribed) is a contract
        // executeCommand() already refuses to re-derive, since a schemaless property can type differently
        // per row and a client that negotiated binary transfer off the promise cannot have it swapped
        // underneath (issue #6725).
        answerWithColumns(portal);
        portal.rowsDescribed = true;
      } else
        // In practice SAVEPOINT/RELEASE/SET and BEGIN/COMMIT/ROLLBACK (issues #6930, #7905): they are the
        // portals that carry no statement, never produce a result, and never get columns - ROLLBACK TO used to
        // be one of them too, but fails at Parse instead since issue #7846, so it never reaches here. An
        // INSERT/UPDATE/DELETE does NOT land here - it is run by the first arm and announced under whatever
        // columns its rows carried, empty ones included, exactly like the {cypher} write with no RETURN. The arm is kept
        // general rather than written as `ignoreExecution` because it is also the backstop that keeps the
        // reply count right: whatever state a portal reaches Describe in, it leaves with exactly one answer.
        writeNoData();
    } else if (type == 'S') {
      // Describe Statement: send ParameterDescription followed by RowDescription/NoData
      // This tells the client how many parameters the prepared statement expects
      writeParameterDescription(portal);

      // Now send RowDescription or NoData
      // For SELECT queries, we need to determine the columns from the type schema
      if (portal.isExpectingResult && portal.columns == null) {
        if (!portal.catalogQuery)
          portal.columns = getColumnsFromQuerySchema(portal.query, portal.sqlStatement);
        else {
          // A catalog query whose filters are bound parameters is answered at Execute, but the columns are those of
          // the emulated catalog relation whatever the filter values are, so they can be named now (issue #8379)
          try {
            portal.columns = describeCatalogColumns(portal.query);
          } catch (final Exception e) {
            // Evaluating the catalog is a statement: one that is not admitted, or is stopped, is answered with the error
            setExtendedProtocolError();
            writeError(ERROR_SEVERITY.ERROR, clientMessage("Error on describing query: " + e.getMessage(), e), sqlStateFor(e));
            return;
          }
        }
      }

      if (portal.columns != null && !portal.columns.isEmpty()) {
        writeRowDescription(portal.columns);
        // This IS the statement-level contract executeCommand() must honor for every future Bind/Execute of
        // this statement, whatever row each one actually returns (issue #6725) - unlike portal.columns being
        // non-null for some other reason (a catalog answer recomputed per-Bind, or bindCommand()'s fallback
        // onto an already-executed portal), which carries no such promise.
        portal.columnsDescribed = true;
        portal.describedNoData = false;
      } else {
        // No columns can be named before the statement runs: a write with no RETURN (which PostgreSQL answers with
        // NoData too) or a statement whose shape only its execution reveals (a non-SQL language). NoData is a promise
        // that no result set follows, and Execute keeps it (issue #8379): see answerDescribedNoData().
        portal.describedNoData = true;
        writeNoData();
      }
    } else
      throw new PostgresProtocolException("Unexpected describe type '" + type + "'");
  }

  /**
   * A client that describes a NAMED statement through a portal may keep that description for the statement and apply
   * it to every later Bind/Execute without describing again, which is what pgjdbc does from its prepareThreshold-th
   * execution on (issue #9009). The layout just announced is therefore recorded as the statement's own, so the later
   * portals serialize their rows under it instead of under the columns of whichever rows they return. Only such a client's
   * description promises a layout every record fits, and only it is recorded ({@link #mayKeepDescribedLayout}). The portal of a
   * statement prepared on its own was typed from its own rows (v as an int4, say), which is no promise for the next portal's
   * rows: recorded, it would hold a later 5000000000, bool or list to that int4 and a later Describe('S') would announce it
   * (issue #11838). Such a statement's later portals are described again, each from its own rows.
   */
  private static void rememberDescribedLayout(final PostgresPortal portal) {
    final PostgresPortal statement = portal.statement;
    if (!mayKeepDescribedLayout(portal) || statement.columnsDescribed || portal.catalogQuery || portal.columns == null
        || portal.columns.isEmpty())
      return;
    // a copy: the portal keeps adjusting its own map, the statement's layout is a promise that must not move
    statement.columns = new LinkedHashMap<>(portal.columns);
    statement.columnsDescribed = true;
  }

  /**
   * Answers a {@code Describe('P')} on a portal whose result is already materialized, under the columns
   * {@link #resolvePortalColumns} named for it.
   * <p>
   * <b>An empty column set is announced as a zero-field {@code RowDescription}, not as {@code NoData}</b>,
   * and that is deliberate. {@code NoData} promises the portal will return no result set at all, which
   * pgjdbc holds it to: {@code executeQuery()} on a portal described that way throws "No results were
   * returned by the query" rather than yielding an empty result. Only two things reach here with no column
   * to name - a command with nothing to return ({@code {cypher} CREATE (n)}) and a query whose rows simply
   * did not match, an unmodelled catalog relation included (issue #6412, pinned by
   * {@code PostgresCatalogIT.anUnmodelledCatalogRelationIsDeclinedRatherThanGuessedAt}) - and for a
   * language this server does not parse, nothing distinguishes them: the row count cannot, since both come
   * back empty, and the query text cannot without a parser per language. Announcing an empty result set is
   * the answer that is merely uninformative for the first and correct for the second; {@code NoData} would
   * be correct for the first and would BREAK the second.
   */
  private void answerWithColumns(final PostgresPortal portal) {
    writeRowDescription(portal.columns, portal.resultFormats);
  }

  /**
   * Runs a portal's query, whichever of the three forms PARSE left it in, and returns its result set.
   * <p>
   * Shared by {@code Describe('P')} and {@code Execute} so a portal is run exactly once no matter which of
   * the two reaches it first (issue #6996): the other finds {@code portal.executed} already true and reads
   * what this left behind. Before the split existed, Describe could only run the parsed-SQL form, so a portal
   * in another language had no columns to announce and was answered with nothing at all.
   */
  private ResultSet runPortalQuery(final PostgresPortal portal) {
    publishStatementTimeout();
    if (portal.catalogQuery) {
      // Deferred from parseCommand because the query's filters are bound parameters (issue #6412).
      final CatalogAnswer catalogAnswer = handleCatalogQuery(portal.query, getParams(portal));
      // A Describe('S') already announced the columns, and the rows are encoded from what the client was told
      if (catalogAnswer != null && !portal.columnsDescribed)
        portal.columns = catalogAnswer.columns();
      return new IteratorResultSet(
          (catalogAnswer != null ? catalogAnswer.rows() : Collections.<Result>emptyList()).iterator());
    }

    if (portal.sqlStatement == null)
      // No parsed statement: a non-"sql" language (cypher/gremlin/graphql) goes straight to its own engine.
      return database.command(portal.language, toEngineText(portal.language, portal.query), server.getConfiguration(),
          getParams(portal));

    final Object[] parameters = portal.parameterValues != null ? portal.parameterValues.toArray() : new Object[0];
    final long metricsStart = QueryMetricsRecorder.Holder.startNanos();
    try {
      return executeParsed(portal.sqlStatement, portal.language, portal.query, parameters);
    } finally {
      QueryMetricsRecorder.Holder.record(metricsStart, database.getName(), portal.language, "command");
    }
  }

  /**
   * Runs a statement the extended protocol already parsed. Locally through the parsed statement, which saves parsing
   * it again, except on an HA follower for a statement the leader must run: that one goes through
   * {@code database.command(...)}, whose replicated implementation forwards it to the leader exactly as it does for
   * the same text sent over the simple query protocol (issue #9954). Executed here instead, a write committed through
   * Raft from the follower and a schema change was refused by the follower's schema layer, so the same statement
   * succeeded or failed on a follower depending only on the driver's query mode.
   */
  private ResultSet executeParsed(final Statement statement, final String language, final String text, final Object[] parameters) {
    if (mustForwardToTheLeader(statement))
      // The text is parsed again there, out of the engine's statement cache, a cost only a follower's write pays. The
      // replicated command() re-checks leadership itself, so a node that became the leader meanwhile runs it locally.
      return database.command(language, toEngineText(language, text), server.getConfiguration(), parameters);
    return statement.execute(database, parameters, createCommandContext());
  }

  /**
   * A DDL statement is always forwarded from a follower: the schema is non-transactional and only the leader may change
   * it. A non-idempotent statement is forwarded only outside an explicit transaction block. Inside one it runs in the
   * follower's own transaction, which commits through Raft at COMMIT, because the forward commits it on the leader as a
   * request of its own: a ROLLBACK would not undo it and the block would not be atomic (issue #10040, where the simple
   * protocol still does that). The same holds inside the implicit block of a pipeline declared one block
   * ({@link #keepTheBlocksWritesOnThisReplica(String)}), which its Sync commits or discards as a whole (issue #13760).
   */
  private boolean mustForwardToTheLeader(final Statement statement) {
    if (!statement.isDDL() && (statement.isIdempotent() || explicitTransactionStarted || runsInABlockOfSeveralStatements()))
      return false;
    return isHAFollower();
  }

  /** True when the connection's transaction ends as one block of several statements. See {@link TransactionContext#isEndedAsOneBlock()}. */
  private boolean runsInABlockOfSeveralStatements() {
    return database.isTransactionActive() && ((DatabaseInternal) database).getTransaction().isEndedAsOneBlock();
  }

  /** True when this connection's database is replicated and this server is not its leader. */
  private boolean isHAFollower() {
    if (database instanceof HAReplicatedDatabase replicated)
      return !replicated.isLeader();
    if (database instanceof DatabaseInternal internal && internal.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase replicated)
      return !replicated.isLeader();
    return false;
  }

  /**
   * A projection ({@code SELECT u FROM T}) returns rows that are not elements, so {@code getColumns} cannot tell an
   * undeclared property from a computed value by the row alone. The statement can: a projected plain property that the
   * target type does not declare is held to the text layout like the same property of a whole record (issue #9009).
   */
  private static void stabilizeProjectedUndeclaredColumns(final Statement statement, final DocumentType targetType,
      final Map<String, PostgresType> columns) {
    if (targetType == null || columns == null || !(statement instanceof SelectStatement select) || select.getProjection() == null
        || select.getProjection().getItems() == null)
      return;

    for (final ProjectionItem item : select.getProjection().getItems()) {
      final Expression expression = item.getExpression();
      if (item.isAll() || item.exclude || expression == null || !expression.isBaseIdentifier())
        continue;
      final String alias = item.getProjectionAliasAsString();
      final PostgresType type = alias != null ? columns.get(alias) : null;
      if (type != null && targetType.getPolymorphicPropertyIfExists(expression.getDefaultAlias().getStringValue()) == null)
        columns.put(alias, PostgresType.stableTypeForUndeclared(type));
    }
  }

  /**
   * True when the client may keep the description of this portal for every later portal of its statement, executed with no
   * Describe of its own: pgjdbc from its prepareThreshold-th execution, Npgsql's auto-prepare. Both prepare a statement in the
   * exchange that first runs it, Parse, Bind, Describe('P') and Execute before one Sync, and so does node-postgres for a named
   * query, which describes every portal but cannot be told apart from them. A row type promised to them for an undeclared
   * property must hold for the rows of every later execution, whatever its parameters, which only text does (issue #9009): a
   * schemaless property can hold an int4 in one record and an int8, a float8, a bool or a list in the next, and a 0A000 there,
   * which only pgjdbc outside a transaction block answers by preparing again, failed every other client (issue #11838).
   * <p>
   * A statement prepared on its own, Parse (and maybe Describe('S')) then Sync, is described portal by portal from the rows, as
   * the unnamed statement is: its client - libpq's PQexecPrepared, psycopg, pgx's ExecPrepared - describes each portal it runs,
   * and the clients that keep one description for it (pgx's statement cache, Npgsql's Prepare(), asyncpg, tokio-postgres) keep
   * the answer to that Describe('S'), which names the columns from the schema, undeclared properties as text, and which every
   * later portal is held to ({@link PostgresPortal#columnsDescribed}).
   * <p>
   * <b>What a wrong guess costs.</b> The wire does not say what a client does with a description, so the split can be wrong in
   * two directions:
   * <ul>
   * <li>A client that describes every portal is taken for one that keeps the first answer: node-postgres's named query, libpq in
   * pipeline mode (psycopg's pipeline can put Parse and the first Bind before one Sync), a preparing exchange whose Bind an
   * earlier error had the server skip (the flag is set before the skip, so it counts), a Bind sent before the Sync of its Parse
   * for any other reason. The cost is the #9009 layout: an undeclared property read as text where a native type was possible.
   * Text carries every value, so this never fails and never misreads a value, and it is what main answered for every named
   * statement.</li>
   * <li>A client that keeps one portal's description is taken for one that describes every portal: it would have to Parse
   * and Sync on its own, describe a portal, then run later portals with no Describe of their own and decode them with that
   * first answer. No driver known to do so: libpq always describes the portal it runs, and the drivers that keep a description
   * either take it from Describe('S') (pinned to the schema, above) or prepare in the exchange that runs the statement (pgjdbc,
   * Npgsql). Such a client would get each later portal under its own rows' types and could fail to decode one whose types
   * changed: that direction is not covered, and no layout chosen at the first Describe('P') could cover it without giving up
   * native types for libpq, since the two send the same messages until the later Execute.</li>
   * </ul>
   * The flag is settled by the first Bind of the exchange that parsed the statement, before that Bind's portal can be
   * described, and a later exchange never changes it: every portal of one statement is classified the same way.
   */
  private static boolean mayKeepDescribedLayout(final PostgresPortal portal) {
    return portal.statement != null && portal.statement.namedStatement && portal.statement.preparedWhileRunning;
  }

  /**
   * Resolves the columns a materialized portal must be announced under, from the rows it actually produced.
   * A catalog answer keeps its own columns, which are fixed by the catalog table being emulated rather than
   * by whichever rows happened to match; a query that came back empty falls back to the schema, so a client
   * probing a shape with {@code WHERE 1=0} or {@code LIMIT 0} still gets a typed result set.
   *
   * @param announced true when these columns are about to be sent to the client in a RowDescription (Describe 'P'). The
   *                  undeclared properties are then held to the layout every record fits (issue #9009) when the client may
   *                  keep that description for the statement's later portals: see {@link #mayKeepDescribedLayout}.
   *                  Otherwise, and on an Execute, which announces nothing, the columns are typed from the rows themselves,
   *                  as the unnamed statement's are (issue #11838).
   */
  private void resolvePortalColumns(final PostgresPortal portal, final boolean announced) {
    final List<Result> rows = portal.fullResultSet != null ? portal.fullResultSet : Collections.emptyList();
    final boolean stableLayout = announced && mayKeepDescribedLayout(portal);
    if (!portal.catalogQuery || portal.columns == null)
      portal.columns = getColumns(rows, resolveQueryTargetType(portal), resolveAliasToSourceProperty(portal), stableLayout);
    if (!portal.catalogQuery)
      applyDeclaredColumns(portal.sqlStatement, rows, portal.columns);
    if (stableLayout && !portal.catalogQuery)
      stabilizeProjectedUndeclaredColumns(portal.sqlStatement, resolveQueryTargetType(portal), portal.columns);
    if (portal.columns.isEmpty() && rows.isEmpty()) {
      final Map<String, PostgresType> schemaColumns = resolveEmptyResultSchemaColumns(portal.query, portal.language,
          getParams(portal), portal.sqlStatement);
      if (schemaColumns != null)
        portal.columns = schemaColumns;
    }
  }

  private void executeCommand(final long messageBodyLength) {
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    PostgresPortal portal = null;
    try {
      final long deserStart = System.nanoTime();
      // The name is held to the message as every other field is (issue #15572): the row limit takes the last 4 bytes
      final String portalName = readLastString(messageBodyLength - 4, "execute");
      if (portalName == null)
        return;
      final int limit = (int) channel.readUnsignedInt();
      profile.addDeserializationNanos(System.nanoTime() - deserStart);

      if (skipUntilSync)
        return;

      if (errorInTransaction) {
        final PostgresPortal abortedPortal = getPortal(portalName, false);
        if (endsTransactionBlock(abortedPortal)) {
          // A portal bound from a COMMIT/ROLLBACK/END, parsed in this block or long before it (issue #8029): the latter is what a
          // client statement cache sends - pgjdbc once prepareThreshold promotes ROLLBACK, libpq's PQexecPrepared -
          // and the one statement class PostgreSQL still runs in an aborted block. Refusing it wedged the session
          // in 'E' for good. Ended exactly as queryCommand() ends an aborted block: a COMMIT of
          // it is a ROLLBACK, tagged ROLLBACK. The tag is written here rather than rewritten into portal.query so
          // the prepared statement the portal came from keeps answering COMMIT once the session is healthy again.
          portal = abortedPortal;
          rollbackActiveTransaction();
          sessionSettings.rollback();
          endTransactionBlockState();
          // Consumed, as applyTransactionControl() consumes it: re-Executing this portal must not end the next block.
          abortedPortal.transactionControl = null;
          writeCommandComplete("ROLLBACK", 0);
          return;
        }
        // Same as describeCommand above: refused, not swallowed. The portal may well still be registered from
        // before the failure, and running it would execute a statement the client was told the block refuses.
        refuseInAbortedTransaction();
        return;
      }

      // Do NOT remove the portal here (issue #6458): a limit-hit Execute suspends rather than finishes, and
      // the follow-up Execute the client sends to continue fetching looks this same portal name up again.
      // The portal is discarded by an explicit Close ('C') message, by a later Bind reusing the name
      // (closeCommand()/bindCommand()), or with the transaction block it was bound in (issue #8212).
      portal = getPortal(portalName, false);
      if (portal == null) {
        // Not NoData: that is a Describe-only reply, never a legal answer to Execute (issue #8211)
        refuseMissingPortal(portalName);
        return;
      }
      if (!usePortal(portal))
        return;
      statementConformingStrings = portal.standardConformingStrings;

      if (DEBUG)
        LogManager.instance()
            .log(this, Level.INFO, "PSQL: execute (portal=%s) (limit=%d)-> %s (thread=%s)", portalName, limit, portal,
                Thread.currentThread().threadId());

      // Not "apply, then decide": applyTransactionControl() clears the marker it acted on, so a guard inside
      // beginImplicitTransactionBlock() reading portal.transactionControl afterwards would never see one.
      if (!applyTransactionControl(portal))
        beginImplicitTransactionBlock(portal, null);
      // A SET is applied here and not at Parse (issue #8135), for the same reason as the transaction control above.
      applyPendingSetting(sessionSettings, portal);
      if (portal.sessionCommand != null) {
        applySessionCommand(portal.sessionCommand);
        portal.sessionCommand = null;
      }

      if (portal.emptyQuery)
        // An empty statement has no command tag: EmptyQueryResponse takes the place of CommandComplete (issue #11028)
        emptyQueryResponse();
      else if (portal.ignoreExecution)
        // SAVEPOINT/RELEASE/SET and BEGIN/COMMIT/ROLLBACK never produce rows: Execute must answer
        // CommandComplete, not NoData - NoData ('n') is a Describe-only reply and is never a legal answer to
        // Execute (issue #6930). The tag comes from portal.query, so PostgresCommandTag spells it BEGIN/COMMIT/ROLLBACK
        // exactly as it did when these three carried an empty result set instead (issue #7905). ROLLBACK TO
        // used to be one of these too, but fails at Parse instead since issue #7846, so it never reaches here.
        writeCommandComplete(portal.query, 0);
      else if (portal.copyStatement != null) {
        // COPY ... TO STDOUT (issue #7188): the rows go out as CopyData, and there is nothing to slice by the
        // Execute row-limit - PostgreSQL ignores it for COPY too. A COPY portal runs once; PostgreSQL refuses to
        // run a completed one again, and so does this.
        if (portal.executed)
          writeError(ERROR_SEVERITY.ERROR, "portal already executed: a COPY cannot be run twice", "34000");
        else {
          portal.executed = true;
          final int rows = copyOut(portal.copyStatement, portal.language, getParams(portal), portal.sqlStatement, profile);
          writeCommandComplete("COPY", rows);
        }
      } else {
        if (portal.showName != null && portal.resultCursor == 0)
          // SHOW answers the value as it stands at THIS Execute, as PostgreSQL does, not the one fixed at Parse. Only
          // until its first row has gone out: a fetch-size cursor continuing a suspended SHOW ALL must keep slicing
          // the answer it started on, and a drained one must stay drained (issue #8708)
          holdRows(portal, showResultSet(portal.showName));
        else if (portal.catalogAnsweredAtParse && portal.resultCursor == 0) {
          // The same for a catalog query answered at Parse: the schema as it stands at THIS Execute, not the one a named
          // prepared statement saw at Parse, in both directions (a type created or dropped since). The columns are those
          // of the emulated relation whatever the rows are, so the ones Parse (or a Describe) fixed stay (issue #10922)
          final CatalogAnswer fresh = handleCatalogQuery(portal.query);
          // A query that is no longer recognised keeps the answer Parse gave it, as before this refresh existed
          if (fresh != null)
            holdRows(portal, fresh.rows());
        }
        final Map<String, PostgresType> fixedColumns = portal.executed || !portal.isExpectingResult ? null : fixedColumnsOf(portal, false);
        if (fixedColumns != null) {
          // Its columns are known before its rows (issue #6659): run as a live cursor that each Execute pulls only the
          // rows it asks for from, rather than read whole now
          final long engineStart = System.nanoTime();
          try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit()) {
            openPortalCursor(portal, fixedColumns);
          }
          profile.addEngineNanos(System.nanoTime() - engineStart);
        } else if (!portal.executed) {
          final long engineStart = System.nanoTime();
          if (portal.isExpectingResult) {
            // Materializes the whole result now (issue #6458), the same way Describe('P') does: a client that
            // never Described this portal first (it already knows the row shape) reaches this branch instead,
            // and every Execute on this portal from here on - including this one - slices fullResultSet by its
            // own row-limit below rather than re-running the statement. Bounded by the same cap as the
            // simple-query path (issue #7034): the Execute's own row limit bounds what is SENT, not what is
            // held here.
            // The query admission slot (issue #9518) covers the query and its column resolution, as in Describe
            try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit();
                final RunningStatement ignoredStatement = startStatement(portal.language, portal.query)) {
              materializePortal(portal);
              portal.executed = true;
              profile.addEngineNanos(System.nanoTime() - engineStart);
              // Execute never answers with a RowDescription (issue #8244): PostgreSQL's protocol reserves it for
              // Describe, and a client that bound a statement it already knows the shape of sends Bind/Execute/Sync
              // with no Describe - pgjdbc once prepareThreshold promotes a statement - and reads a RowDescription it
              // did not ask for as the answer to a Describe it never sent, which desynchronizes the connection. The
              // columns are still resolved here, since the data rows are encoded from them. portal.columnsDescribed
              // means a real Describe('S') already told the client this exact shape/OIDs - and, for a schemaless
              // type, a client that negotiated binary transfer off that promise cannot have it silently swapped for a
              // differently-typed one here (issue #6725): keep the promised columns.
              if (!portal.columnsDescribed) {
                final long serStart = System.nanoTime();
                resolvePortalColumns(portal, false);
                profile.addSerializationNanos(System.nanoTime() - serStart);
              }
            }
          } else {
            try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit();
                final RunningStatement ignoredStatement = startStatement(portal.language, portal.query)) {
              runPortalQuery(portal);
            }
            portal.executed = true;
            profile.addEngineNanos(System.nanoTime() - engineStart);
          }
        }

        if (portal.streamed) {
          executeFromCursor(portal, limit, profile);
          return;
        }

        // A write with no RETURN is answered as PostgreSQL does on every path, whatever Describe preceded this Execute
        // (issue #11017): no DataRow, and a tag carrying the number of records it changed
        if (portal.isExpectingResult && portal.fullResultSet != null && isRowlessWrite(portal.sqlStatement)) {
          answerRowlessWrite(portal);
          return;
        }

        if (portal.promisedNoData() && portal.isExpectingResult && portal.fullResultSet != null && !portal.fullResultSet.isEmpty()) {
          answerDescribedNoData(portal);
          return;
        }

        // Computes this Execute's slice of the portal's materialized result (issue #6458). Runs on every
        // Execute, not only the one that just populated fullResultSet above: a follow-up Execute continuing a
        // previously suspended fetch reaches here with portal.executed already true and fullResultSet already
        // populated - by this same method on an earlier call, or by describeCommand() - and only needs the
        // next slice, never a re-run of the statement.
        if (portal.drained) {
          // Its rows were let go once the last one was sent: no row is sent twice
          portal.cachedResultSet = Collections.emptyList();
          portal.suspended = false;
        } else if (portal.isExpectingResult && portal.fullResultSet != null) {
          final int total = portal.fullResultSet.size();
          final int start = portal.resultCursor;
          final int end = limit > 0 ? Math.min(start + limit, total) : total;
          portal.cachedResultSet = portal.takeRows(start, end);
          portal.resultCursor = end;
          // The protocol allows exactly one terminator after the data rows: PortalSuspended when this slice
          // stopped on the row-limit with rows still left, CommandComplete once the portal is fully drained.
          portal.suspended = limit > 0 && end < total;
        }

        if (portal.isExpectingResult && portal.cachedResultSet != null && !portal.cachedResultSet.isEmpty()) {
          final long serStart = System.nanoTime();
          // Query returned results - send them
          final Map<String, PostgresType> dataRowColumns = getColumns(portal.cachedResultSet, resolveQueryTargetType(portal),
              resolveAliasToSourceProperty(portal));

          if (DEBUG)
            LogManager.instance().log(this, Level.INFO,
                "PSQL: executeCommand columns - portal.columns=%s, dataRowColumns=%s, resultSize=%d (thread=%s)",
                portal.columns != null ? portal.columns.keySet() : "null",
                dataRowColumns.keySet(),
                portal.cachedResultSet.size(),
                Thread.currentThread().threadId());

          // A portal materialized before this Execute (a SHOW/system/catalog answer fixed at Parse, or one a
          // Describe('P') ran) already carries its columns; a RowDescription is never sent from here (issue #8244).
          if (portal.columns == null)
            portal.columns = dataRowColumns;

          // Verify column count matches what was sent in RowDescription
          if (portal.columns != null && portal.columns.size() != dataRowColumns.size()) {
            // Column count mismatch - use the original columns from DESCRIBE
            // This can happen if sample query returned different properties than actual query
            if (DEBUG)
              LogManager.instance().log(this, Level.WARNING,
                  "PSQL: Column count mismatch - RowDesc=%d, DataRow=%d (thread=%s)",
                  portal.columns.size(), dataRowColumns.size(), Thread.currentThread().threadId());
          }

          // Use the columns that were sent in RowDescription for consistency
          final Map<String, PostgresType> columnsToUse = portal.columns != null ? portal.columns : dataRowColumns;
          writeDataRows(portal.cachedResultSet, columnsToUse, portal.resultFormats);
          // Exactly one terminator after the data rows (issue #6458), never both, and always after the rows
          // rather than before them: PortalSuspended when this slice stopped short of fullResultSet with the
          // row-limit reached, CommandComplete once the portal is fully drained - tagged with resultCursor,
          // the running total across every slice this portal has sent (matching PostgreSQL's own convention),
          // when this portal is the paginated fullResultSet-backed kind. Every portal that produces rows is that
          // kind, including the ones answered at Parse (SHOW, system and catalog answers, issue #8708).
          if (portal.suspended)
            portalSuspendedResponse();
          else
            writeCommandComplete(portal.sqlStatement, portal.query, portal.resultCursor);
          profile.addSerializationNanos(System.nanoTime() - serStart);
        } else {
          final long serStart = System.nanoTime();
          // Query doesn't return data (INSERT/UPDATE/DELETE without RETURNING) or empty result
          final int affectedRows = portal.cachedResultSet != null ? portal.cachedResultSet.size() : 0;
          writeCommandComplete(portal.sqlStatement, portal.query, affectedRows);
          profile.addSerializationNanos(System.nanoTime() - serStart);
        }
        portal.cachedResultSet = null;
        if (portal.fullResultSet != null && !portal.suspended)
          portal.drain();
      }
    } catch (final PostgresCopyStatement.CopyException e) {
      setExtendedProtocolError();
      writeError(ERROR_SEVERITY.ERROR, e.getMessage(), e.sqlState);
    } catch (final Exception e) {
      setExtendedProtocolError();
      writeError(ERROR_SEVERITY.ERROR,
          statementErrorMessage("executing", e, portal != null ? portal.language : null, portal != null ? portal.query : null),
          sqlStateFor(e));
    } finally {
      CommandTimeoutOverride.clear();
      if (portal != null)
        recordPostgresProfile(profile, portal.language, portal.query);
      QueryProfile.popCurrent();
    }
  }

  /**
   * Answers an Execute of a write with no RETURN clause (issues #8379, #11017): PostgreSQL's own exchange, a
   * CommandComplete tagged with the number of records the statement changed and no DataRow. ArcadeDB answers such a
   * write with the records (or the count) it wrote, which only echo the write: a client that described the statement
   * rather than the portal - asyncpg, npgsql, pgx - has no column list to decode them with, and one that described the
   * portal or nothing at all (pgjdbc) reads them as a result set where {@code executeUpdate()} expects none.
   */
  private void answerRowlessWrite(final PostgresPortal portal) {
    if (portal.affectedRecords < 0) {
      portal.resultCursor = portal.fullResultSet.size();
      portal.suspended = false;
      portal.affectedRecords = affectedRecords(portal.sqlStatement, portal.fullResultSet);
      portal.drain();
    }
    writeCommandComplete(portal.sqlStatement, portal.query, portal.affectedRecords);
  }

  /**
   * Answers an Execute whose statement a {@code Describe('S')} announced with {@code NoData}, but which produced rows
   * (issue #8379) and is not a write with no RETURN clause, which {@link #answerRowlessWrite} answers. A DataRow is only
   * legal after a RowDescription, Execute never sends one (issue #8244), and a client that described the statement
   * rather than the portal has no column list or type OIDs to decode them with, so the statement really returns a result
   * set its Describe could not name: refused with an error rather than answered with rows no RowDescription announced,
   * which no client can decode. Describing the portal instead ({@code Describe('P')}, what pgjdbc and libpq send) runs
   * it first and names the columns it produced.
   */
  private void answerDescribedNoData(final PostgresPortal portal) {
    final int rows = portal.fullResultSet.size();
    portal.resultCursor = rows;
    portal.suspended = false;
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.ERROR, "The statement was described as returning no rows because its columns cannot be determined "
        + "before it runs, but it returned " + rows + " row(s): describe the portal (Describe 'P') to receive its row description",
        "0A000"); // feature_not_supported
  }

  /**
   * The affected-record count a row-less write's CommandComplete tag carries: an UPDATE or DELETE with no RETURN answers
   * one row carrying the {@code count} of records it changed (zero included), every other write one row per record.
   */
  private static int affectedRecords(final Statement statement, final List<Result> rows) {
    if ((statement instanceof UpdateStatement || statement instanceof DeleteStatement) && rows.size() == 1
        && rows.getFirst().getProperty("count") instanceof Number count)
      return count.intValue();
    return rows.size();
  }

  /**
   * True for a SQL statement whose result PostgreSQL would not return as a result set: one whose rows only acknowledge what it
   * did ({@link Statement#returnsAcknowledgementOnly()}). INSERT, UPDATE, DELETE and CREATE VERTEX/EDGE with no RETURN clause
   * (issue #11017), every schema change (issue #11312), DEFINE FUNCTION, DELETE FUNCTION, SLEEP and LOCK (issue #11385): NoData to
   * a Describe, no DataRow, a tag. Their rows reached the client as a result set, which pgjdbc's {@code executeUpdate()} refuses
   * ("A result was returned when none was expected"), and after a Describe('S') answered NoData, as the refusal of a statement
   * the engine had already run.
   * <p>
   * Decided by the statement itself rather than by a list of classes kept here: the list was written for the writes and the
   * {@code DDLStatement} subclasses, and a function-library change, which is neither, was answered like a query (issue #11385).
   */
  static boolean isRowlessWrite(final Statement statement) {
    return statement != null && statement.returnsAcknowledgementOnly();
  }

  private CommandContext createCommandContext() {
    final BasicCommandContext commandContext = new BasicCommandContext();
    commandContext.setDatabase(database);
    commandContext.setConfiguration(server.getConfiguration());
    return commandContext;
  }

  private void queryCommand(final long messageBodyLength) throws IOException {
    if (skipUntilSync) {
      // A 'Q' interleaved into an extended-protocol pipeline that failed and has not reached its Sync yet (issue
      // #8175). PostgreSQL's backend loop drops every message but Sync and Terminate while ignore_till_sync is set,
      // 'Q' included: the message is read, nothing runs and nothing is answered, not even a ReadyForQuery. Running
      // it here let a COMMIT persist the block the Sync is about to discard, and an ordinary statement execute and
      // be acknowledged inside it. The body is consumed so the next message is read from its own boundary; the
      // Sync that follows rolls the block back and, for an explicit block, leaves errorInTransaction to it.
      // Discarded by its declared length, without looking inside it (issue #15572): nothing reads the text, a
      // statement longer than the buffer must be discarded like any other, and looking for a terminator would read
      // into the messages behind a text that has none, or stop short of the end of one that has it early.
      readBytes(messageBodyLength);
      return;
    }

    final long deserStart = System.nanoTime();
    try {
      final List<String> statements;
      try {
        final String text = readSimpleQueryText(messageBodyLength);
        if (text == null) {
          // The whole message has been read, so the connection is still in step with the client and stays usable
          if (statementTextTooLong)
            // Well formed, and longer than a statement may be
            failSimpleQuery("the statement text is " + statementTooLongMessage(), SQLSTATE_PROGRAM_LIMIT_EXCEEDED);
          else
            // Answered as PostgreSQL answers pq_getmsgstring()/pq_getmsgend(), an ERROR the session survives
            failSimpleQuery("invalid message format: the query text is not terminated at the end of the message", "08P01");
          return;
        }
        // Once for the whole message, as PostgreSQL reads it: a SET in it changes how the next message is read
        statementConformingStrings = sessionSettings.standardConformingStrings();
        statements = splitSimpleQuery(text);
      } catch (final Exception e) {
        failSimpleQuery(clientMessage("Error on executing query: " + e.getMessage(), e), sqlStateFor(e));
        return;
      }

      final int count = statements.size();
      if (count <= 1) {
        executeSimpleStatement(count == 0 ? "" : statements.get(0), deserStart);
        return;
      }

      // Several statements in one message (issue #11483): run in order, each answered on its own, stopping at the first
      // error, inside ONE implicit transaction block - committed with the last statement, rolled back as a whole by an
      // error - exactly as PostgreSQL's exec_simple_query() runs them. A BEGIN among them turns the block into an
      // explicit one (the statements before it included), a COMMIT/ROLLBACK ends it and the next write opens another.
      multiStatementQuery = true;
      long statementStart = deserStart;
      for (int i = 0; i < count; i++) {
        simpleQueryBlockContinues = i < count - 1;
        if (!executeSimpleStatement(statements.get(i), statementStart))
          break;
        statementStart = System.nanoTime();
      }
    } finally {
      multiStatementQuery = false;
      simpleQueryBlockContinues = false;
      if (!explicitTransactionStarted)
        // A simple Query outside an explicit block is a transaction of its own, and the portals bound before it
        // end with it exactly as they do at a Sync (issue #8212)
        dropPortals();
      // ONE ReadyForQuery for the whole message, whatever number of statements it held
      writeReadyForQueryMessage();
    }
  }

  /**
   * The statements of a simple-query message (issue #11483). A text in SQL - no language marker, or {@code {sql}} - is
   * split on its {@code ;} separators as PostgreSQL's lexer reads them; one that selects another language is that
   * language's to read, a SQL script's or a JavaScript program's own {@code ;} included, and is handed over whole. An
   * empty list for a text with no statement at all (only separators, whitespace and comments), the empty query.
   */
  private List<String> splitSimpleQuery(final String text) {
    try {
      if (!PostgresQueryLanguages.SQL.equals(languages.select(text).language()))
        return List.of(text);
    } catch (final PostgresQueryLanguages.Refusal refusal) {
      // Refused again, and answered, by the statement itself
      return List.of(text);
    }
    return PostgresQuotedIdentifierRewriter.splitStatements(text, statementConformingStrings, QUOTED_IDENTIFIERS);
  }

  /**
   * Opens the implicit transaction block the statements of a multi-statement simple query share (issue #11483), before a
   * statement the engine runs while more statements of the same message follow it: without it every write committed its own
   * statement-level transaction, and an error in a later statement could not roll it back as PostgreSQL does. A transaction
   * already open is joined. The last statement of the message needs none - nothing after it can fail - and an explicit block
   * is open already.
   * <p>
   * Unlike {@link #beginImplicitTransactionBlock(PostgresPortal, String)} a read is not exempted: {@code isIdempotent()} classifies a
   * statement by its own syntax, so a {@code SELECT} calling a library function whose body inserts reads as a read, and its
   * write committed on its own, out of reach of the error that failed the message (#11483 review). The pipeline keeps the
   * exemption because nearly all JDBC reads arrive there; a message of several statements is rare enough that a transaction
   * around a read in it costs nothing that matters.
   */
  private void beginSimpleQueryBlock() {
    // A simple query interleaved into a pipeline's implicit block joins it, writes of the pipeline included (issue #13222)
    if (database.isTransactionActive())
      endImplicitOnceItHoldsEarlierWrites();
    if (!simpleQueryBlockContinues)
      return;
    if (!database.isTransactionActive())
      database.begin();
    // The message ends this transaction itself, with its last statement or its first error: an HA replica runs the writes
    // in it instead of forwarding each one to the leader, where it would commit out of reach of the rollback (issue #10040)
    ((DatabaseInternal) database).getTransaction().setClientManaged(true);
  }

  /**
   * Runs one statement of a simple-query message and answers it, everything but the ReadyForQuery that ends the message.
   *
   * @return false when the statement failed, so the statements after it in the same message are skipped
   */
  private boolean executeSimpleStatement(final String rawText, final long deserStart) {
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    Query query = null;
    String queryText = null;
    CatalogAnswer catalogAnswer = null;
    // HELD FROM THE MOMENT THE STATEMENT STARTS UNTIL ITS ROWS AND COLUMNS ARE RESOLVED, NOT WHILE THEY ARE WRITTEN (ISSUE #9518)
    QueryAdmissionGate.Ticket admission = null;
    // The registry entry a CancelRequest stops, over the same window as the slot (issue #9689)
    RunningStatement statement = null;
    // What the rows held until they are written are charged
    final PostgresSessionHeap.Charge rowsCharge = heap.newCharge(ROWS_OPERATION);
    try {
      queryText = normalizeStatementText(rawText);

      if (errorInTransaction) {
        profile.addDeserializationNanos(System.nanoTime() - deserStart);
        final String abortedUpperCaseText = queryText.toUpperCase(Locale.ENGLISH);
        if (isTransactionEndStatement(abortedUpperCaseText) || endsTransactionBlock(parsedTransactionControl(queryText))) {
          // Real Postgres treats a COMMIT of an aborted transaction the same as a ROLLBACK (with a
          // warning): there is nothing left to commit, so both end keywords just discard the transaction.
          rollbackActiveTransaction();
          sessionSettings.rollback();
          endTransactionBlockState();
          // The tag is always "ROLLBACK" here, even if the client sent COMMIT/END: see the comment above.
          writeCommandComplete("ROLLBACK", 0);
        } else if (isEmptyStatement(queryText)) {
          emptyQueryResponse();
        } else {
          // Every other statement is refused, not silently swallowed (issue #6457): the client needs an
          // ErrorResponse to know its statement never ran, and errorInTransaction must stay set so the
          // session remains aborted until COMMIT/ROLLBACK/END ends the block.
          writeError(ERROR_SEVERITY.ERROR, ABORTED_TRANSACTION_MESSAGE, "25P02");
          return false;
        }
        return true;
      }

      if (isEmptyStatement(queryText)) {
        profile.addDeserializationNanos(System.nanoTime() - deserStart);
        // PostgreSQL closes the transaction even for an empty query string (issue #8214)
        commitSimpleQueryTransaction();
        emptyQueryResponse();
        return true;
      }

      query = getLanguageAndQuery(queryText);
      profile.addDeserializationNanos(System.nanoTime() - deserStart);
      checkStatementLength(query);
      if (DEBUG)
        LogManager.instance().log(this, Level.INFO, "PSQL: query -> %s ", query);
      // Read before the statement runs: a DISCARD ALL or RESET in this very statement changes the timeout from the next one on
      publishStatementTimeout();

      // COPY ... TO STDOUT is answered by the protocol itself (issue #7188): its rows travel as CopyData rather than
      // DataRow, so it shares nothing below but the query inside it. Recognised ahead of everything else because
      // "COPY" is no SQL production of this server, exactly like SET/SHOW.
      if (PostgresCopyStatement.isCopy(query.query)) {
        final PostgresCopyStatement copy = PostgresCopyStatement.parse(query.query, query.language, statementConformingStrings);
        final Statement inner = "sql".equalsIgnoreCase(query.language) ? parseStatement(copy.getQuery()) : null;
        beginSimpleQueryBlock();
        final int rows = copyOut(copy, query.language, NO_PARAMETERS, inner, profile);
        // Unlike the ordinary path below, the CopyData/CopyDone are already sent when this commits, so a failed
        // commit is reported after them - the same order as PostgreSQL, whose finish_xact_command() follows DoCopy()
        commitSimpleQueryTransaction();
        writeCommandComplete("COPY", rows);
        return true;
      }

      // ROLLBACK TO <savepoint> promises to discard every write made since that savepoint, but this server has
      // no savepoint checkpoint to roll back to (issue #7846): SAVEPOINT and RELEASE below are harmless no-ops
      // (nothing is lost by accepting or discarding a marker nothing else reads), but a CommandComplete here
      // would tell the client its rollback succeeded while every write since the savepoint is still pending and
      // will be persisted by the next COMMIT. Refusing it - and aborting the transaction the same way any other
      // statement is refused once the session is aborted - is the only reply that cannot silently lose data.
      if (query.query.toUpperCase(Locale.ENGLISH).startsWith("ROLLBACK TO ")) {
        failSimpleQuery(ROLLBACK_TO_NOT_SUPPORTED_MESSAGE, PostgresCopyStatement.SQLSTATE_FEATURE_NOT_SUPPORTED);
        return false;
      }

      // Reused below for both the schema-fallback and the target-type resolution, but only set in the one
      // branch that reaches database.command(...) below: none of SET/SAVEPOINT/RELEASE/SHOW/a system query/
      // BEGIN are valid SQL productions (no bare "SET"/"SHOW" statement exists in SQLParser.g4), so parsing
      // any of them here would be a guaranteed parse-and-fail on every one of those statements - exactly the
      // ones connection setup (JDBC drivers, psql, poolers) sends most.
      Statement parsedStatement = null;

      final long engineStart = System.nanoTime();
      final ResultSet resultSet;
      // Transaction control and SET/RESET return no rows: PostgreSQL answers them with the bare CommandComplete tag. A
      // RowDescription in front of the tag, even with zero fields, makes libpq report PGRES_TUPLES_OK instead of
      // PGRES_COMMAND_OK, and a client that checks the status when it opens a transaction gives up ("Failed to begin
      // transaction"). A SET used to answer a one-row "Setting ignored" table here (issue #8306), unlike the same SET
      // on the extended protocol, and untrue since the setting is recorded (issue #8217).
      boolean answersNoRows = false;
      // The text the command tag is derived from: the statement itself, but the canonical keyword for a
      // transaction-control statement recognized through the grammar, whose text PostgresCommandTag cannot read (issue #8273)
      String commandTag = query.query;
      final String upperCaseText = query.query.toUpperCase(Locale.ENGLISH);
      final PostgresSystemQuery systemQuery = PostgresSystemQuery.parse(query.query);
      PostgresTransactionStatement transactionStatement;
      if (isSettingCommand(upperCaseText)) {
        // Throws for a SET this server cannot parse or cannot honour, which the catch arms below answer with an
        // ErrorResponse: a CommandComplete SET is only ever sent for a SET that did what it asked (issue #8392)
        applySettingCommand(query.query);
        answersNoRows = true;
        resultSet = new IteratorResultSet(Collections.emptyIterator());
      } else if ("sql".equalsIgnoreCase(query.language) && PostgresSessionCommand.isSessionCommand(upperCaseText)) {
        // DISCARD ALL is what a connection pooler runs between two client sessions (issue #9328); none of these is a
        // production of the SQL grammar, so the engine would refuse them with a parse error
        final PostgresSessionCommand sessionCommand = PostgresSessionCommand.parse(query.query);
        applySessionCommand(sessionCommand);
        commandTag = sessionCommand.tag();
        answersNoRows = true;
        resultSet = new IteratorResultSet(Collections.emptyIterator());
      } else if (upperCaseText.startsWith("SAVEPOINT ") ||
          upperCaseText.startsWith("RELEASE ")) {
        answersNoRows = true;
        resultSet = new IteratorResultSet(Collections.emptyIterator());
      } else if (systemQuery != null)
        resultSet = new IteratorResultSet(
            createResultSet(systemQuery.columnName, systemQueryValue(systemQuery.function)).iterator());
      else if (upperCaseText.startsWith("SHOW "))
        resultSet = new IteratorResultSet(showResultSet(query.query.substring(5)).iterator());
      else if ((transactionStatement = PostgresTransactionStatement.parse(upperCaseText)) != null) {
        // PostgreSQL's own spellings - START TRANSACTION, ABORT, BEGIN <modes>, AND [NO] CHAIN - none of which the SQL
        // grammar parses (issue #9631). One it cannot honor (READ ONLY, SERIALIZABLE, AND CHAIN) is refused with 0A000
        // before anything moves
        transactionStatement.checkSupported();
        applyTransactionControl(transactionStatement.control, transactionStatement.isolation);
        commandTag = transactionStatement.tag;
        answersNoRows = true;
        resultSet = new IteratorResultSet(Collections.emptyIterator());
      } else {
        // A query about the emulated system catalog, which every client sends and which ArcadeDB's own SQL
        // engine has no tables for (issue #6412).
        // The catalog is evaluated here rather than by the engine, so a statement it may answer takes its admission slot and
        // is listed before it is looked at, and keeps both when the engine runs it after all
        if (PostgresCatalog.mightBeEvaluated(query.query)) {
          admission = QueryAdmissionGate.getInstance().admit();
          statement = startStatement(query.language, query.query);
          catalogAnswer = answerCatalogQuery(query.query, NO_PARAMETERS);
        }
        if (catalogAnswer != null) {
          resultSet = new IteratorResultSet(catalogAnswer.rows().iterator());
        } else {
          parsedStatement = "sql".equalsIgnoreCase(query.language) ? parseStatement(query.query) : null;
          final PostgresPortal.TransactionControl transactionControl = transactionControlOf(parsedStatement);
          if (transactionControl != null) {
            // A spelling the exact matchers above miss but the grammar accepts - a comment, a doubled ';',
            // BEGIN ISOLATION, COMMIT RETRY (issue #8273). Executed by the engine it began/committed/rolled back
            // behind the protocol's back, so the block state and the ReadyForQuery status byte never moved.
            applyTransactionControl(transactionControl, isolationOf(parsedStatement));
            commandTag = transactionControl.name();
            answersNoRows = true;
            resultSet = new IteratorResultSet(Collections.emptyIterator());
          } else {
            beginSimpleQueryBlock();
            if (statement == null) {
              admission = QueryAdmissionGate.getInstance().admit();
              statement = startStatement(query.language, query.query);
            }
            resultSet = database.command(query.language, toEngineText(query.language, query.query), server.getConfiguration());
          }
        }
      }
      final List<Result> cachedResultSet = browseAndCacheBoundedResultSet(resultSet, rowsCharge);
      profile.addEngineNanos(System.nanoTime() - engineStart);

      final long serStart = System.nanoTime();
      // A write with no RETURN is answered with the bare tag PostgreSQL gives it, whichever path it arrives on (issue #11017)
      final boolean rowlessWrite = isRowlessWrite(parsedStatement);
      if (!answersNoRows && !rowlessWrite) {
        Map<String, PostgresType> columns = catalogAnswer != null ? catalogAnswer.columns()
            : getColumns(cachedResultSet, resolveQueryTargetType(parsedStatement), resolveAliasToSourceProperty(parsedStatement));
        if (catalogAnswer == null)
          applyDeclaredColumns(parsedStatement, cachedResultSet, columns);
        if (columns.isEmpty() && cachedResultSet.isEmpty()) {
          final Map<String, PostgresType> schemaColumns = resolveEmptyResultSchemaColumns(query.query, query.language, NO_PARAMETERS,
              parsedStatement);
          if (schemaColumns != null)
            columns = schemaColumns;
        }
        // THE SLOT GOES BACK ONCE THE COLUMNS ARE RESOLVED - THEIR PROBE MAY REPLAY THE QUERY - AND BEFORE ANY ROW IS WRITTEN
        if (admission != null)
          admission.close();
        // The entry stays when there are writes to commit: a cancel accepted meanwhile stops the commit
        if (statement != null && !database.isTransactionActive())
          statement.close();
        writeRowDescription(columns);
        writeDataRows(cachedResultSet, columns);
      }
      // Committed after the rows and before the CommandComplete, as PostgreSQL does: a commit that fails, or a row that cannot be
      // sent, is answered with an ErrorResponse, and the writes of a message that ends with one are rolled back
      commitSimpleQueryTransaction();
      // The slot of a statement that answers no row goes back here, once its writes are committed and before its tag is written
      if (admission != null)
        admission.close();
      // query.query is the language-prefix-stripped text (the tag matches bare "BEGIN"/"COMMIT"/... against it); the raw
      // queryText still carries a "{sql}" prefix when the client sends one, which the tag doesn't recognise and answers
      // with an empty command tag instead of e.g. "BEGIN". A statement the engine ran is tagged from what it parsed, not its
      // text (issue #11313); one answered with a canonical tag (transaction control, SET, a session command) keeps that tag
      writeCommandComplete(answersNoRows ? null : parsedStatement, commandTag,
          rowlessWrite ? affectedRecords(parsedStatement, cachedResultSet) : cachedResultSet.size());
      profile.addSerializationNanos(System.nanoTime() - serStart);
      return true;

    } catch (final PostgresCopyStatement.CopyException e) {
      // A COPY this server declines is not a syntax error, and the message says what to do instead.
      failSimpleQuery(e.getMessage(), e.sqlState);
    } catch (final Exception e) {
      // The statement is over: its slot goes back before the ErrorResponse is written
      if (admission != null)
        admission.close();
      failSimpleQuery(statementErrorMessage("executing", e, query != null ? query.language : null, query != null ? query.query : null),
          sqlStateFor(e));
    } finally {
      rowsCharge.release();
      if (admission != null)
        admission.close();
      if (statement != null)
        statement.close();
      CommandTimeoutOverride.clear();
      if (query != null)
        recordPostgresProfile(profile, query.language, query.query);
      else if (queryText != null && !queryText.isEmpty())
        recordPostgresProfile(profile, "sql", queryText);
      QueryProfile.popCurrent();
    }
    return false;
  }

  private void recordPostgresProfile(final QueryProfile profile, final String language, final String queryText) {
    Metrics.counter("postgres.query").increment();
    Metrics.timer("postgres.query.deserialization").record(profile.getDeserializationNanos(), TimeUnit.NANOSECONDS);
    Metrics.timer("postgres.query.engine").record(profile.getEngineNanos(), TimeUnit.NANOSECONDS);
    Metrics.timer("postgres.query.serialization").record(profile.getSerializationNanos(), TimeUnit.NANOSECONDS);

    final ServerQueryProfiler serverProfiler = server.getQueryProfiler();
    if (serverProfiler == null || !serverProfiler.isRecording())
      return;
    serverProfiler.recordQuery(database != null ? database.getName() : databaseName, language, queryText, profile, null);
  }

  private void writeReadyForQueryMessage() {
    if (fatalErrorSent)
      return;
    // PostgreSQL reports the reported parameters a statement changed right before the ReadyForQuery that ends it
    // (issue #8241): a SET, a RESET, or the ROLLBACK/COMMIT that undid a SET or ended a SET LOCAL. Every one of them at
    // startup. A single int comparison when nothing changed.
    sessionSettings.reportChanges(this::sendServerParameter);

    final byte transactionStatus;
    if (errorInTransaction)
      transactionStatus = 'E';
    else if (explicitTransactionStarted)
      transactionStatus = 'T';
    else
      transactionStatus = 'I';

    writeMessage("ready for query", () -> channel.writeByte(transactionStatus), 'Z', 5);
  }

  /**
   * Browses a bounded sample of a result set and closes it, discarding whatever is left: for the internal schema
   * probes that only need to look at a row or so and must not emit any protocol message.
   *
   * @param resultSet The result set to browse (this method closes it)
   * @param limit     Maximum number of results to cache
   */
  private List<Result> browseSample(final ResultSet resultSet, final int limit) {
    try (resultSet) {
      final List<Result> sample = new ArrayList<>(limit);
      while (sample.size() < limit && resultSet.hasNext()) {
        final Result row = resultSet.next();
        if (row != null)
          sample.add(row);
      }
      return sample;
    }
  }

  /**
   * Materializes a statement's result and closes it, refusing (rather than silently truncating) a result larger
   * than {@link GlobalConfiguration#POSTGRES_QUERY_MAX_ROWS} - and stopping the scan as soon as that is known,
   * rather than paying to read the rest of an oversized source just to reject it.
   * <p>
   * Every wire path that answers a statement goes through here: the simple-query ('Q') path, and the two
   * extended-protocol sites that materialize a portal (Describe('P') and the first Execute of a portal that was
   * never Described - issue #6458). The whole result has to be held in memory before the first row is sent on
   * either protocol: determining the row description (the union of columns and their types across
   * heterogeneous/schemaless rows) genuinely requires having seen every row, since Postgres's wire protocol fixes
   * the column set in {@code RowDescription}, sent before any {@code DataRow}. The portal's client-chosen
   * max-rows on {@code Execute} bounds how many of the held rows each Execute SENDS (a limit hit there is a
   * normal {@code PortalSuspended}), not how many the server holds, which is why the extended path is capped by
   * the same knob rather than left to the client (issue #7034).
   * <p>
   * Aborting the scan early is safe for a write statement too: {@code UpdateExecutionPlan.executeInternal()} (and
   * {@code DeleteExecutionPlan}, which extends it) fully executes every matched row's write and buffers the whole
   * {@code RETURN AFTER}/{@code RETURN BEFORE} result internally <em>before</em> {@code UpdateStatement.execute()}
   * / {@code DeleteStatement.execute()} ever return a {@link ResultSet} to this method - so by the time this loop
   * runs, an {@code UPDATE}/{@code DELETE} ... {@code RETURN} statement has already fully applied every write
   * regardless of how many rows of its result this loop goes on to pull. Stopping early here only shortens how
   * much of that already-complete result gets copied into {@code cachedResultSet}; it can never leave a write
   * half-done.
   *
   * The rows are charged to the query heap budget as they are read, so a result that does not fit is refused before all of it
   * is held; a large list or map several rows share is charged once.
   *
   * @param resultSet The result set to browse (this method closes it)
   * @param charge    What the rows are charged to, which the caller gives back when it lets them go, also when this fails
   */
  private List<Result> browseAndCacheBoundedResultSet(final ResultSet resultSet, final PostgresSessionHeap.Charge charge) {
    final int maxRows = server.getConfiguration().getValueAsInteger(GlobalConfiguration.POSTGRES_QUERY_MAX_ROWS);
    final HeapEstimator.Shared shared = QueryHeapBudget.isEnabled() ? new HeapEstimator.Shared() : null;
    try (resultSet) {
      final List<Result> cachedResultSet = new ArrayList<>();
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        if (row == null)
          continue;

        cachedResultSet.add(row);
        if (shared != null) {
          loadRecords(row);
          charge.add(HeapEstimator.REFERENCE_BYTES + shared.add(row));
        }

        if (maxRows > 0 && cachedResultSet.size() > maxRows)
          throw new CommandExecutionException(
              "Result set exceeds the configured limit of " + maxRows + " rows buffered server-side for the Postgres wire protocol ("
                  + GlobalConfiguration.POSTGRES_QUERY_MAX_ROWS.getKey()
                  + "); narrow the statement with a WHERE or LIMIT clause, or raise the limit");
      }

      charge.flush();
      return cachedResultSet;
    }
  }

  /**
   * Reads what a row only refers to so far, the content of a record an edge leads to or the elements of a lazy multi-value: its
   * columns and its encoding read them anyway, and the row is sized with them.
   */
  private void loadRecords(final Result row) {
    if (row.isElement())
      loadRecord(row.getElement().orElse(null));
    else if (!(row instanceof ResultInternal internal) || internal.mayHoldUnloadedValues())
      for (final String name : row.getPropertyNames())
        loadRecord(loadMultiValue(row, name));
  }

  /** The value of a property, the elements of a lazy multi-value charged one by one while they are read: the row is sized after. */
  private Object loadMultiValue(final Result row, final String name) {
    final Object value = row.getProperty(name);
    if (value instanceof Collection || !(value instanceof Iterable || value instanceof Iterator))
      return value;
    try (final PostgresSessionHeap.Charge charge = heap.newCharge(ROWS_OPERATION)) {
      final Object list = PostgresType.materializeLazyMultiValue(value,
          element -> charge.add(HeapEstimator.REFERENCE_BYTES + HeapEstimator.estimate(element)));
      if (row instanceof ResultInternal internal)
        internal.setProperty(name, list);
      return list;
    }
  }

  private static void loadRecord(final Object value) {
    if (value instanceof ImmutableDocument document && document.getBuffer() == null)
      try {
        document.getPropertyNames();
      } catch (final RecordNotFoundException e) {
        // deleted in the meantime: whatever reads the row next answers for it
      }
  }

  /** Runs the statement of a portal and holds its whole result, charged until its last row is sent or the portal ends. */
  private void materializePortal(final PostgresPortal portal) {
    portal.ownsRows = false;
    final PostgresSessionHeap.Charge charge = heap.newCharge(ROWS_OPERATION);
    boolean held = false;
    try {
      portal.holdRows(browseAndCacheBoundedResultSet(runPortalQuery(portal), charge), charge);
      portal.ownsRows = true;
      held = true;
    } finally {
      if (!held)
        charge.release();
    }
  }

  /** Holds rows that are already in memory (a SHOW, a catalog answer) as the answer of a portal. */
  private void holdRows(final PostgresPortal portal, final List<Result> rows) {
    final PostgresSessionHeap.Charge charge = heap.newCharge(ROWS_OPERATION);
    boolean held = false;
    try {
      charge.add(rowsBytes(rows));
      charge.flush();
      portal.holdRows(rows, charge);
      held = true;
    } finally {
      if (!held)
        charge.release();
    }
  }

  private static long rowsBytes(final List<Result> rows) {
    if (rows == null || !QueryHeapBudget.isEnabled())
      return 0L;
    long bytes = 0L;
    for (final Result row : rows)
      bytes += HeapEstimator.REFERENCE_BYTES + HeapEstimator.estimate(row);
    return bytes;
  }

  /**
   * Registers a prepared statement, charged for its text, the form it was parsed into and the answer Parse may have fixed for it
   * until it and every portal bound from it are gone. Refused, and not registered, when the budget has no room for it. A
   * statement that ends a block or resets the session is let through all the same, see {@link PostgresSessionHeap.Charge#addControl}.
   */
  private void registerPreparedStatement(final String name, final PostgresPortal statement) {
    final PostgresSessionHeap.Charge charge = heap.newCharge("Postgres prepared statement");
    final int textLength = statement.query.length();
    charge(charge, statement, STATEMENT_BYTES + name.length() + textLength
        + (statement.sqlStatement != null ? (long) TOKEN_BYTES * countTokens(statement.query) : 0L)
        + (statement.parameterTypes != null ? (long) PARAMETER_BYTES * statement.parameterTypes.size() : 0L)
        + rowsBytes(statement.fullResultSet));
    statement.statementCharge = charge;
    final PostgresPortal previous = preparedStatements.put(name, statement);
    if (previous != null)
      releaseStatement(previous);
  }

  /** A refusal charges nothing: a batch is only forwarded whole. */
  private static void charge(final PostgresSessionHeap.Charge charge, final PostgresPortal portal, final long bytes) {
    if (portal.transactionControl != null || portal.sessionCommand != null)
      charge.addControl(bytes);
    else {
      charge.add(bytes);
      charge.flush();
    }
  }

  /** The words, numbers, symbols and quoted texts of a statement, near enough to size its parsed form. */
  static int countTokens(final String text) {
    final int length = text.length();
    int tokens = 0;
    boolean inWord = false;
    for (int i = 0; i < length; i++) {
      final char c = text.charAt(i);
      if (Character.isLetterOrDigit(c) || c == '_') {
        if (!inWord)
          ++tokens;
        inWord = true;
        continue;
      }
      inWord = false;
      if (Character.isWhitespace(c))
        continue;
      ++tokens;
      if (c == '\'' || c == '"' || c == '`') {
        // one token whatever it holds; a text that is not closed is no statement that parsed
        final int end = text.indexOf(c, i + 1);
        if (end < 0)
          break;
        i = end;
      }
    }
    return tokens;
  }

  /** Forgets a prepared statement; the portals bound from it stay. Answers whether there was one. */
  private boolean dropPreparedStatement(final String name) {
    final PostgresPortal statement = preparedStatements.remove(name);
    if (statement == null)
      return false;
    releaseStatement(statement);
    return true;
  }

  private void dropPreparedStatements() {
    for (final PostgresPortal statement : preparedStatements.values())
      releaseStatement(statement);
    preparedStatements.clear();
  }

  /** The answer Parse fixed stays with the portals that share it, and what it is charged with them. */
  private static void releaseStatement(final PostgresPortal statement) {
    if (statement.statementCharge != null)
      statement.statementCharge.release();
    statement.statementCharge = null;
  }

  /**
   * Registers a bound portal, charged for the values bound to it until it ends. It shares what its statement was charged, which it
   * keeps in memory when the statement is closed before it.
   *
   * @param messageLength the length of the Bind message, the least its values take
   */
  private void registerPortal(final String name, final PostgresPortal portal, final long messageLength) {
    long bytes = 0L;
    if (portal.parameterValues != null && QueryHeapBudget.isEnabled())
      for (final Object value : portal.parameterValues)
        bytes += HeapEstimator.REFERENCE_BYTES + HeapEstimator.estimate(value);
    final PostgresSessionHeap.Charge charge = heap.newCharge("Postgres portal");
    charge(charge, portal, PORTAL_BYTES + name.length() + Math.max(bytes, messageLength));
    portal.portalCharge = charge;
    if (portal.statement.statementCharge != null)
      portal.statementCharge = portal.statement.statementCharge.retain();
    releasePortal(portals.put(name, portal));
  }

  private Object[] getParams(PostgresPortal portal) {
    Object[] parameters = portal.parameterValues != null ? portal.parameterValues.toArray() : new Object[0];

    if ("cypher".equals(portal.language) || "opencypher".equals(portal.language)) {
      Object[] parametersCypher = new Object[parameters.length * 2];
      for (int i = 0; i < parameters.length; i++) {
        parametersCypher[i * 2] = "" + (i + 1);
        parametersCypher[i * 2 + 1] = portal.parameterValues.get(i);
      }
      return parametersCypher;
    }

    return parameters;
  }

  /**
   * The answer to a catalog query: the rows to send, and the columns to announce them under. The columns are
   * carried rather than inferred from the rows so that an answer with no rows in it still describes itself,
   * and in the order the client projected - a DataRow is read positionally.
   */
  private record CatalogAnswer(List<Result> rows, Map<String, PostgresType> columns) {
  }

  /**
   * Answers a query about the emulated PostgreSQL system catalog, which is how every client - not only the
   * ones that were named in an application_name allow-list (issue #6412) - finds out what is in the database
   * it just connected to.
   * <p>
   * Two recognisers share the work: {@link PostgresTypeCatalog} for {@code pg_type}, whose element-type
   * self-join is a shape no plain projection can express, and {@link PostgresCatalog} for the rest. A catalog
   * query neither of them can answer is refused with {@code feature_not_supported} (issue #10371); a FROM-less
   * session probe naming pg_catalog is answered by {@link PostgresCatalog#resolveProbe} (issue #10695); anything
   * else, whatever words its text holds, is executed normally.
   *
   * @param parameters the values bound to the query's placeholders, empty at Parse time and supplied at
   *                   Execute time, when the client has sent them
   *
   * @return the answer, or null when the query is not about the catalog at all and must be executed normally
   */
  private CatalogAnswer handleCatalogQuery(final String query, final Object... parameters) {
    if (!PostgresCatalog.mightBeEvaluated(query))
      return null;

    // The Describe or Execute of a portal that runs as a statement: it already holds a slot, is listed and is timed
    if (runningStatement != null)
      return answerCatalogQuery(query, parameters);

    // A Parse, the Describe of a prepared statement or the Execute of an answer given at Parse run no statement of their own,
    // yet the catalog is evaluated here: it takes an admission slot (issue #9518), is listed and stopped like a statement
    // (issue #9689) and runs under the statement timeout (issue #9329) for as long as that takes
    final long callerTimeout = CommandTimeoutOverride.get();
    publishStatementTimeout();
    try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit();
        final RunningStatement ignoredStatement = startStatement(PostgresQueryLanguages.SQL, query)) {
      return answerCatalogQuery(query, parameters);
    } finally {
      CommandTimeoutOverride.set(callerTimeout);
    }
  }

  /** {@link #handleCatalogQuery} for a caller that already runs the query as a statement and knows it may be answered. */
  private CatalogAnswer answerCatalogQuery(final String query, final Object[] parameters) {
    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL: handling catalog query: %s (thread=%s)", query,
          Thread.currentThread().threadId());

    // A set operation naming no catalog relation (issue #10228) is never a pg_type lookup.
    // The columns come from the recogniser, not from the rows: a lookup of a type that does not exist still announces the columns
    // it projected (issue #10869)
    final PostgresCatalog.Answer types = PostgresCatalog.mightBeCatalogQuery(query) ?
        PostgresTypeCatalog.resolveAnswer(query, () -> PostgresCatalog.rowTypes(database)) : null;
    if (types != null)
      return new CatalogAnswer(toResults(types.rows), types.columns);

    final PostgresCatalog.Answer answer = PostgresCatalog.resolveForSession(query, database, userName, sessionSettings, parameters);
    if (answer != null) {
      if (answer.rows != null)
        return new CatalogAnswer(toResults(answer.rows), answer.columns);

      // An answer with no rows to send is a refusal, whatever the reason: a new reason cannot fall into the empty result set by
      // default, which would read as an empty catalog and lose the one row of an ungrouped count (issue #10371)
      return refuseCatalogQuery(query, parameters, false);
    }

    // The session probes pg_dump and friends send - SELECT pg_catalog.set_config(...), a FROM-less SELECT naming pg_catalog or
    // pg_type - are answered here rather than handed to ArcadeDB's SQL engine, which reads pg_catalog.f() as a method call. The
    // test is on the tokens, never on the text: a statement that merely CONTAINS those words - in a string literal, in a column
    // name, in an INSERT - goes to the engine like any other (issue #10695)
    // A probe this catalog cannot evaluate is refused like a declined catalog query, not answered with no row: PostgreSQL answers
    // a FROM-less SELECT with exactly one row or an error (issue #10883)
    final PostgresCatalog.Answer probe = PostgresCatalog.resolveProbe(query, database, userName, sessionSettings, parameters);
    if (probe == PostgresCatalog.DECLINED)
      return refuseCatalogQuery(query, parameters, true);
    if (probe != null)
      return new CatalogAnswer(toResults(probe.rows), probe.columns);

    return null;
  }

  /**
   * Refuses a catalog query the resolver declined, with {@code feature_not_supported} (issue #10371). Not while its placeholders
   * are unbound: a Parse, or a Describe of a statement, sees the query before the values of its filters arrive, and a shape whose
   * resolver needs a value to recognise it declines until they do (issue #8562). That is not the answer yet, so it is deferred as
   * an empty one and asked again at Execute, where the same refusal is final. The lookups a driver sends to name a type it does not
   * know are answered from {@link PostgresType} like any other catalog query (issue #10495): there is no exemption for them.
   */
  private static CatalogAnswer refuseCatalogQuery(final String query, final Object[] parameters, final boolean probe) {
    if (parameters.length < PostgresCatalog.countPlaceholders(query))
      return new CatalogAnswer(Collections.emptyList(), Map.of());
    throw probe ? PostgresCatalog.refusalOfProbe() : PostgresCatalog.refusalOf(query);
  }

  private static List<Result> toResults(final List<Map<String, Object>> rows) {
    if (rows == null)
      return null;
    final List<Result> results = new ArrayList<>(rows.size());
    for (final Map<String, Object> row : rows)
      results.add(new ResultInternal(row));
    return results;
  }

  /**
   * Column names advertised for a row, kept deliberately independent of {@code Result.getPropertyNames()}.
   * <p>
   * A whole-entity projection (OpenCypher {@code RETURN n}) yields a row whose content holds only the
   * variable while the record's own properties live on the backing element. This surface flattens such a
   * row: {@code writeDataRows} reads those values straight off the element, so the names have to be
   * collected from the element as well. Relying on {@code getPropertyNames()} tied the announced columns
   * to that accessor's element/content precedence, and narrowing it for issue #5613 silently dropped every
   * flattened column here. Element names come first so the column order matches what this surface has
   * always emitted.
   * <p>
   * Fast path: for a plain record row ({@link ResultInternal#isPlainRecordRow(Result)}) the names are the keys of
   * {@code rowProperties} itself, returned as that map's live {@code keySet()} with no copy and no walk over the record, in the
   * order the record lists them (issue #13012). It is only valid for such a row; every other shape (a row with values of its own,
   * a removed property, a subclass, a row without a record) takes the union above. The caller must not change
   * {@code rowProperties} while it iterates the result.
   *
   * @param rowProperties the row's properties as {@link ResultInternal#propertiesOf(Result)} read them
   */
  static Set<String> columnNamesOf(final Result row, final Map<String, Object> rowProperties) {
    // A plain row over a record: the row's properties, already read for the values, are those names (issue #13012), so listing them
    // again would walk the record header twice more for every row of the result
    if (ResultInternal.isPlainRecordRow(row))
      return rowProperties.keySet();

    final Set<String> names = new LinkedHashSet<>();
    if (row.isElement()) {
      final Set<String> excludes = projectionExcludes(row);
      for (final String name : row.getElement().get().getPropertyNames())
        if (excludes == null || !excludes.contains(name))
          names.add(name);
    }
    names.addAll(row.getPropertyNames());
    return names;
  }

  /**
   * The aliases a {@code SELECT *, !name} projection excluded from the row's backing element, or null. The element still holds
   * them, so every read this surface makes straight off the element has to skip them, or the excluded column is announced and
   * its stored value sent (issue #11941). The row's own content still answers: a later item of the projection may write the
   * same alias.
   */
  private static Set<String> projectionExcludes(final Result row) {
    return row instanceof ResultInternal internal ? internal.getProjectionExcludes() : null;
  }

  private static boolean isExcludedFromElement(final Result row, final String name) {
    final Set<String> excludes = projectionExcludes(row);
    return excludes != null && excludes.contains(name);
  }

  /**
   * Holds the columns sampled from {@code rows} to the schema when the statement is a SELECT over a schema type (issue
   * #11026): the announced columns are a property of the declaration, not of which rows matched and whether any carried a
   * value, which is what {@code Describe('S')} already answers. A declared property the statement projects but no row
   * carries is added, typed from the schema; one that is announced as the varchar placeholder of a NULL on every row takes
   * its declared type. A column a row does carry keeps its sampled type (issue #6447), and undeclared properties stay
   * as sampled. Nothing is done for a result with no row: that is answered from the schema already.
   *
   * @param columns the columns {@link #getColumns} sampled, completed in place
   */
  private void applyDeclaredColumns(final Statement parsed, final List<Result> rows, final Map<String, PostgresType> columns) {
    if (rows == null || rows.isEmpty() || columns == null || !(parsed instanceof SelectStatement select))
      return;

    final DocumentType type = resolveQueryTargetType(parsed);
    if (type == null)
      return;

    final Map<String, PostgresType> declared = new LinkedHashMap<>();
    collectDeclaredColumns(type, declared);
    if (declared.isEmpty())
      return;

    final Map<String, PostgresType> expected = applyProjection(select.getProjection(), declared);
    if (expected == null)
      return;

    // an aliased bare property (SELECT n AS x) is typed from the property it reads, as Describe('S') does (issue #11164)
    final Map<String, String> aliasToSourceProperty = resolveAliasToSourceProperty(parsed);
    final Set<String> computed = computedOutputNames(select.getProjection());

    boolean added = false;
    for (final Map.Entry<String, PostgresType> entry : expected.entrySet()) {
      final String name = entry.getKey();
      final String sourceProperty = aliasToSourceProperty.get(name);
      final PostgresType declaredType = declared.get(sourceProperty != null ? sourceProperty : name);
      // a computed item is not a declared property, even when its output name repeats one: its type is the sampled one
      if (declaredType == null || declaredType != entry.getValue() || computed.contains(name))
        continue;

      final PostgresType sampled = columns.get(name);
      if (sampled == null) {
        columns.put(name, declaredType);
        added = true;
      } else if (sampled == PostgresType.VARCHAR && declaredType != PostgresType.VARCHAR && isNullOnEveryRow(rows, name))
        columns.put(name, declaredType);
    }

    if (added)
      moveSystemColumnsLast(columns);
  }

  /**
   * The output names of the projection items that are neither {@code *} nor a bare property reference: their type does
   * not come from the schema, whatever declared property their name happens to repeat.
   */
  private static Set<String> computedOutputNames(final Projection projection) {
    if (projection == null || projection.getItems() == null)
      return Set.of();

    final Set<String> names = new HashSet<>();
    for (final ProjectionItem item : projection.getItems())
      if (!item.isAll() && !item.exclude && item.getExpression() != null && !item.getExpression().isBaseIdentifier()) {
        final String alias = item.getProjectionAliasAsString();
        if (alias != null)
          names.add(alias);
      }
    return names;
  }

  private static boolean isNullOnEveryRow(final List<Result> rows, final String property) {
    for (final Result row : rows)
      if (row.getProperty(property) != null)
        return false;
    return true;
  }

  private Map<String, PostgresType> getColumns(final List<Result> resultSet) {
    return getColumns(resultSet, null, Map.of());
  }

  /**
   * @param queryTargetType       the schema type the query's FROM target names, or null when it is not a plain
   *                              "FROM &lt;type&gt;" or was not resolved. Falls back {@link #getDeclaredProperty}
   *                              to this type when a row is not itself an element - which a query that projects
   *                              specific columns ("SELECT col FROM Type") produces for every row, since only the
   *                              projected values travel with it, not the backing element.
   * @param aliasToSourceProperty maps an aliased projection's output column name back to the property it reads
   *                              (issue #6473), e.g. {@code "x" -> "amount"} for {@code SELECT amount AS x}; see
   *                              {@link #resolveAliasToSourceProperty(Statement)}.
   */
  private Map<String, PostgresType> getColumns(final List<Result> resultSet, final DocumentType queryTargetType,
      final Map<String, String> aliasToSourceProperty) {
    return getColumns(resultSet, queryTargetType, aliasToSourceProperty, false);
  }

  /**
   * @param stableLayout true when the columns are a layout the client will keep and apply to rows that are not these
   *                     ones (a statement a client described once and re-executes, issue #9009): a property of a
   *                     whole record that the schema does not declare is then announced as text, the one type
   *                     every record's value fits, instead of the type of the rows seen. Otherwise a column is typed
   *                     from ALL the rows (issue #9009), widened where they differ, not from the first.
   */
  private Map<String, PostgresType> getColumns(final List<Result> resultSet, final DocumentType queryTargetType,
      final Map<String, String> aliasToSourceProperty, final boolean stableLayout) {
    final Map<String, PostgresType> columns = new LinkedHashMap<>();
    // properties whose type is still the placeholder of a null value: the first non-null one replaces it
    Set<String> nullOnly = null;
    // the class of the last scalar seen per column: another value of it cannot change the merged type
    final Map<String, Class<?>> lastScalarClass = new HashMap<>();

    boolean atLeastOneElement = false;
    // the system columns every element row's projection excluded (SELECT *, !@rid): not announced (issue #11941)
    Set<String> excludedSystemColumns = null;
    for (final Result row : resultSet) {
      if (row.isElement()) {
        final Set<String> excludes = projectionExcludes(row);
        if (!atLeastOneElement)
          excludedSystemColumns = excludes != null ? new HashSet<>(excludes) : null;
        else if (excludedSystemColumns != null) {
          if (excludes == null)
            excludedSystemColumns = null;
          else
            excludedSystemColumns.retainAll(excludes);
        }
        atLeastOneElement = true;
      }

      // The row's properties are read once, not once per column: a row backed by a stored record answers a name by walking
      // the record header from its first byte until it meets the name, so a row of P columns cost P walks of the same record.
      // The columns are typed from every row (issue #9009), so the walk was paid once per row per column (#12558).
      final Map<String, Object> rowProperties = ResultInternal.propertiesOf(row);

      for (final String p : columnNamesOf(row, rowProperties)) {
        // Determine the PostgreSQL type based on the actual value.
        // Arrays/collections use proper array type codes; native scalar types (numeric, boolean,
        // temporal) are advertised with their native OID so Postgres clients (psycopg, JDBC, ...)
        // deserialize them as native values instead of strings. Without this, typed scalars
        // round-trip through clients as strings and parameter comparisons fail silently.
        // EMBEDDED documents and MAP values (issue #5253) are advertised as JSON so clients parse
        // the nested object instead of re-escaping it as an opaque VARCHAR string.
        final Object value = propertyOf(row, p, rowProperties);
        final boolean known = columns.containsKey(p);
        if (value == null) {
          if (!known) {
            columns.put(p, PostgresType.VARCHAR);
            if (nullOnly == null)
              nullOnly = new HashSet<>();
            nullOnly.add(p);
          }
          continue;
        }

        // Invariant: a column is varchar-final unless it is still a null placeholder. varchar holds every value and
        // absorbs every other type: nothing left to widen, so skip the inspection
        if (known && columns.get(p) == PostgresType.VARCHAR && (nullOnly == null || !nullOnly.contains(p)))
          continue;

        final boolean scalar = !(value instanceof Collection) && !value.getClass().isArray() && !(value instanceof Iterable);
        if (scalar && known && lastScalarClass.get(p) == value.getClass() && (nullOnly == null || !nullOnly.contains(p)))
          continue;
        if (scalar)
          lastScalarClass.put(p, value.getClass());

        PostgresType pgType = PostgresType.getTypeForValue(value);

        // An empty list carries no element to infer the type from, so getTypeForValue falls back to text[].
        // Prefer the declared "LIST OF <type>" (issue #5289) so a column's OID does not depend on whether
        // the first row's list happens to be empty.
        if (value instanceof Collection<?> collection && collection.isEmpty()) {
          final PostgresType declaredType = getDeclaredListType(row, p, queryTargetType, aliasToSourceProperty);
          if (declaredType != null)
            pgType = declaredType;
        } else if (pgType == PostgresType.DATE && isDeclaredAsDatetime(row, p, queryTargetType, aliasToSourceProperty)) {
          // java.util.Date is the default Java runtime type of both Type.DATE and Type.DATETIME* (issue
          // #6447), so getTypeForValue cannot tell them apart from the value alone and always answers DATE.
          // Prefer the schema's declared type when it can be found, the same way the empty-list case above
          // prefers the declared "LIST OF" over a value-based guess.
          pgType = PostgresType.TIMESTAMP;
        }

        if (stableLayout && row.isElement() && !isSystemColumn(p)
            && getDeclaredProperty(row, p, queryTargetType, aliasToSourceProperty) == null)
          pgType = PostgresType.stableTypeForUndeclared(pgType);

        if (!(pgType.isArrayType() || pgType.isNativeScalarType() || pgType == PostgresType.JSON))
          pgType = PostgresType.VARCHAR;

        if (known && (nullOnly == null || !nullOnly.remove(p)))
          pgType = PostgresType.mergeTypes(columns.get(p), pgType, false);
        columns.put(p, pgType);
      }
    }

    if (atLeastOneElement) {
      if (excludedSystemColumns == null || !excludedSystemColumns.contains(RID_PROPERTY))
        columns.put(RID_PROPERTY, PostgresType.VARCHAR);
      if (excludedSystemColumns == null || !excludedSystemColumns.contains(TYPE_PROPERTY))
        columns.put(TYPE_PROPERTY, PostgresType.VARCHAR);
      if (excludedSystemColumns == null || !excludedSystemColumns.contains(CAT_PROPERTY))
        columns.put(CAT_PROPERTY, PostgresType.CHAR);
    }

    return columns;
  }

  /**
   * Memoized on the portal (issue #6447): a portal can be described and executed - possibly executed
   * repeatedly, for a cursor-based fetch with a LIMIT - several times over its lifetime, and every one of
   * those calls resolves the same FROM-target type, so it is resolved at most once per portal rather than
   * once per call.
   */
  private DocumentType resolveQueryTargetType(final PostgresPortal portal) {
    if (!portal.queryTargetTypeResolved) {
      portal.queryTargetType = resolveQueryTargetType(portal.sqlStatement);
      portal.queryTargetTypeResolved = true;
    }
    return portal.queryTargetType;
  }

  /**
   * The schema type a SELECT statement's simple FROM target names, or null when the target is not a plain
   * "FROM &lt;type&gt;" (a subquery, a function call, a RID, a MATCH, ...), does not resolve to a known type, or names
   * a type whose declarations are not used for this user ({@link #mayDescribeFrom}).
   * Resolved once per query and passed into {@link #getColumns(List, DocumentType)} as the fallback source for
   * a row that is not itself an element (issue #6447).
   */
  private DocumentType resolveQueryTargetType(final Statement statement) {
    if (!(statement instanceof SelectStatement select))
      return null;

    final FromClause target = select.getTarget();
    final FromItem item = target != null ? target.getItem() : null;
    if (item == null || item.getIdentifier() == null)
      return null;

    // getTypeOrNull, not getType: the identifier is very often not a registered type name at all (a bucket, a
    // catalog target, a typo, a RID-producing expression, ...), which getType() reports by throwing - control
    // flow this resolution runs on every query and so should not pay exception overhead for.
    final DocumentType type = database.getSchema().getTypeOrNull(item.getIdentifier().getStringValue());
    return type != null && mayDescribeFrom(type) ? type : null;
  }

  /**
   * Whether the columns announced to the session's user may be named and typed from what {@code type} declares: the user may
   * read the type, or a type below it, whose own declarations include them. Answered from the grants alone, so it holds for
   * every type, whatever its records and buckets are.
   * <p>
   * For a readable type nothing is allocated: the sub types are walked only when the type itself is not readable.
   */
  private boolean mayDescribeFrom(final DocumentType type) {
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    return SecurityHelper.canAccessType(user, type, SecurityDatabaseUser.ACCESS.READ_RECORD) || TypeHierarchy.anySubType(type,
        subType -> SecurityHelper.canAccessType(user, subType, SecurityDatabaseUser.ACCESS.READ_RECORD));
  }

  /**
   * Memoized on the portal, mirroring {@link #resolveQueryTargetType(PostgresPortal)}.
   */
  private Map<String, String> resolveAliasToSourceProperty(final PostgresPortal portal) {
    if (!portal.aliasToSourcePropertyResolved) {
      portal.aliasToSourceProperty = resolveAliasToSourceProperty(portal.sqlStatement);
      portal.aliasToSourcePropertyResolved = true;
    }
    return portal.aliasToSourceProperty;
  }

  /**
   * Maps a SELECT projection's output column name back to the bare property it reads, when the two differ
   * (issue #6473): {@code SELECT amount AS x} maps {@code "x" -> "amount"}. Used by {@link #getDeclaredProperty}
   * to resolve the schema-context fallback through an alias instead of missing it, since the row only ever
   * carries the OUTPUT name ({@code propertyName} there).
   * <p>
   * Only a bare property reference ({@link Expression#isBaseIdentifier()}) is mapped - a computed expression
   * (aliased or not) has no single source property to fall back to, and is correctly left out so the caller
   * keeps its existing value-only guess for that column. An explicit alias that happens to repeat the source
   * property name ({@code SELECT amount AS amount}) is also left out: {@code propertyName} already equals it,
   * so the direct lookup in {@link #getDeclaredProperty} already succeeds without this map.
   */
  private Map<String, String> resolveAliasToSourceProperty(final Statement statement) {
    if (!(statement instanceof SelectStatement select) || select.getProjection() == null)
      return Map.of();

    final List<ProjectionItem> items = select.getProjection().getItems();
    if (items == null || items.isEmpty())
      return Map.of();

    Map<String, String> aliasToProperty = null;
    for (final ProjectionItem item : items) {
      if (item.getAlias() == null || item.getExpression() == null || !item.getExpression().isBaseIdentifier())
        continue;

      final String alias = item.getProjectionAliasAsString();
      final String sourceProperty = item.getExpression().getDefaultAlias().getStringValue();
      if (alias.equals(sourceProperty))
        continue;

      if (aliasToProperty == null)
        aliasToProperty = new HashMap<>();
      aliasToProperty.put(alias, sourceProperty);
    }

    return aliasToProperty != null ? aliasToProperty : Map.of();
  }

  /**
   * Returns the schema property backing {@code propertyName}, or null when it cannot be found. {@code row}
   * itself is an element - and so carries its own {@link DocumentType} - only for a whole-entity projection
   * ("SELECT FROM Type" or "SELECT *"); a query that projects specific columns ("SELECT col FROM Type") produces
   * rows that carry only the projected values, so {@code queryTargetType} - the schema type the query's FROM
   * target names, resolved once by the caller - is the fallback for that (very common) case. Shared lookup
   * behind {@link #getDeclaredListType} and {@link #isDeclaredAsDatetime}, both of which prefer the schema's
   * declared type over a guess made from a single sample value.
   * <p>
   * {@code propertyName} is the row's own column name, which for an aliased or computed projection ({@code
   * SELECT amount AS x FROM Type}) is the alias, not the source property - so a direct lookup misses. When the
   * row is not itself an element (the {@code queryTargetType} fallback case, where this actually matters -
   * see below), {@code aliasToSourceProperty} - resolved once per query by
   * {@link #resolveAliasToSourceProperty(Statement)} - is tried next, closing the gap left by #5289's original
   * {@link #getDeclaredListType} and by #6447's {@code queryTargetType} fallback (issue #6473).
   */
  private Property getDeclaredProperty(final Result row, final String propertyName, final DocumentType queryTargetType,
      final Map<String, String> aliasToSourceProperty) {
    final Document element = row.getElement().orElse(null);
    final DocumentType documentType = element != null ? element.getType() : queryTargetType;
    if (documentType == null)
      return null;

    final Property declared = documentType.getPolymorphicPropertyIfExists(propertyName);
    if (declared != null || element != null)
      return declared;

    final String sourceProperty = aliasToSourceProperty.get(propertyName);
    return sourceProperty != null ? documentType.getPolymorphicPropertyIfExists(sourceProperty) : null;
  }

  /**
   * Returns the array type declared by the schema for a LIST property, or null when it is not a declared LIST.
   */
  private PostgresType getDeclaredListType(final Result row, final String propertyName, final DocumentType queryTargetType,
      final Map<String, String> aliasToSourceProperty) {
    final Property property = getDeclaredProperty(row, propertyName, queryTargetType, aliasToSourceProperty);
    if (property == null || property.getType() != Type.LIST)
      return null;

    return PostgresType.getTypeFromArcade(property.getType(), property.getOfType());
  }

  /**
   * True when the schema declares {@code propertyName} as one of the DATETIME variants (issue #6447). Used to
   * disambiguate a sampled {@code java.util.Date} value, which is the default Java runtime type of both
   * Type.DATE and every Type.DATETIME* and so cannot tell them apart on its own.
   */
  private boolean isDeclaredAsDatetime(final Result row, final String propertyName, final DocumentType queryTargetType,
      final Map<String, String> aliasToSourceProperty) {
    final Property property = getDeclaredProperty(row, propertyName, queryTargetType, aliasToSourceProperty);
    if (property == null)
      return false;

    return switch (property.getType()) {
      case DATETIME, DATETIME_MICROS, DATETIME_NANOS, DATETIME_SECOND -> true;
      default -> false;
    };
  }

  /**
   * Extract column schema from a SELECT query by parsing the type name and querying for a sample row.
   * This is used during DESCRIBE Statement to return RowDescription before the query is executed.
   * ArcadeDB is schema-less so we need to query actual data to discover dynamically-added properties.
   */
  private Map<String, PostgresType> getColumnsFromQuerySchema(final String query, final Statement alreadyParsed) {
    if (query == null || query.isEmpty()) {
      return null;
    }

    // the caller may already hold the parsed statement for this very text: parsing it a second time buys nothing
    final Statement parsed = alreadyParsed != null ? alreadyParsed : parseStatement(query);

    // Prefer the parsed statement: it resolves the FROM target reliably, including the subquery
    // wrapper Spark uses for its schema probe (issue #5368)
    if (parsed instanceof SelectStatement || parsed instanceof MatchStatement) {
      try {
        return getColumnsFromStatement(parsed);
      } catch (final Exception e) {
        if (DEBUG)
          LogManager.instance().log(this, Level.WARNING, "PSQL: cannot resolve the columns of '%s': %s", query, e.getMessage());
        return null;
      }
    }

    // A write with no RETURN has no result set, whatever type its FROM names: "DELETE FROM T" was announced with T's
    // columns and then answered with a count row under them (issue #8379)
    if (isRowlessWrite(parsed))
      return null;

    // A write WITH a RETURN returns rows, and its RETURN names them. Never the textual FROM fallback below: a write has
    // no FROM target of its own to read the columns from, and a " FROM " inside a sub-select it carries would name the
    // columns of that sub-select's type (issue #8562)
    if (parsed instanceof InsertStatement || parsed instanceof UpdateStatement || parsed instanceof DeleteStatement)
      return getColumnsFromWriteReturn(parsed);

    // Not parsable as an ArcadeDB SELECT: fall back to the textual FROM-target extraction
    // Patterns: "SELECT FROM TypeName", "SELECT * FROM TypeName", "SELECT ... FROM TypeName"
    final String upperQuery = query.toUpperCase(Locale.ROOT);
    final int fromIndex = upperQuery.indexOf(" FROM ");
    if (fromIndex < 0) {
      return null;
    }

    String afterFrom = query.substring(fromIndex + 6).trim();

    // Extract type name (ends at WHERE, LIMIT, ORDER, or end of string)
    String typeName = afterFrom;
    for (String terminator : new String[]{" WHERE ", " LIMIT ", " ORDER ", " GROUP ", ";"}) {
      final int idx = typeName.toUpperCase(Locale.ROOT).indexOf(terminator);
      if (idx > 0) {
        typeName = typeName.substring(0, idx);
      }
    }
    typeName = typeName.trim();

    // Skip schema: prefix if present
    if (typeName.toLowerCase(Locale.ROOT).startsWith("schema:")) {
      return null; // Schema queries have different structure
    }

    return getColumnsFromType(typeName);
  }

  /**
   * Columns announced by a write that has a RETURN clause: a projection names its own, {@code RETURN BEFORE} and
   * {@code RETURN AFTER} return the record itself, so they are those of the target type. Null when they cannot be named
   * before the statement runs (issue #8562).
   */
  private Map<String, PostgresType> getColumnsFromWriteReturn(final Statement statement) {
    switch (statement) {
    case InsertStatement insert:
      return getColumnsFromReturn(insert.getTargetType(), insert.getReturnStatement());
    case UpdateStatement update: {
      if (update.getReturnProjection() != null) {
        final FromItem item = update.getTarget() != null ? update.getTarget().getItem() : null;
        return getColumnsFromReturn(item != null ? item.getIdentifier() : null, update.getReturnProjection());
      }
      if (update.isReturnBefore() || update.isReturnAfter())
        return getColumnsFromTarget(update.getTarget());
      return null;
    }
    case DeleteStatement delete:
      return delete.isReturnBefore() ? getColumnsFromTarget(delete.getFromClause()) : null;
    default:
      return null;
    }
  }

  /**
   * The columns of a RETURN projection, typed from the declared properties of the type the write targets when it is
   * known, so {@code RETURN id} on an INTEGER property is not announced as text.
   */
  private Map<String, PostgresType> getColumnsFromReturn(final Identifier targetType, final Projection projection) {
    if (targetType != null) {
      final Map<String, PostgresType> typeColumns = getColumnsFromType(targetType.getStringValue());
      if (typeColumns != null && !typeColumns.isEmpty()) {
        final Map<String, PostgresType> projected = applyProjection(projection, typeColumns);
        if (projected != null && !projected.isEmpty())
          return projected;
      }
    }
    return getColumnsFromProjection(projection);
  }

  private Map<String, PostgresType> getColumnsFromTarget(final FromClause target) {
    final FromItem item = target != null ? target.getItem() : null;
    return item != null && item.getIdentifier() != null ? getColumnsFromType(item.getIdentifier().getStringValue()) : null;
  }

  /**
   * The columns a {@code Describe('S')} announces for a catalog query whose filters are bound parameters, or null when
   * they cannot be named. They are those of the emulated catalog relation whatever the filter values are (issue #8379),
   * but a shape whose resolver needs a value to recognise it declines the query while the parameters are unbound, so it is
   * asked again with a placeholder for each of them: only the columns are kept, never the rows of that probe (issue #8562).
   */
  private Map<String, PostgresType> describeCatalogColumns(final String query) {
    CatalogAnswer answer = handleCatalogQuery(query);
    if (answer != null && !answer.columns().isEmpty())
      return answer.columns();

    final int placeholders = PostgresCatalog.countPlaceholders(query);
    // PostgreSQL itself caps a statement at 65535 parameters: a larger index is no placeholder to probe with
    if (placeholders > 0 && placeholders <= MAX_STATEMENT_PARAMETERS) {
      final Object[] probe = new Object[placeholders];
      Arrays.fill(probe, "");
      try {
        answer = handleCatalogQuery(query, probe);
      } catch (final QueryAdmissionException | TimeoutException | QueryTerminatedException e) {
        // not a shape whose columns cannot be named: the statement was not admitted or was stopped, which the client is told
        throw e;
      } catch (final RuntimeException e) {
        if (DEBUG)
          LogManager.instance().log(this, Level.INFO, "PSQL: cannot name the columns of catalog query '%s': %s", query, e.getMessage());
        return null;
      }
      if (answer != null && !answer.columns().isEmpty())
        return answer.columns();
    }
    return null;
  }

  /**
   * Resolves the columns announced by a parsed SELECT. The FROM target is either a type, whose columns are
   * discovered from a sample row or from the declared schema, or a nested subquery, resolved recursively so
   * that a probe like {@code SELECT * FROM (SELECT name FROM Character) SPARK_GEN_SUBQ_0 WHERE 1=0} (the
   * shape Spark generates, issue #5368) exposes what the innermost query really projects. Each level then
   * narrows the columns with its own projection list. When the target carries no discoverable schema the
   * projection list alone names the columns (issue #6156).
   */
  private Map<String, PostgresType> getColumnsFromSelect(final SelectStatement select) {
    final FromClause target = select.getTarget();
    final FromItem item = target != null ? target.getItem() : null;

    Map<String, PostgresType> columns = null;
    if (item != null) {
      if (item.getStatement() != null)
        columns = getColumnsFromStatement(item.getStatement());
      else if (item.getIdentifier() != null)
        columns = getColumnsFromType(item.getIdentifier().getStringValue());
    }

    if (columns != null && !columns.isEmpty()) {
      final Map<String, PostgresType> projected = applyProjection(select.getProjection(), columns);
      if (projected != null && !projected.isEmpty())
        return projected;
    }

    // The row source is not a schema type: no FROM at all, a RID, a function call such as shortestPath(), a
    // TRAVERSE. Nothing can be discovered from the schema, but an explicit projection list still names every
    // column the query produces, which is what Spark's probe needs (issue #6156).
    return getColumnsFromProjection(select.getProjection());
  }

  /**
   * Resolves the columns announced by a parsed statement. Only the two statements that project a row shape of
   * their own are described here: SELECT through its FROM target and projection, MATCH through its RETURN list.
   */
  private Map<String, PostgresType> getColumnsFromStatement(final Statement statement) {
    if (statement instanceof SelectStatement select)
      return getColumnsFromSelect(select);
    if (statement instanceof MatchStatement match)
      return getColumnsFromMatch(match);
    return null;
  }

  /**
   * Columns announced by a MATCH statement: one per RETURN item, named after its alias or, when there is none,
   * after the expression's default alias - exactly the naming the executor applies. Types are unknowable without
   * running the pattern, so they are announced as text.
   */
  private Map<String, PostgresType> getColumnsFromMatch(final MatchStatement match) {
    final List<Expression> returnItems = match.getReturnItems();
    if (returnItems == null || returnItems.isEmpty())
      return null;

    final List<Identifier> returnAliases = match.getReturnAliases();
    final Map<String, PostgresType> columns = new LinkedHashMap<>();
    for (int i = 0; i < returnItems.size(); i++) {
      final Identifier alias = returnAliases != null && i < returnAliases.size() ? returnAliases.get(i) : null;
      final String name = alias != null ? alias.getStringValue() : defaultAliasOf(returnItems.get(i));
      if (name == null)
        // cannot tell what this item is named: announcing a partial row would be worse than announcing nothing
        return null;
      columns.put(name, PostgresType.VARCHAR);
    }

    return columns;
  }

  /**
   * Columns named by an explicit projection list, used when the row source itself carries no discoverable schema.
   * Returns null as soon as an item does not name a column on its own - a {@code *} or an exclusion, which both
   * need the row source, or an {@code expand()}, which replaces the row with whatever it expands.
   */
  private static Map<String, PostgresType> getColumnsFromProjection(final Projection projection) {
    if (projection == null || projection.getItems() == null || projection.getItems().isEmpty())
      return null;

    if (projection.isExpand())
      return null;

    final Map<String, PostgresType> columns = new LinkedHashMap<>();
    for (final ProjectionItem item : projection.getItems()) {
      if (item.isAll() || item.exclude || item.getExpression() == null)
        return null;

      final String alias = item.getProjectionAliasAsString();
      if (alias == null)
        return null;

      // Empty on purpose: this path only runs when the row source has no discoverable schema (issue #6156), so a
      // property reference inside the expression could never resolve anyway - only literals and count() can.
      final PostgresType inferred = inferComputedColumnType(item.getExpression(), Map.of());
      columns.put(alias, inferred != null ? inferred : PostgresType.VARCHAR);
    }

    return columns.isEmpty() ? null : columns;
  }

  private String defaultAliasOf(final Expression expression) {
    if (expression == null)
      return null;
    final Identifier defaultAlias = expression.getDefaultAlias();
    return defaultAlias != null ? defaultAlias.getStringValue() : null;
  }

  /**
   * Discovers the columns of a type from a sample row (ArcadeDB is schema-less, so actual data may carry
   * dynamically-added properties) or, when the type is empty, from the declared properties plus the system
   * columns. Returns null when the name does not identify a type, or one whose declarations are not used for this
   * user ({@link #mayDescribeFrom}): the two are answered alike.
   */
  private Map<String, PostgresType> getColumnsFromType(final String typeName) {
    try {
      // First verify the type exists
      final DocumentType docType = database.getSchema().getType(typeName);
      if (docType == null || !mayDescribeFrom(docType)) {
        return null;
      }

      // Query for a sample row to discover all properties (including dynamically-added ones)
      // Use LIMIT 1 to minimize overhead
      // Use sendSuspendedOnLimit=false because this is an internal query for schema discovery,
      // not a client-initiated query that should send protocol messages
      final String sampleQuery = "SELECT FROM `" + typeName + "` LIMIT 1";
      final ResultSet resultSet = database.query("sql", sampleQuery);
      final List<Result> sampleRows = browseSample(resultSet, 1);

      if (!sampleRows.isEmpty()) {
        // Use the sample row to discover columns
        final Map<String, PostgresType> cols = getColumns(sampleRows, docType, Map.of(), true);
        // A property the type DECLARES but the one sampled row happens not to carry is part of the type's shape
        // all the same, so the sample is WIDENED with the schema rather than trusted on its own (issue #7470):
        // sampling alone dropped such a column from every row of the answer - silently, and for COPY ... TO STDOUT
        // that means an export that looks complete and is not. The sampled types stay authoritative where the two
        // overlap: a schemaless property has no declaration to read, and a declared one can hold a narrower
        // runtime type that the row is the only witness of (issue #6447).
        collectDeclaredColumns(docType, cols);
        moveSystemColumnsLast(cols);
        if (DEBUG)
          LogManager.instance().log(this, Level.INFO,
              "PSQL: getColumnsFromType('%s') -> sampleQuery='%s', found %d rows, columns=%s (thread=%s)",
              typeName, sampleQuery, sampleRows.size(), cols.keySet(), Thread.currentThread().threadId());
        return cols;
      }

      // If no rows exist, fall back to schema-defined properties, in the same order the sampled branch above
      // announces them: the declared columns first, then the system ones. The two branches describe the same type
      // and a client must not see the column order change with whether the type happens to hold a row.
      final Map<String, PostgresType> columns = new LinkedHashMap<>();
      collectDeclaredColumns(docType, columns);

      // These are returned for document/vertex types
      columns.put(RID_PROPERTY, PostgresType.VARCHAR);
      columns.put(TYPE_PROPERTY, PostgresType.VARCHAR);
      columns.put(CAT_PROPERTY, PostgresType.CHAR);

      return columns;

    } catch (Exception e) {
      if (DEBUG)
        LogManager.instance().log(this, Level.WARNING, "PSQL: failed to get columns from schema for type '%s': %s",
            typeName, e.getMessage());
      return null;
    }
  }

  private static final String[] SYSTEM_COLUMNS = { RID_PROPERTY, TYPE_PROPERTY, CAT_PROPERTY };

  private static boolean isSystemColumn(final String name) {
    for (final String systemColumn : SYSTEM_COLUMNS)
      if (systemColumn.equals(name))
        return true;
    return false;
  }

  /**
   * Re-appends the {@code @rid}/{@code @type}/{@code @cat} columns at the end of the map, where
   * {@link #getColumns(List, DocumentType, Map)} puts them, after another source has added columns behind them.
   */
  private static void moveSystemColumnsLast(final Map<String, PostgresType> columns) {
    for (final String systemColumn : SYSTEM_COLUMNS) {
      final PostgresType type = columns.remove(systemColumn);
      if (type != null)
        columns.put(systemColumn, type);
    }
  }

  /**
   * Adds every property {@code docType} declares - its supertypes' included - that {@code columns} does not
   * already name, typed from the schema. The order is stable: the type's own properties in declaration order,
   * then each supertype's, depth first. {@code getPolymorphicPropertyNames()} answers the same set through a
   * {@code HashSet}, whose iteration order would make an exported column order vary from run to run.
   */
  private static void collectDeclaredColumns(final DocumentType docType, final Map<String, PostgresType> columns) {
    collectOwnDeclaredColumns(docType, columns);
    // each super type once, whatever the number of paths that lead up to it
    for (final DocumentType superType : TypeHierarchy.allSuperTypes(docType))
      collectOwnDeclaredColumns(superType, columns);
  }

  private static void collectOwnDeclaredColumns(final DocumentType docType, final Map<String, PostgresType> columns) {
    for (final String propName : docType.getPropertyNames()) {
      final Property prop = docType.getProperty(propName);
      columns.putIfAbsent(propName, prop != null && prop.getType() != null
          ? PostgresType.getTypeFromArcade(prop.getType(), prop.getOfType())
          : PostgresType.VARCHAR);
    }
  }

  /**
   * The columns a SELECT projects, named and typed as a statement Describe names and types them, from {@code sourceColumns} - the
   * declared columns of the type it reads, empty when it reads none - and never from a row: the columns of a materialized view are
   * the ones its query projects (issue #10799), and the catalog that describes them reads no record. Null when the projection does
   * not name its columns on its own ({@code expand()}, or a {@code *} over a source with no declared column).
   */
  static Map<String, PostgresType> columnsProjectedBy(final SelectStatement select, final Map<String, PostgresType> sourceColumns) {
    if (!sourceColumns.isEmpty()) {
      final Map<String, PostgresType> projected = applyProjection(select.getProjection(), sourceColumns);
      if (projected != null && !projected.isEmpty())
        return projected;
    }
    return getColumnsFromProjection(select.getProjection());
  }

  /**
   * Narrows the columns discovered for the queried target down to what the query really projects. The
   * discovery always looks at the whole target (a sample row or the declared properties), so without this
   * step a probe like {@code SELECT name FROM Character WHERE 1=0} would advertise every property plus the
   * system columns (issue #5367). The projection comes from the parsed statement instead of the raw text so
   * aliases, functions and expressions are handled the same way the executor handles them. When the query has
   * no projection ({@code SELECT FROM Type}), the full column set is returned unchanged.
   */
  private static Map<String, PostgresType> applyProjection(final Projection projection, final Map<String, PostgresType> columns) {
    if (columns == null || columns.isEmpty())
      return columns;

    if (projection == null || projection.getItems() == null || projection.getItems().isEmpty())
      return columns;

    if (projection.isExpand())
      // expand() throws the row away and returns what it expands instead, so the target's columns say nothing
      // about the result. Announcing them would be worse than announcing nothing (issue #6156).
      return null;

    final Map<String, PostgresType> projected = new LinkedHashMap<>();
    for (final ProjectionItem item : projection.getItems()) {
      if (item.isAll()) {
        // "*" expands to every column discovered for the type
        projected.putAll(columns);
        continue;
      }

      final String alias = item.getProjectionAliasAsString();
      if (alias == null)
        // cannot tell what this item produces: rather than announce a wrong set, keep the full one
        return columns;

      if (item.exclude) {
        projected.remove(alias);
        continue;
      }

      // resolve the type from the projected expression when it is a plain property, else infer it from the
      // parse tree (an aggregate or an arithmetic expression, issue #8285), else from the alias itself
      final Expression itemExpression = item.getExpression();
      final String source = itemExpression != null ? itemExpression.toString() : null;
      PostgresType type = source != null ? columns.get(source) : null;
      if (type == null)
        type = inferComputedColumnType(itemExpression, columns);
      if (type == null)
        // a computed item is not the declared property its output name happens to repeat (issue #11164)
        type = itemExpression != null && !itemExpression.isBaseIdentifier() ? PostgresType.VARCHAR : columns.getOrDefault(alias, PostgresType.VARCHAR);

      projected.put(alias, type);
    }

    return projected.isEmpty() ? columns : projected;
  }

  /**
   * Statically infers the Postgres type of a computed projection item - {@code count()}/{@code min()}/
   * {@code max()}/{@code sum()} or an arithmetic expression - from the parse tree and the declared types of the
   * properties it reads. Without this, {@code Describe('S')} announced {@code varchar} (OID 1043) for every
   * projection that was not a plain property, even though the RowDescription of an executed query reports the
   * real type (issue #8285): a statement Describe is the contract later Executes of that statement honor (issue
   * #6725), so pgjdbc's {@code PreparedStatement} and Arrow's ADBC PostgreSQL driver, which build their schema
   * from the statement Describe, returned every aggregate and expression as a string for good.
   *
   * @param expression    the projected expression, or null
   * @param sourceColumns the FROM target's declared columns (property name to type), possibly empty when the row
   *                      source carries no discoverable schema
   *
   * @return the inferred type, or null when it cannot be decided statically - the caller then keeps its own
   * default ({@code varchar})
   */
  private static PostgresType inferComputedColumnType(final Expression expression, final Map<String, PostgresType> sourceColumns) {
    if (expression == null || expression.mathExpression == null)
      return null;

    final MathExpression math = expression.mathExpression;

    if (!math.getOperators().isEmpty())
      return inferArithmeticType(math, sourceColumns);

    // A modifier applied to the aggregate/literal (count(*).asString()) runs AFTER it and can change the result's
    // type entirely - inferring from the un-modified inner node would describe the modifier's input, not its output.
    if (!(math instanceof BaseExpression base) || base.getModifier() != null)
      return null;

    if (base.number != null)
      return numericLiteralType(base.number.getValue());

    final BaseIdentifier identifier = base.getIdentifier();
    final LevelZeroIdentifier levelZero = identifier != null ? identifier.getLevelZero() : null;
    final FunctionCall call = levelZero != null ? levelZero.functionCall : null;
    if (call == null || call.name == null)
      return null;

    return inferFunctionType(call, sourceColumns);
  }

  private static PostgresType inferFunctionType(final FunctionCall call, final Map<String, PostgresType> sourceColumns) {
    final String name = call.name.getStringValue();
    if (name == null)
      return null;

    if ("count".equalsIgnoreCase(name))
      // Every count() overload - count(*), count(prop), count(DISTINCT prop) - answers a row count.
      return PostgresType.LONG;

    if (("min".equalsIgnoreCase(name) || "max".equalsIgnoreCase(name) || "sum".equalsIgnoreCase(name))
        && call.params != null && call.params.size() == 1) {
      final PostgresType argType = resolveOperandType(call.params.get(0), sourceColumns);
      if (argType == null)
        return null;
      return "sum".equalsIgnoreCase(name) ? widenForSum(argType) : argType; // min/max keep the operand's own type
    }

    return null;
  }

  /**
   * The type an argument or arithmetic operand contributes: a plain property's declared type, a number literal's
   * type, or - for a nested aggregate/arithmetic operand such as {@code sum(a + b)} - resolved the same way a
   * top-level projected item would be.
   */
  private static PostgresType resolveOperandType(final Expression expression, final Map<String, PostgresType> sourceColumns) {
    if (expression == null)
      return null;
    if (expression.mathExpression instanceof BaseExpression base && base.getModifier() == null) {
      if (base.number != null)
        return numericLiteralType(base.number.getValue());
      if (base.getIdentifier() != null)
        return sourceColumns.get(expression.toString());
    }
    return inferComputedColumnType(expression, sourceColumns);
  }

  private static PostgresType inferArithmeticType(final MathExpression math, final Map<String, PostgresType> sourceColumns) {
    // SLASH is not statically typeable: MathExpression.Operator.SLASH returns the widest INTEGER/LONG operand
    // type only when the division happens to be exact, and a DOUBLE otherwise (Type#increment does the same for
    // NUMERIC) - which one depends on the row's values, not on the declared operand types.
    //
    // NULL_COALESCING (??) has the same problem from the opposite direction: it returns whichever operand is
    // non-null UNCHANGED - never widened to a common type - so `longCol ?? doubleCol` can describe a row's actual
    // Long as float8 and lose precision on binary encoding, depending on which operand happened to be null.
    if (math.getOperators().contains(MathExpression.Operator.SLASH)
        || math.getOperators().contains(MathExpression.Operator.NULL_COALESCING))
      return null;

    PostgresType widest = null;
    for (final MathExpression child : math.getChildExpressions()) {
      final PostgresType childType = childOperandType(child, sourceColumns);
      if (childType == null || !isNumericPostgresType(childType))
        return null;
      widest = widest == null || numericTypeRank(childType) > numericTypeRank(widest) ? childType : widest;
    }

    // PLUS/MINUS/STAR.apply(Integer, Integer) silently widens to a Long on overflow (no exception, unlike the
    // Long,Long overload) - the same "depends on the row's values" problem SLASH has above, just for the case
    // where every operand happens to fit in int4/int2. Reporting int4/int2 here would describe an overflowing
    // row's actual Long result wrong; LONG never has this problem since its own overflow throws instead of
    // widening (review of #8285).
    if (widest == PostgresType.SMALLINT || widest == PostgresType.INTEGER)
      for (final MathExpression.Operator op : math.getOperators())
        if (op == MathExpression.Operator.PLUS || op == MathExpression.Operator.MINUS || op == MathExpression.Operator.STAR)
          return PostgresType.LONG;

    return widest;
  }

  private static PostgresType childOperandType(final MathExpression child, final Map<String, PostgresType> sourceColumns) {
    if (!child.getOperators().isEmpty())
      return inferArithmeticType(child, sourceColumns);
    if (!(child instanceof BaseExpression base) || base.getModifier() != null)
      return null;
    if (base.number != null)
      return numericLiteralType(base.number.getValue());
    if (base.getIdentifier() != null)
      return sourceColumns.get(child.toString());
    return null;
  }

  private static boolean isNumericPostgresType(final PostgresType type) {
    return switch (type) {
      case SMALLINT, INTEGER, LONG, REAL, DOUBLE, NUMERIC -> true;
      default -> false;
    };
  }

  private static int numericTypeRank(final PostgresType type) {
    return switch (type) {
      case SMALLINT -> 0;
      case INTEGER -> 1;
      case LONG -> 2;
      case REAL -> 3;
      case DOUBLE -> 4;
      case NUMERIC -> 5;
      default -> -1;
    };
  }

  private static PostgresType widenForSum(final PostgresType argType) {
    return switch (argType) {
      case SMALLINT, INTEGER -> PostgresType.LONG;
      // LIKE POSTGRESQL (sum(bigint) IS numeric): A LONG SUM THAT OVERFLOWS IS WIDENED TO A BigDecimal BY Type#increment (#8974), WHICH AN int8
      // COLUMN WOULD ENCODE THROUGH longValue() AND WRAP SILENTLY. A NUMERIC (BigDecimal) ACCUMULATOR STAYS BigDecimal: DESCRIBING IT AS float8
      // WOULD LOSE DECIMAL PRECISION IN BINARY ENCODING (issue #8285 review)
      case LONG, NUMERIC -> PostgresType.NUMERIC;
      case REAL, DOUBLE -> PostgresType.DOUBLE;
      default -> null;
    };
  }

  private static PostgresType numericLiteralType(final Number value) {
    if (value == null)
      return null;
    if (value instanceof Float)
      return PostgresType.REAL;
    if (value instanceof Double)
      return PostgresType.DOUBLE;
    if (value instanceof BigDecimal)
      return PostgresType.NUMERIC;
    // An integer literal folds the same way ArcadeDB's own arithmetic does: as a Long.
    return PostgresType.LONG;
  }

  /**
   * Parses the query with the ArcadeDB SQL parser, returning null when it is not parsable.
   */
  private Statement parseStatement(final String query) {
    if (query == null || query.isEmpty())
      return null;

    try {
      final SQLQueryEngine sqlEngine = (SQLQueryEngine) database.getQueryEngine("sql");
      return sqlEngine.parse(toEngineText("sql", query), (DatabaseInternal) database);
    } catch (final Exception e) {
      if (DEBUG)
        LogManager.instance().log(this, Level.WARNING, "PSQL: cannot parse query '%s': %s", query, e.getMessage());
      return null;
    }
  }

  /**
   * Schema-discovery fallback for queries that returned 0 rows. RowDescription must still carry column metadata
   * so JDBC clients - Spark and PySpark probe a schema with {@code WHERE 1=0}, Tableau and several JDBC/BI tools
   * with {@code LIMIT 0} - can build a typed result set. Returns null when no schema match is found, letting the
   * caller fall through to the empty-RowDescription default.
   * <p>
   * Two answers are available, and which one is asked first is decided by how the probe is spelled: a replay of
   * the query without the clause that empties it ({@link #sampleProbeColumns}) or a static resolution of the row
   * source ({@link #getColumnsFromQuerySchema}). See {@link ProbeSpelling}.
   */
  private Map<String, PostgresType> resolveEmptyResultSchemaColumns(final String query, final String language,
      final Object[] parameters, final Statement alreadyParsed) {
    if (query == null)
      return null;

    // Only the SQL engine is described here: the parser below, and every shape it recognizes, is SQL's
    if (language != null && !"sql".equalsIgnoreCase(language))
      return null;

    // the extended protocol parsed this very text when it prepared the portal: reuse it instead of parsing twice
    final Statement parsed = alreadyParsed != null ? alreadyParsed : parseStatement(query);

    final ProbeSpelling probe = probeSpelling(parsed);

    // A constant-false filter has no purpose other than probing, so it is answered by the replay first: replaying
    // the statement without it is the only way to learn the columns of a row source that is not a schema type - a
    // graph function, a TRAVERSE, a constant table (issue #6156) - and it is the most faithful answer for the
    // shapes the schema can describe too, because the columns and their types come from the very rows the
    // un-probed query would return.
    if (probe == ProbeSpelling.CONSTANT_FALSE_FILTER) {
      final Map<String, PostgresType> sampled = sampleProbeColumns(parsed, parameters);
      if (sampled != null && !sampled.isEmpty())
        return sampled;
    }

    if (query.toUpperCase(Locale.ENGLISH).trim().startsWith("SELECT") || parsed instanceof MatchStatement) {
      final Map<String, PostgresType> schemaColumns = getColumnsFromQuerySchema(query, parsed);
      if (schemaColumns != null && !schemaColumns.isEmpty())
        return schemaColumns;
    }

    // LIMIT 0 is the other spelling of a probe (issue #6185), but unlike a constant-false filter it is also how a
    // client asks an expensive query for nothing at all. So it earns the replay - which evaluates the projection
    // for real, once - only where nothing else can answer: after the static resolution above has come back empty.
    if (probe == ProbeSpelling.LIMIT_ZERO) {
      final Map<String, PostgresType> sampled = sampleProbeColumns(parsed, parameters);
      if (sampled != null && !sampled.isEmpty())
        return sampled;
    }

    return null;
  }

  /**
   * How a statement says, in its own text, that it cannot return a row. Both spellings mark a schema probe, and
   * the caller replays either of them, but they do not deserve the replay equally - see
   * {@link #resolveEmptyResultSchemaColumns}, which orders them against the static resolution.
   */
  private enum ProbeSpelling {
    NOT_A_PROBE, CONSTANT_FALSE_FILTER, LIMIT_ZERO
  }

  /**
   * Reads off the statement, or a subquery it selects from, whether it is empty by construction and how it says
   * so - the same question {@code SelectExecutionPlanner.emptyByConstructionReason} asks when it folds the fetch
   * away. A constant-false filter wins over a {@code LIMIT 0} found at another level, because it is the spelling
   * that can have no other purpose.
   * <p>
   * Nothing here evaluates a function or reads a bound parameter: {@code WhereClause.isAlwaysFalse} folds only
   * comparisons between literals, and {@link Limit#isAlwaysEmpty()} only a literal {@code LIMIT 0}. This is asked
   * of every query that comes back empty, the vast majority of which are not probes at all.
   */
  private ProbeSpelling probeSpelling(final Statement parsed) {
    if (!(parsed instanceof SelectStatement select))
      return ProbeSpelling.NOT_A_PROBE;

    // the database has to be on the context: the constant-folding below needs it
    final CommandContext context = createProbeContext();

    ProbeSpelling spelling = ProbeSpelling.NOT_A_PROBE;
    for (SelectStatement level = select; level != null; level = selectedSubQuery(level)) {
      if (isAlwaysFalseFilter(level.getWhereClause(), context))
        return ProbeSpelling.CONSTANT_FALSE_FILTER;

      final Limit limit = level.getLimit();
      if (limit != null && limit.isAlwaysEmpty())
        spelling = ProbeSpelling.LIMIT_ZERO;
    }

    return spelling;
  }

  /**
   * Runs the probe again with the clauses that empty it removed, and reports the columns of the first row it
   * returns. This is what makes a probe describable no matter how its rows are computed: whatever the un-probed
   * query would send on the wire is exactly what gets announced. Returns null when the replay finds no row.
   * <p>
   * Only a statement the caller has already classified as a probe ({@link #probeSpelling}) reaches this, so the
   * AST deep copy below is never paid for by a query that legitimately returns no rows - the common case on this
   * path by a wide margin.
   * <p>
   * Note that the replay evaluates the query's projection for real, once, on one row. The original probe never
   * did: its filter, or its LIMIT 0, discards every row before the projection runs. So a projected function that
   * has a side effect - a sequence's {@code next()}, a user-defined function that writes - is invoked once per
   * probe that takes this path. The alternative is to describe a computed projection by guessing, which is what
   * left this whole family of queries undescribable in the first place; the statically-resolvable shapes are
   * answered without a replay by {@link #getColumnsFromQuerySchema} whenever it can name their columns.
   */
  private Map<String, PostgresType> sampleProbeColumns(final Statement parsed, final Object[] parameters) {
    if (!(parsed instanceof SelectStatement select))
      return null;

    try {
      // the database has to be on the context: the replay runs against it
      final CommandContext context = createProbeContext();

      final SelectStatement sample = select.copy();
      stripProbe(sample, context);

      final ResultSet resultSet = sample.execute(database, parameters != null ? parameters : NO_PARAMETERS, context);
      final List<Result> sampleRows = browseSample(resultSet, 1);
      return sampleRows.isEmpty() ? null : getColumns(sampleRows, resolveQueryTargetType(select), resolveAliasToSourceProperty(select), true);
    } catch (final Exception e) {
      if (DEBUG)
        LogManager.instance().log(this, Level.WARNING, "PSQL: cannot replay the schema probe '%s': %s", parsed, e.getMessage());
      return null;
    }
  }

  private CommandContext createProbeContext() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setConfiguration(server.getConfiguration());
    context.setDatabase(database);
    return context;
  }

  /**
   * Turns a copy of the probe into the query it is a probe of, in place: the constant-false filters go, and so do
   * the clauses that only choose which rows come back - the {@code LIMIT 0} of a probe spelled that way among them.
   * Dropping ORDER BY, SKIP and LIMIT costs nothing - the columns of a row do not depend on where it sits in the
   * result - and it keeps the replay from materializing and sorting a whole result set just to hand over its first
   * row.
   * <p>
   * A whole WHERE clause goes, not just the constant-false term inside it, so {@code WHERE 1=0 AND name = :n}
   * samples the unfiltered target. That rests on the caller reading nothing but column names and types off the
   * sampled row ({@link #getColumns}): the row itself never reaches the wire. Should RowDescription ever start
   * carrying anything derived from sample <i>values</i>, the predicate dropped here would begin to matter and
   * only the constant-false term could be removed.
   */
  private void stripProbe(final SelectStatement select, final CommandContext context) {
    if (isAlwaysFalseFilter(select.getWhereClause(), context))
      select.setWhereClause(null);

    select.orderBy = null;
    select.skip = null;
    select.limit = null;

    final SelectStatement subQuery = selectedSubQuery(select);
    if (subQuery != null)
      stripProbe(subQuery, context);
  }

  private boolean isAlwaysFalseFilter(final WhereClause where, final CommandContext context) {
    return where != null && where.isAlwaysFalse(context);
  }

  private SelectStatement selectedSubQuery(final SelectStatement select) {
    final FromClause target = select.getTarget();
    final FromItem item = target != null ? target.getItem() : null;
    return item != null && item.getStatement() instanceof SelectStatement subQuery ? subQuery : null;
  }

  private void writeRowDescription(final Map<String, PostgresType> columns) {
    writeRowDescription(columns, null);
  }

  private void writeRowDescription(final Map<String, PostgresType> columns, final List<Integer> resultFormats) {
    if (columns == null)
      return;

    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL:-> RowDescription: %d columns: %s (thread=%s)",
          columns.size(), columns.keySet(), Thread.currentThread().threadId());

//    final ByteBuffer bufferDescription = ByteBuffer.allocate(64 * 1024).order(ByteOrder.BIG_ENDIAN);
    final Binary bufferDescription = new Binary();

    int colIndex = 0;
    for (final Map.Entry<String, PostgresType> col : columns.entrySet()) {
      // A catalog answer may name two columns alike, and carries the second under a key only it can produce.
      final String columnName = PostgresCatalog.announcedName(col.getKey());
      final PostgresType columnType = col.getValue();

      bufferDescription.putByteArray(columnName.getBytes(DatabaseFactory.getDefaultCharset()));//The field name.
      bufferDescription.putByte((byte) 0);

      //If the field can be identified as a column of a specific table, the object ID of the table; otherwise zero.
      bufferDescription.putInt(0);
      //If the field can be identified as a column of a specific table, the attribute number of the column; otherwise zero.
      bufferDescription.putShort((short) 0);
      // The object ID of the field's data type.
      bufferDescription.putInt(columnType.code);
      // The data type size (see pg_type.typlen). Note that negative values denote variable-width types.
      bufferDescription.putShort((short) columnType.size);
      // The type modifier (see pg_attribute.atttypmod). The meaning of the modifier is type-specific.
      bufferDescription.putInt(-1);
      // The format code being used for the field (0=text, 1=binary). Comes from the Bind message's
      // result-column formats when present; defaults to 0 (text) otherwise. Types that lack a
      // binary encoder (arrays) are forced to text so the announced format and DataRow agree.
      bufferDescription.putShort(resolveResultFormat(resultFormats, colIndex++));
    }

    bufferDescription.flip();
    writeMessage("row description", () -> {
      channel.writeUnsignedShort((short) columns.size());
      channel.writeBuffer(bufferDescription.getByteBuffer());
    }, 'T', 4 + 2 + bufferDescription.limit());
  }

  /**
   * Returns the wire format code (0=text, 1=binary) requested for the column at {@code colIndex}.
   * Mirrors the Postgres protocol rules for the {@code formats} list in a Bind message:
   * empty list -> text, single entry -> applies to all columns, otherwise per-column.
   */
  private static short resolveResultFormat(final List<Integer> resultFormats, final int colIndex) {
    if (resultFormats == null || resultFormats.isEmpty())
      return 0;
    if (resultFormats.size() == 1)
      return resultFormats.get(0).shortValue();
    if (colIndex < resultFormats.size())
      return resultFormats.get(colIndex).shortValue();
    return 0;
  }

  private void writeDataRows(final List<Result> resultSet, final Map<String, PostgresType> columns) throws IOException {
    writeDataRows(resultSet, columns, null);
  }

  private void writeDataRows(final List<Result> resultSet, final Map<String, PostgresType> columns,
      final List<Integer> resultFormats) throws IOException {
    if (resultSet.isEmpty())
      return;

    Binary bufferData = new Binary();
    Binary bufferValues = new Binary();

    try (final PostgresRowHeap rowHeap = new PostgresRowHeap(heap)) {
      for (int i = 0; i < resultSet.size(); i++) {
        // Taken out of the list: what the records and values of a row read while it is encoded goes with it
        // (so the list must be a private copy, never one that portals share)
        writeDataRow(resultSet.set(i, null), columns, resultFormats, bufferData, bufferValues, rowHeap);
        bufferData = reusableBuffer(bufferData);
        bufferValues = reusableBuffer(bufferValues);
      }
    }

    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL:-> %d row(s) data written (thread=%s)", resultSet.size(),
          Thread.currentThread().threadId());
  }

  /** Iterates over rows read ahead, taking each one out of the list as {@link #writeDataRows} does. */
  private static Iterator<Result> takingRows(final List<Result> rows) {
    return new Iterator<>() {
      private int next;

      @Override
      public boolean hasNext() {
        return next < rows.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return rows.set(next++, null);
      }
    };
  }

  /** The buffer to write the next row in: a new one after a row that made it grow large, whose memory is not kept for the others. */
  private static Binary reusableBuffer(final Binary buffer) {
    return buffer.capacity() > MAX_REUSED_BUFFER ? new Binary() : buffer;
  }

  /** Writes one DataRow without flushing it, through two buffers the caller hands to every row it writes. */
  private void writeDataRow(final Result row, final Map<String, PostgresType> columns, final List<Integer> resultFormats,
      final Binary bufferData, final Binary bufferValues, final PostgresRowHeap rowHeap) throws IOException {
    appendDataRow(row, columns, resultFormats, bufferData, bufferValues, rowHeap);

    bufferData.flip();
    channel.writeBuffer(bufferData.getByteBuffer());
    unflushedReplies = true;

    bufferData.clear();
    rowHeap.endRow();
  }

  /**
   * Encodes one DataRow at the end of {@code bufferData} and writes nothing: a live cursor encodes a batch of rows as it pulls
   * them, and then writes the batch (issue #6659). A row that fails to encode leaves {@code bufferData} as it was.
   */
  private void appendDataRow(final Result row, final Map<String, PostgresType> columns, final List<Integer> resultFormats,
      final Binary bufferData, final Binary bufferValues, final PostgresRowHeap rowHeap) {
    bufferValues.putShort((short) columns.size()); // Int16 The number of column values that follow (possibly zero).

    int colIndex = 0;
    final Map<String, Object> properties = ResultInternal.propertiesOf(row);
    for (final Map.Entry<String, PostgresType> postgresTypeEntry : columns.entrySet()) {
      final String propertyName = postgresTypeEntry.getKey();
      final Object value = columnValue(row, propertyName, properties);

      final PostgresType columnType = postgresTypeEntry.getValue();
      if (resolveResultFormat(resultFormats, colIndex++) == 1)
        columnType.serializeAsBinary(columnType, bufferValues, value, rowHeap);
      else
        columnType.serializeAsText(columnType, bufferValues, value, rowHeap);
    }

    bufferValues.flip();
    final int dataRowLength = 4 + bufferValues.getByteBuffer().limit();
    bufferData.putByte((byte) 'D');
    bufferData.putInt(dataRowLength);
    bufferData.putBuffer(bufferValues.getByteBuffer());

    if (DEBUG)
      LogManager.instance().log(this, Level.INFO,
          "PSQL:-> DataRow: cols=%d, bufferValues=%d, dataRowLength=%d, bufferData=%d (thread=%s)",
          columns.size(), bufferValues.getByteBuffer().limit(), dataRowLength,
          bufferData.position(), Thread.currentThread().threadId());

    bufferValues.clear();
  }

  /**
   * The value a row carries for a column: the property of that name, or for the metadata columns ({@code @rid},
   * {@code @type}, {@code @cat}, {@code @in}, {@code @out}) what the row's element answers. Shared by the
   * {@code DataRow} writer and by {@code COPY ... TO STDOUT} (issue #7188), so the two encode the same value for
   * the same column. The row's properties are read once by the caller, not once per column: asking the record for every
   * column walked the record header once per column, so the time per row grew with P squared (#12558).
   */
  // Package-private, not private, only so PostgresOnePassRowReadTest can call it: visible for testing
  static Object columnValue(final Result row, final String propertyName, final Map<String, Object> properties) {
    // a column the projection excluded is not read off the element (issue #11941): only what the row itself wrote answers
    if (row.isElement() && isExcludedFromElement(row, propertyName))
      return propertyOf(row, propertyName);
    return switch (propertyName) {
      case RID_PROPERTY -> row.isElement() ? row.getElement().get().getIdentity() : row.getProperty(propertyName);
      case TYPE_PROPERTY -> row.isElement() ? row.getElement().get().getTypeName() : row.getProperty(propertyName);
      case OUT_PROPERTY -> {
        if (row.isElement()) {
          final Document record = row.getElement().get();
          if (record instanceof Vertex vertex)
            yield vertex.countEdges(Vertex.DIRECTION.OUT, null);
          else if (record instanceof Edge edge)
            yield edge.getOut();
        }
        yield row.getProperty(propertyName);
      }
      case IN_PROPERTY -> {
        if (row.isElement()) {
          final Document record = row.getElement().get();
          if (record instanceof Vertex vertex)
            yield vertex.countEdges(Vertex.DIRECTION.IN, null);
          else if (record instanceof Edge edge)
            yield edge.getIn();
        }
        yield row.getProperty(propertyName);
      }
      case CAT_PROPERTY -> {
        if (row.isElement()) {
          final Document record = row.getElement().get();
          if (record instanceof Vertex)
            yield "v";
          else if (record instanceof Edge)
            yield "e";
          else
            yield "d";
        }
        yield row.getProperty(propertyName);
      }
      default -> {
        Object v = propertyOf(row, propertyName, properties);
        // When content map exists but doesn't have the property (e.g., OpenCypher RETURN n
        // sets content with variable name but element has the actual properties), fall back to element
        // ...but only for a name the row does not list: a null the row wrote itself (a projection that set the column to
        // null) is the row's answer and must not be replaced by the element's value. Before #12558 the fallback fired on
        // any null, which answered such a column with the element's property instead.
        if (v == null && row.isElement() && !properties.containsKey(propertyName))
          v = row.getElement().get().get(propertyName);
        yield v;
      }
    };
  }

  /**
   * The property of a row, a lazy multi-value read as the list of its elements (issue #11957, see
   * {@link PostgresType#materializeLazyMultiValue}). In a projection row the list replaces the value, so the DataRow writer
   * serializes the elements the column was typed from: the iterator of a nested result set cannot be walked twice.
   */
  private static Object propertyOf(final Result row, final String name) {
    return propertyOf(row, name, null);
  }

  /**
   * The property of a row, a lazy multi-value read as the list of its elements (issue #11957, see
   * {@link PostgresType#materializeLazyMultiValue}). In a projection row the list replaces the value, so the DataRow writer
   * serializes the elements the column was typed from: the iterator of a nested result set cannot be walked twice.
   *
   * @param properties the row's properties already read, or null to read the one property the name asks for
   */
  private static Object propertyOf(final Result row, final String name, final Map<String, Object> properties) {
    final Object value = properties != null && properties.containsKey(name) ? properties.get(name) : row.getProperty(name);
    final Object list = PostgresType.materializeLazyMultiValue(value);
    if (list != value && !row.isElement() && row instanceof ResultInternal internal)
      internal.setProperty(name, list);
    return list;
  }

  // ---- COPY ... TO STDOUT (issue #7188) ----

  /**
   * The signature that opens a binary COPY stream ({@code PGCOPY\n\377\r\n\0}), followed on the wire by the
   * int32 flags and the int32 header-extension length, both zero.
   */
  private static final byte[] COPY_BINARY_SIGNATURE = { 'P', 'G', 'C', 'O', 'P', 'Y', '\n', (byte) 0xFF, '\r', '\n', 0 };
  /**
   * How much CopyData is buffered before it is written to the socket: one write per row would cost a system call
   * per row on a statement whose whole point is to move rows in bulk, and one write for the whole result would
   * hold it all in memory. The rows a live cursor sends are batched up to the same size.
   */
  private static final int    COPY_FLUSH_THRESHOLD  = 64 * 1024;
  /** The most bytes of a batch of rows handed to the channel at once, or fewer when the channel accepts fewer. */
  private static final int    MAX_BATCH_WRITE       = 1024 * 1024;
  /** The buffer the text rows of a COPY are encoded in, which a longer row replaces with a larger one. */
  private static final int    COPY_ENCODE_BUFFER    = 4 * 1024;

  /**
   * Runs a {@code COPY ... TO STDOUT} and streams its rows: {@code CopyOutResponse}, one {@code CopyData} per row
   * (plus, in binary format, one for the header and one for the trailer), then {@code CopyDone}. The caller writes
   * the {@code CommandComplete} that follows, tagged with the row count this returns.
   * <p>
   * The columns are fixed BEFORE the first row goes out, the way {@code RowDescription} fixes them for a query,
   * and they are resolved the way {@code Describe('S')} resolves them for the query inside the COPY: the Arrow
   * ADBC driver describes that statement first and decodes the binary stream by the OIDs the description promised,
   * so the two have to agree. A statement the schema can describe is streamed - no row is held and the
   * {@link GlobalConfiguration#POSTGRES_QUERY_MAX_ROWS} cap does not apply, which is what a bulk export is for;
   * one it cannot describe (a schemaless type with no sample row, another language) is materialized within the
   * same bound as a plain query, since only its rows can name its columns.
   * <p>
   * A failure after the {@code CopyOutResponse} has gone out is reported the way the protocol defines for copy-out
   * mode: the caller's {@code ErrorResponse} ends the copy on the client, which discards what it received. The
   * {@code CopyOutResponse} goes out with the first batch of rows: a copy that fails before is answered with the
   * {@code ErrorResponse} alone.
   *
   * @return the number of rows sent
   */
  private int copyOut(final PostgresCopyStatement copy, final String language, final Object[] parameters,
      final Statement parsed, final QueryProfile profile) throws IOException {
    // THE ROWS ARE STREAMED AS THE QUERY PRODUCES THEM, SO THE STATEMENT IS LISTED UNTIL THE LAST ONE IS WRITTEN. ITS ADMISSION
    // SLOT (ISSUE #9518) IS HELD WHILE THE ROWS ARE PRODUCED, NOT WHILE THEY ARE WRITTEN
    try (final QueryAdmissionGate.Ticket admission = QueryAdmissionGate.getInstance().admit();
        final RunningStatement statement = startStatement(language, copy.getQuery());
        final RowStream stream = new RowStream(admission, statement.entry, "the COPY")) {
      return copyOutAdmitted(copy, language, parameters, parsed, profile, stream);
    }
  }

  /**
   * The writes of a statement that sends its rows as it produces them - a COPY TO STDOUT, a fetch from a live cursor - rather
   * than once it has read them all. The rows are produced and encoded a batch at a time under a slot of the query admission gate
   * (issue #9518), and each batch is written once the slot is back: the slot covers the engine's work, not the time the client
   * takes to read. A slot is taken again, in the queue like any other statement's, before the next batch is produced; a statement
   * that finds none fails with the error of a statement the gate does not start.
   * <p>
   * A termination (issue #9689) is checked before and after each write. One that arrives during a write ends the connection when
   * the write makes no progress for {@link GlobalConfiguration#NETWORK_SOCKET_TIMEOUT}: nothing else interrupts it. A client that is
   * reading gets the error of a cancelled statement and keeps its connection.
   */
  private final class RowStream implements AutoCloseable {
    private final RunningQuery              statement;
    private final String                    what;
    private final RunningQuery.Registration termination;
    private       QueryAdmissionGate.Ticket admission;
    /**
     * Odd while a write is in progress, and different after each part of it. Written by the connection's thread only, and with the
     * monitor of this object when a write ends, so a write cannot end between the check that finds it stuck and the disconnection.
     */
    private volatile long                   writeMark;

    /** @param admission the slot the statement was started with; its owner may close it as well */
    private RowStream(final QueryAdmissionGate.Ticket admission, final RunningQuery statement, final String what) {
      this.admission = admission;
      this.statement = statement;
      this.what = what;
      this.termination = statement.onTerminate(this::terminated);
    }

    /**
     * Writes the batch in {@code out}, if any, without a slot, and resets it.
     *
     * @param flush        whether to send it now rather than with the replies that follow
     * @param producesMore whether the statement has more rows to produce, which takes a slot again
     */
    private void write(final Binary out, final boolean flush, final boolean producesMore) throws IOException {
      admission.close();

      if (out.position() > 0) {
        long mark = writeMark + 1;
        // Before the check: a termination that comes after it finds the write in progress
        writeMark = mark;
        try {
          statement.checkNotTerminated(what);
          out.flip();
          // In parts: the channel limits the length of one write, which a batch with a large row in it may exceed
          final ByteBuffer bytes = out.getByteBuffer();
          final int length = bytes.limit();
          final int part = Math.max(1, Math.min(MAX_BATCH_WRITE,
              server.getConfiguration().getValueAsInteger(GlobalConfiguration.HA_REPLICATION_CHUNK_MAXSIZE)));
          if (length <= part)
            channel.writeBuffer(bytes);
          else
            for (int offset = 0; offset < length; offset += part) {
              channel.writeBuffer(bytes.slice(offset, Math.min(part, length - offset)));
              mark += 2;
              writeMark = mark;
            }
          if (flush)
            flushReplies();
          else
            unflushedReplies = true;
          out.clear();
        } catch (final IOException e) {
          // The connection may have been ended for the termination
          statement.checkNotTerminated(what);
          throw e;
        } finally {
          synchronized (this) {
            writeMark = mark + 1;
          }
        }
        // One that arrived during the last write is not answered as a statement that completed
        statement.checkNotTerminated(what);
      }

      if (producesMore)
        admitAgain();
    }

    private void admitAgain() {
      try {
        admission = QueryAdmissionGate.getInstance()
            .admit(GlobalConfiguration.QUERY_QUEUE_TIMEOUT.getValueAsLong(), statement::isTerminated);
      } catch (final QueryAdmissionException e) {
        // A statement terminated while it waited fails as terminated
        statement.checkNotTerminated(what);
        throw e;
      }
    }

    /** Runs on the thread that terminates the statement, which must not wait. */
    private void terminated() {
      final long mark = writeMark;
      if ((mark & 1) == 0)
        // No write in progress: the statement stops at its next check, the one ahead of the next write at the latest
        return;

      final int configured = server.getConfiguration().getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
      final int timeout = configured > 0 ? configured : (Integer) GlobalConfiguration.NETWORK_SOCKET_TIMEOUT.getDefValue();
      // One thread for each statement terminated in the middle of a write, for as long as that write lasts at most: the next one
      // does not start
      final Thread watch = new Thread(() -> {
        try {
          long seen = mark;
          while (true) {
            Thread.sleep(timeout);
            synchronized (this) {
              final long now = writeMark;
              if ((now & 1) == 0)
                return;
              if (now == seen) {
                disconnect();
                break;
              }
              seen = now;
            }
          }
          LogManager.instance().log(PostgresNetworkExecutor.this, Level.WARNING,
              "PSQL: connection %d closed: statement %s was terminated and its last write made no progress for %d ms", processId,
              statement.getId(), timeout);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }, Constants.PRODUCT + "-postgres-terminate/" + processId);
      watch.setDaemon(true);
      watch.start();
    }

    @Override
    public void close() {
      termination.close();
      admission.close();
    }
  }

  private int copyOutAdmitted(final PostgresCopyStatement copy, final String language, final Object[] parameters,
      final Statement parsed, final QueryProfile profile, final RowStream stream) throws IOException {
    final String queryText = copy.getQuery();
    final long engineStart = System.nanoTime();

    Map<String, PostgresType> columns = "sql".equalsIgnoreCase(language) ? getColumnsFromQuerySchema(queryText, parsed) : null;

    final ResultSet resultSet;
    if (parsed != null) {
      final long metricsStart = QueryMetricsRecorder.Holder.startNanos();
      try {
        resultSet = executeParsed(parsed, language, queryText, parameters);
      } finally {
        QueryMetricsRecorder.Holder.record(metricsStart, database.getName(), language, "command");
      }
    } else
      resultSet = database.command(language, toEngineText(language, queryText), server.getConfiguration(), parameters);

    // From here to the end the result set is owned by this method and closed on every exit - a refusal below, a
    // failure while streaming - and NOT closed twice: browseAndCacheBoundedResultSet closes what it materializes.
    boolean resultSetOpen = true;
    try (final PostgresSessionHeap.Charge rowsCharge = heap.newCharge(ROWS_OPERATION)) {
      List<Result> buffered = null;
      if (columns == null || columns.isEmpty()) {
        resultSetOpen = false;
        buffered = browseAndCacheBoundedResultSet(resultSet, rowsCharge);
        columns = getColumns(buffered, resolveQueryTargetType(parsed), resolveAliasToSourceProperty(parsed));
        applyDeclaredColumns(parsed, buffered, columns);
        if (columns.isEmpty() && buffered.isEmpty()) {
          final Map<String, PostgresType> schemaColumns = resolveEmptyResultSchemaColumns(queryText, language, parameters, parsed);
          if (schemaColumns != null)
            columns = schemaColumns;
        }
      }
      profile.addEngineNanos(System.nanoTime() - engineStart);
      return copyOut(copy, columns, buffered != null ? takingRows(buffered) : resultSet, buffered == null, profile, stream);
    } finally {
      if (resultSetOpen)
        resultSet.close();
    }
  }

  /**
   * The wire half of {@link #copyOut(PostgresCopyStatement, String, Object[], Statement, QueryProfile)}: frames the
   * rows {@code rows} yields, under the columns already fixed for them.
   *
   * @param live whether the engine produces the rows as they are read. Rows read ahead need no slot after the first batch
   */
  private int copyOut(final PostgresCopyStatement copy, final Map<String, PostgresType> columns, final Iterator<Result> rows,
      final boolean live, final QueryProfile profile, final RowStream stream) throws IOException {

    final long serStart = System.nanoTime();
    final String[] names = columns.keySet().toArray(new String[0]);
    final PostgresType[] types = columns.values().toArray(new PostgresType[0]);
    final boolean binary = copy.getFormat() == PostgresCopyStatement.Format.BINARY;
    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL:-> CopyOutResponse: %s, %d columns: %s (thread=%s)", copy.getFormat(),
          names.length, columns.keySet(), Thread.currentThread().threadId());

    Binary out = new Binary();
    // CopyOutResponse, written with the first batch: a write of its own would give the slot back before any row is produced
    out.putByte((byte) 'H');
    out.putInt(4 + 1 + 2 + 2 * names.length);
    out.putByte((byte) (binary ? 1 : 0));
    out.putShort((short) names.length);
    for (int i = 0; i < names.length; i++)
      out.putShort((short) (binary ? 1 : 0));

    Binary payload = new Binary();
    StringBuilder line = new StringBuilder();
    // One encoder and one byte buffer for every text row: encoding the line straight from the StringBuilder
    // skips the String and the byte[] a toString().getBytes() would allocate per row, on the bulk path.
    final CharsetEncoder encoder = binary ? null : DatabaseFactory.getDefaultCharset().newEncoder()
        .onMalformedInput(CodingErrorAction.REPLACE).onUnmappableCharacter(CodingErrorAction.REPLACE);
    ByteBuffer encoded = binary ? null : ByteBuffer.allocate(COPY_ENCODE_BUFFER);

    if (binary) {
      // Left unflushed here, on purpose: PostgreSQL's own copyto.c appends this header to the row buffer without
      // ending a CopyData message, so it travels together with the first row below (or, with zero rows, with the
      // trailer) - the exact framing the Arrow ADBC driver's TupleReader relies on, reading the header and the
      // first row out of the same PQgetCopyData() chunk (issue #7188, comment 5647328956).
      payload.putByteArray(COPY_BINARY_SIGNATURE);
      payload.putInt(0); // flags: no OIDs
      payload.putInt(0); // header extension length
    } else if (copy.isHeader()) {
      copy.appendHeader(line, columns.keySet());
      encoded = appendCopyData(out, line, encoder, encoded);
    }

    int count = 0;
    try (final PostgresRowHeap rowHeap = new PostgresRowHeap(heap)) {
      while (rows.hasNext()) {
        final Result row = rows.next();
        if (row == null)
          continue;

        checkRowFitsAnnouncedColumns(row, columns);

        final Map<String, Object> properties = ResultInternal.propertiesOf(row);
        if (binary) {
          payload.putShort((short) names.length);
          for (int i = 0; i < names.length; i++)
            types[i].serializeAsBinary(types[i], payload, columnValue(row, names[i], properties), rowHeap);
          appendCopyData(out, payload);
        } else {
          // Each value is counted before it is appended, so a row that does not fit is refused before all of it is built
          for (int i = 0; i < names.length; i++) {
            final String text = types[i].toText(types[i], columnValue(row, names[i], properties), rowHeap);
            final int length = text != null ? text.length() : 0;
            final int start = line.length();
            rowHeap.written(length);
            copy.appendValue(line, text, names, i);
            // the delimiter, the quotes and the escapes, or the NULL marker
            rowHeap.written(line.length() - start - length);
          }
          rowHeap.written(1);
          copy.endRow(line);
          encoded = appendCopyData(out, line, encoder, encoded);
        }
        count++;

        // Asked with the slot still held, as it may read on. The last batch is written below
        if (out.position() >= COPY_FLUSH_THRESHOLD && rows.hasNext()) {
          stream.write(out, true, live);
          out = reusableBuffer(out);
        }

        // What a large row made grow is not kept for the rows after it
        payload = reusableBuffer(payload);
        if (line.capacity() > MAX_REUSED_BUFFER)
          line = new StringBuilder();
        if (encoded != null && encoded.capacity() > MAX_REUSED_BUFFER)
          encoded = ByteBuffer.allocate(COPY_ENCODE_BUFFER);
        rowHeap.endRow();
      }
    }

    if (binary) {
      payload.putShort((short) -1); // trailer
      appendCopyData(out, payload);
    }
    stream.write(out, true, false);

    writeMessage("copy done", null, 'c', 4);
    profile.addSerializationNanos(System.nanoTime() - serStart);

    if (DEBUG)
      LogManager.instance().log(this, Level.INFO, "PSQL:-> %d row(s) copied out (thread=%s)", count, Thread.currentThread().threadId());
    return count;
  }

  /**
   * Refuses a row carrying a property the {@code CopyOutResponse} did not announce, instead of streaming the row
   * without it (issue #7470).
   * <p>
   * A COPY stream fixes its column set before the first row, the way {@code RowDescription} fixes it for a query,
   * and a type in this schemaless engine can hold rows of different shapes - so a column set resolved from the
   * declared schema and a sampled row is a good answer, not a provably complete one. Dropping what it did not
   * predict is the one outcome an export must not have: the file looks complete and the loss surfaces downstream.
   * The message names the column and the way to get it: list the columns in the COPY itself, which fixes them by
   * construction and is then exact.
   * <p>
   * A query whose projection already names its columns cannot trip this - its rows carry exactly those - so the
   * check costs a map lookup per property on the paths where it can never fire. Both the element's properties and
   * the result's own are walked, deliberately: that is exactly what {@link #columnNamesOf(Result, Map)} feeds the map
   * this checks against, so the two can never disagree about what a row carries. They are walked rather than
   * unioned through that method because this runs per row on the bulk path and the union allocates a set.
   */
  private static void checkRowFitsAnnouncedColumns(final Result row, final Map<String, PostgresType> columns) {
    if (row.isElement()) {
      final Set<String> excludes = projectionExcludes(row);
      for (final String name : row.getElement().get().getPropertyNames())
        if (!columns.containsKey(name) && (excludes == null || !excludes.contains(name)))
          throw unannouncedCopyColumn(name, columns);
    }
    for (final String name : row.getPropertyNames())
      if (!columns.containsKey(name))
        throw unannouncedCopyColumn(name, columns);
  }

  private static PostgresCopyStatement.CopyException unannouncedCopyColumn(final String name,
      final Map<String, PostgresType> columns) {
    return new PostgresCopyStatement.CopyException(
        "a row of this COPY carries column \"" + name + "\", which is not among the columns the stream announced ("
            + String.join(", ", columns.keySet().stream().map(PostgresCatalog::announcedName).toList())
            + "): this type stores rows of different shapes, and a COPY cannot add a column once its stream has "
            + "started. List the columns to export in the COPY itself - COPY <table> (" + name
            + ", ...) TO STDOUT, or COPY (SELECT " + name + ", ... FROM <table>) TO STDOUT - so its column set is "
            + "exact", PostgresCopyStatement.SQLSTATE_FEATURE_NOT_SUPPORTED);
  }

  /**
   * Frames the bytes in {@code payload} as one {@code CopyData} message into {@code out} and resets the payload.
   */
  private static void appendCopyData(final Binary out, final Binary payload) {
    payload.flip();
    final int length = payload.getByteBuffer().limit();
    out.putByte((byte) 'd');
    out.putInt(4 + length);
    out.putBuffer(payload.getByteBuffer());
    payload.clear();
  }

  /**
   * Frames the text in {@code line} as one {@code CopyData} message into {@code out}, encoded through
   * {@code encoder} into {@code encoded}, and resets the line. Returns the byte buffer to use next time: the one
   * given, or a larger one when a row did not fit - a row is never split across messages, and a single oversized
   * value grows the buffer once rather than failing.
   */
  private static ByteBuffer appendCopyData(final Binary out, final StringBuilder line, final CharsetEncoder encoder,
      ByteBuffer encoded) {
    final CharBuffer chars = CharBuffer.wrap(line);
    while (true) {
      encoded.clear();
      encoder.reset();
      final CoderResult result = encoder.encode(chars, encoded, true);
      if (result.isUnderflow() && encoder.flush(encoded).isUnderflow())
        break;
      // Did not fit: size for the worst case of what is left and start the row over.
      final long worstCase = (long) Math.ceil(line.length() * (double) encoder.maxBytesPerChar()) + 16;
      if (worstCase > Integer.MAX_VALUE - 1024)
        throw PostgresRowHeap.rowTooLarge();
      encoded = ByteBuffer.allocate((int) Math.max(encoded.capacity() * 2L, worstCase));
      chars.rewind();
    }
    encoded.flip();
    out.putByte((byte) 'd');
    out.putInt(4 + encoded.remaining());
    out.putBuffer(encoded);
    line.setLength(0);
    return encoded;
  }

  /**
   * @param messageBodyLength the bytes the message declared after its length field: every size and count inside it has to fit in
   *                          what is left of them, so nothing is sized from a number the message cannot back
   */
  private void bindCommand(final long messageBodyLength) {
    // Track read progress so a mid-message exception can drain the remaining Bind bytes
    // and keep the channel aligned for the next message.
    int totalParamValues = 0;
    int paramsConsumed = 0;
    boolean resultFormatSectionRead = false;
    // The bytes of the message not read yet
    long bytesLeft = messageBodyLength;
    try {
      // BIND
      final String portalName = readString(bytesLeft);
      if (portalName == null) {
        refuseMessageAndClose("bind message has a portal name that is too long or not terminated within the message");
        return;
      }
      bytesLeft -= lastStringBytes;
      final String sourcePreparedStatement = readString(bytesLeft);
      if (sourcePreparedStatement == null) {
        refuseMessageAndClose("bind message has a statement name that is too long or not terminated within the message");
        return;
      }
      bytesLeft -= lastStringBytes;
      if (bytesLeft < BIND_MIN_FIELDS_LENGTH) {
        // The names left no room for the three counts that follow them
        refuseMessageAndClose("bind message is shorter than its contents");
        return;
      }

      // THE DESTINATION PORTAL IS INVALIDATED BEFORE ANYTHING THAT CAN FAIL (issue #8071), the Bind-side twin of
      // parseCommand()'s rule for prepared statements (issue #7906). The registration further down runs only on
      // the success path, so a Bind that failed - a parameter PostgresType.deserialize() refuses (the catch arm
      // below), or the aborted-block refusal - used to leave the PREVIOUS portal bound under this name, and an
      // Execute of that name in a later round trip found a portal already executed and answered it with a success
      // tag, for a statement the client had just been told was not bound. PostgreSQL never leaves one usable
      // either: exec_bind_message() replaces the unnamed portal before converting any parameter, and every error
      // aborts the transaction the old portal belonged to. A Bind is always a request to replace the name, so a
      // failed one leaves no portal under it; the only exception is skip-until-Sync, where PostgreSQL DISCARDS
      // the message unread and it must leave the name exactly as it found it - the same boundary parseCommand()
      // draws. skipUntilSync cannot change while the rest of this message is read, so it is safe to test here.
      // A NAMED portal is not replaced at all (issue #11034): a Bind naming a live one is refused with 42P03 below and the
      // portal is left alone. That failure, like any other, aborts the block the portal lives in, so it cannot answer again:
      // an implicit block drops it at Sync, an explicit one refuses its Execute until COMMIT/ROLLBACK drops it.
      if (!skipUntilSync && portalName.isEmpty())
        releasePortal(portals.remove(portalName));

      // Look up the prepared statement (stored during PARSE) and create THIS Bind's own independent portal
      // from it (issue #6660 / CodeRabbit review on #6658). PARSE's PostgresPortal is a read-only template
      // from here on - bindFrom() copies what PARSE already fixed for the statement (query, sqlStatement,
      // parameter types, and any response PARSE precomputed for BEGIN/COMMIT/ROLLBACK or a resolved catalog,
      // SHOW or system-query answer, whose rows every portal of the statement shares read-only) into a fresh
      // object, so that two portal names bound from the same statement - or the same portal name re-bound
      // without a new Parse, which is exactly what asyncpg's/pgjdbc's statement caching does for a repeated
      // query - never share mutable execution state (parameterValues, resultCursor, cursor, suspended...).
      // Without this, a later Bind on one portal name could
      // silently reset or overwrite another already-bound (possibly suspended) portal from the same statement,
      // since both names used to point at the very same object.
      // If the prepared statement is missing/closed, use a consume-only throwaway portal to drain parameters
      // off the wire and avoid channel framing corruption, without resurrecting any previously bound portal.
      final PostgresPortal preparedStatement = preparedStatements.get(sourcePreparedStatement);
      if (preparedStatement != null && preparedStatement.parsedAtSync == syncs)
        // run by the exchange that parsed it, even when an earlier failure has that exchange skip this Bind (issue #11838)
        preparedStatement.preparedWhileRunning = true;
      final PostgresPortal portal = preparedStatement != null ? PostgresPortal.bindFrom(preparedStatement) : new PostgresPortal("", "sql");

      if (DEBUG)
        LogManager.instance()
            .log(this, Level.INFO, "PSQL: bind (portal=%s) -> %s (thread=%s)", portalName, sourcePreparedStatement,
                Thread.currentThread().threadId());

      final int paramFormatCount = channel.readUnsignedShort();
      bytesLeft -= 2;
      if (DEBUG)
        LogManager.instance().log(this, Level.INFO, "PSQL: bind paramFormatCount=%d (thread=%s)",
            paramFormatCount, Thread.currentThread().threadId());
      // What has to follow the format codes: the parameter count and the result format count
      if (paramFormatCount * 2L + 4 > bytesLeft) {
        refuseMessageAndClose("bind message declares " + paramFormatCount + " parameter formats, more than its length holds");
        return;
      }
      if (paramFormatCount > 0) {
        portal.parameterFormats = new ArrayList<>(paramFormatCount);
        for (int i = 0; i < paramFormatCount; i++) {
          final int formatCode = channel.readUnsignedShort();
          portal.parameterFormats.add(formatCode);
        }
        bytesLeft -= paramFormatCount * 2L;
      }

      final int paramValuesCount = channel.readUnsignedShort();
      bytesLeft -= 2;
      // A value takes at least its 4-byte length, and the result format count follows the values
      if (paramValuesCount * 4L + 2 > bytesLeft) {
        refuseMessageAndClose("bind message declares " + paramValuesCount + " parameters, more than its length holds");
        return;
      }
      totalParamValues = paramValuesCount;
      if (DEBUG)
        LogManager.instance().log(this, Level.INFO, "PSQL: bind paramValuesCount=%d (thread=%s)",
            paramValuesCount, Thread.currentThread().threadId());

      // PostgreSQL's exec_bind_message() refuses both mismatches with 08P01 before anything runs (issue #11018). A Bind short of
      // a value left its $N to the engine, which reads a $N with nothing bound at its position as the variable of that name:
      // an UPDATE wrote NULL and answered success. The values are still read off the wire, but not deserialized.
      // A format code that is neither text nor binary comes after them, in PostgreSQL's order and with its SQLSTATE: 22023
      // (invalid_parameter_value), raised for the codes that apply to a parameter, so a lone code of a Bind without parameters
      // is not looked at. It reached the decoder, which answered it as a server fault (XX000) (issue #15129).
      final String bindViolation;
      String bindViolationSqlState = SQLSTATE_PROTOCOL_VIOLATION;
      if (paramFormatCount > 1 && paramFormatCount != paramValuesCount)
        bindViolation = "bind message has " + paramFormatCount + " parameter formats but " + paramValuesCount + " parameters";
      else if (preparedStatement != null && paramValuesCount != requiredParameters(preparedStatement))
        bindViolation = "bind message supplies " + paramValuesCount + " parameters, but prepared statement \"" + sourcePreparedStatement
            + "\" requires " + requiredParameters(preparedStatement);
      else {
        final int unsupportedParameterFormat = paramValuesCount > 0 ? firstUnsupportedFormat(portal.parameterFormats) : -1;
        if (unsupportedParameterFormat < 0)
          bindViolation = null;
        else {
          bindViolation = "unsupported format code: " + unsupportedParameterFormat;
          bindViolationSqlState = SQLSTATE_INVALID_PARAMETER_VALUE;
        }
      }

      if (paramValuesCount > 0) {
        portal.parameterValues = new ArrayList<>(paramValuesCount);
        for (int i = 0; i < paramValuesCount; i++) {
          if (DEBUG)
            LogManager.instance().log(this, Level.INFO, "PSQL: bind reading param %d size (thread=%s)", i, Thread.currentThread().threadId());
          final long paramSize = channel.readUnsignedInt();
          bytesLeft -= 4;
          if (DEBUG)
            LogManager.instance().log(this, Level.INFO, "PSQL: bind param %d size=%d (thread=%s)", i, paramSize, Thread.currentThread().threadId());

          if (paramSize == NULL_PARAM_LENGTH) {
            // Postgres protocol NULL sentinel: a declared length of -1 (0xFFFFFFFF unsigned), with no
            // value bytes following. Must be checked before the max-size guard below, since the unsigned
            // reading of -1 is far larger than any realistic configured limit.
            portal.parameterValues.add(null);
            paramsConsumed = i + 1;
            continue;
          }

          if (paramSize > server.getConfiguration().getValueAsInteger(GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE)) {
            // The value bytes for this parameter were never read, so the channel cannot be safely
            // resynchronized without draining a client(attacker)-controlled amount of data - that would
            // either reintroduce an unbounded read or block the connection thread indefinitely if the
            // declared bytes never arrive. Tell the client why, then close the connection outright
            // rather than gamble on realigning the stream.
            refuseMessageAndClose("Postgres bind parameter too large: " + paramSize + " bytes (max "
                + server.getConfiguration().getValueAsInteger(GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE) + ")");
            return;
          }
          // The value, the lengths of the values after it and the result format count all have to fit in what is left
          if (paramSize + 4L * (paramValuesCount - i - 1) + 2 > bytesLeft) {
            refuseMessageAndClose("bind parameter " + (i + 1) + " declares " + paramSize + " bytes, but the message has " + bytesLeft
                + " left");
            return;
          }
          bytesLeft -= paramSize;
          final byte[] paramValue = readBindValue((int) paramSize);
          // The length prefix and value bytes for this parameter are now fully consumed off the wire,
          // regardless of whether deserialize() below succeeds. Advance paramsConsumed here (rather than
          // after a successful deserialize()) so the catch block's drain/recovery loop always restarts at
          // the correct wire offset if deserialize() throws.
          paramsConsumed = i + 1;
          if (DEBUG)
            LogManager.instance().log(this, Level.INFO, "PSQL: bind param %d value read (thread=%s)", i, Thread.currentThread().threadId());

          if (bindViolation != null)
            // Refused once the message is consumed: converting a value that will never be bound could only fail differently
            continue;

          // Determine format code according to PostgreSQL protocol:
          // - If paramFormatCount == 0: all parameters use text format (0)
          // - If paramFormatCount == 1: all parameters use that single format code
          // - Otherwise: each parameter uses its corresponding format code
          final int formatCode;
          if (portal.parameterFormats == null || portal.parameterFormats.isEmpty()) {
            formatCode = 0; // Default to text format
          } else if (portal.parameterFormats.size() == 1) {
            formatCode = portal.parameterFormats.get(0); // Single format for all
          } else {
            formatCode = portal.parameterFormats.get(i); // Per-parameter format
          }

          // Determine type code - use UNSPECIFIED (0) if not declared in PARSE
          final long typeCode = portal.parameterTypes != null && i < portal.parameterTypes.size()
              ? portal.parameterTypes.get(i)
              : 0L; // UNSPECIFIED type

          if (DEBUG)
            LogManager.instance().log(this, Level.INFO, "PSQL: bind deserializing param %d typeCode=%d formatCode=%d (thread=%s)",
                i, typeCode, formatCode, Thread.currentThread().threadId());
          try {
            portal.parameterValues.add(PostgresType.deserialize(typeCode, formatCode, paramValue));
          } catch (final PostgresType.UnsupportedTypeException e) {
            // the row type of a relation is named in pg_type, so the refusal names it too (issue #13978)
            throw e.withRowType(PostgresCatalog.rowTypeNameOf(database, typeCode));
          }
          if (DEBUG)
            LogManager.instance().log(this, Level.INFO, "PSQL: bind param %d deserialized (thread=%s)", i, Thread.currentThread().threadId());
        }
      }

      if (DEBUG)
        LogManager.instance().log(this, Level.INFO, "PSQL: bind reading resultFormatCount (thread=%s)", Thread.currentThread().threadId());
      final int resultFormatCount = channel.readUnsignedShort();
      bytesLeft -= 2;
      // The result format codes are the last field: they take what is left of the message, no less and no more
      if (resultFormatCount * 2L != bytesLeft) {
        refuseMessageAndClose("bind message declares " + resultFormatCount + " result formats, but the message has " + bytesLeft
            + " bytes left for them");
        return;
      }
      if (resultFormatCount > 0) {
        portal.resultFormats = new ArrayList<>(resultFormatCount);
        for (int i = 0; i < resultFormatCount; i++) {
          final int resultFormat = channel.readUnsignedShort();
          portal.resultFormats.add(resultFormat);
        }
        if (DEBUG)
          LogManager.instance().log(this, Level.INFO, "PSQL: bind resultFormats=%s (0=text, 1=binary) (thread=%s)",
              portal.resultFormats, Thread.currentThread().threadId());
      }
      resultFormatSectionRead = true;

      // The Bind message is already fully consumed off the wire at this point (parameter values and
      // result-format codes), so neither exit below needs a drain.
      if (skipUntilSync)
        // Discarded until the next Sync, with no reply: the ErrorResponse that opened this state is the only
        // answer the client is owed for everything up to its Sync. Checked BEFORE the aborted-block refusal
        // below, the way describeCommand() and executeCommand() check it, so a Bind the client had already
        // pipelined behind the failing message gets no second ErrorResponse of its own.
        return;

      if (bindViolation != null && preparedStatement != null) {
        // Ahead of the aborted-block refusal, in PostgreSQL's order. A Bind from a missing statement is refused for that below
        setExtendedProtocolError();
        writeError(ERROR_SEVERITY.ERROR, bindViolation, bindViolationSqlState);
        return;
      }

      // A result format code that is neither text nor binary was read as text. PostgreSQL refuses it with the same 22023, when
      // the portal sends its first row; here the Bind is refused, so a portal that could not send its rows is never created
      final int unsupportedResultFormat = firstUnsupportedFormat(portal.resultFormats);
      if (unsupportedResultFormat >= 0 && preparedStatement != null) {
        setExtendedProtocolError();
        writeError(ERROR_SEVERITY.ERROR, "unsupported format code: " + unsupportedResultFormat, SQLSTATE_INVALID_PARAMETER_VALUE);
        return;
      }

      if (errorInTransaction && !endsTransactionBlock(preparedStatement)) {
        // A prepared COMMIT/ROLLBACK/END is let through (issue #8029): it is the statement that ends the block, and
        // executeCommand() runs it as the rollback it has to be. Refusing it here left a client that reuses a cached
        // transaction-end statement - Bind+Execute with no Parse - no way out of the aborted block at all.
        // Reached when the block is aborted but the discard state is not set: the failure came from the simple
        // query protocol, or a Sync has since been processed. Mirror the simple-query fix from #6542/#6457 and
        // refuse with an ErrorResponse instead of silently returning, so the client knows this Bind never ran
        // (issue #6545). errorInTransaction stays set until COMMIT/ROLLBACK/END ends the block, and this refusal
        // is an ErrorResponse like any other, so it re-enters skip-until-Sync - the Execute the client already
        // pipelined behind this Bind must not run. The portal previously bound under that name is already gone
        // (removed at the top of this method, issue #8071), so an Execute after the block ends finds none either.
        refuseInAbortedTransaction();
        return;
      }

      // Store this Bind's own portal under the portal name (which may be empty for unnamed portal) - always,
      // even when portalName equals sourcePreparedStatement, since this is a fresh clone now rather than the
      // statement's own template object (issue #6660 / CodeRabbit review on #6658).
      // This is necessary because EXECUTE looks up portals by portal name, not prepared statement name.
      // PostgreSQL protocol: PARSE creates "prepared statement", BIND creates "portal" from it.
      // If the source prepared statement was closed or non-existent, the Bind is refused (issue #8211) rather than
      // answered BindComplete for a portal it never registered. Any portal previously bound under this name was
      // already removed at the top of this method (issue #8071).
      if (preparedStatement == null) {
        refuseMissingPreparedStatement(sourcePreparedStatement);
        return;
      }

      if (refuseLiveNamedPortal(portalName))
        return;

      registerPortal(portalName, portal, messageBodyLength);
      if (DEBUG)
        LogManager.instance().log(this, Level.INFO, "PSQL: bind stored portal under name '%s' (thread=%s)",
            portalName, Thread.currentThread().threadId());

      writeMessage("bind complete", null, '2', 4);

    } catch (final Exception e) {
      // Best-effort drain of the remaining Bind message so the channel stays aligned
      // for the next message in the pipelined client request (Describe, Execute, Sync).
      boolean drainedCleanly = true;
      try {
        for (int i = paramsConsumed; i < totalParamValues; i++) {
          if (bytesLeft < 4) {
            // The message ends before the length of this value
            drainedCleanly = false;
            break;
          }
          final long sz = channel.readUnsignedInt();
          bytesLeft -= 4;
          if (sz == NULL_PARAM_LENGTH)
            continue;
          if (sz > server.getConfiguration().getValueAsInteger(GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE) || sz > bytesLeft) {
            // Same reasoning as the main loop's guard: draining a declared-but-undelivered amount of
            // data risks an unbounded/blocking read, so give up on resyncing rather than attempt it.
            drainedCleanly = false;
            break;
          }
          bytesLeft -= sz;
          // Skipped as it arrives: nothing is sized from the declared length
          if (sz > 0)
            channel.getDataInput().skipNBytes(sz);
        }
        if (drainedCleanly && !resultFormatSectionRead) {
          if (bytesLeft < 2)
            // The message ends before the result format count
            drainedCleanly = false;
          else {
            final int resultFormatCount = channel.readUnsignedShort();
            bytesLeft -= 2;
            if (resultFormatCount * 2L != bytesLeft)
              // The codes are the last field and take what is left of the message: waiting for more would wait on the next message
              drainedCleanly = false;
            else
              channel.getDataInput().skipNBytes(resultFormatCount * 2L);
          }
        }
      } catch (final Exception ignored) {
        // If even the drain fails the channel is unrecoverable; the error response below
        // still goes out and the client will see the failure.
        drainedCleanly = false;
      }
      setExtendedProtocolError();
      writeError(ERROR_SEVERITY.ERROR, clientMessage("Error on parsing bind message: " + e.getMessage(), e), sqlStateFor(e));
      if (!drainedCleanly)
        shutdown = true;
    }
  }

  /**
   * Reads a Bind parameter value of {@code size} bytes. Up to {@link #BIND_VALUE_READ_STEP} it is read straight into its array;
   * beyond that it is taken in pieces of that size and put together once it has all arrived, so a client that declares a long
   * value and stops sending holds the bytes it sent and not the length it declared.
   */
  private byte[] readBindValue(final int size) throws IOException {
    final DataInputStream input = channel.getDataInput();
    if (size <= BIND_VALUE_READ_STEP) {
      final byte[] value = new byte[size];
      input.readFully(value);
      return value;
    }

    final List<byte[]> pieces = new ArrayList<>();
    for (int remaining = size; remaining > 0; ) {
      final byte[] piece = new byte[Math.min(remaining, BIND_VALUE_READ_STEP)];
      input.readFully(piece);
      pieces.add(piece);
      remaining -= piece.length;
    }

    final byte[] value = new byte[size];
    int offset = 0;
    for (final byte[] piece : pieces) {
      System.arraycopy(piece, 0, value, offset, piece.length);
      offset += piece.length;
    }
    return value;
  }

  /**
   * Answers a message whose own sizes do not fit its length with a FATAL protocol error and ends the connection: what follows in
   * the stream cannot be told apart from the rest of the message, so there is no point to resume reading from.
   */
  private void refuseMessageAndClose(final String message) {
    refuseMessageAndClose(message, SQLSTATE_PROTOCOL_VIOLATION);
  }

  private void refuseMessageAndClose(final String message, final String sqlState) {
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.FATAL, message, sqlState);
    shutdown = true;
  }

  /**
   * Reads a name that must take exactly {@code bytes} bytes of its message, terminator included (issue #15572). A name read up
   * to its first zero byte, wherever that is, took the messages behind an unterminated one as part of the name, and left what
   * follows an early terminator to be read as the next message.
   *
   * @return the name, or null when it does not fit, in which case the message is refused and the connection is closing
   */
  private String readLastString(final long bytes, final String messageName) throws IOException {
    final String name = readString(bytes);
    if (name == null) {
      refuseMessageAndClose(messageName + " message has a name that is too long or not terminated within the message");
      return null;
    }
    if (lastStringBytes != bytes) {
      refuseMessageAndClose(messageName + " message declares " + (bytes - lastStringBytes) + " bytes more than its contents");
      return null;
    }
    return name;
  }

  /** The first format code of a Bind that is neither text (0) nor binary (1), which PostgreSQL refuses with 22023, or -1. */
  private static int firstUnsupportedFormat(final List<Integer> formats) {
    if (formats != null)
      for (int i = 0; i < formats.size(); i++) {
        final int format = formats.get(i);
        if (format != 0 && format != 1)
          return format;
      }
    return -1;
  }

  /**
   * Reads and ignores a CopyData, CopyDone or CopyFail received outside a COPY, up to the length PostgreSQL reads of each. The
   * body is skipped as it arrives, counted as a long: nothing is sized from the declared length, and a body of 2 GB or more is
   * not cut to an int, which left the rest of it in the stream to be read as messages.
   */
  private void ignoreCopyMessage(final char type, final long bodyLength) throws IOException {
    if (bodyLength < 0 || bodyLength + 4 > (type == 'd' ? MAX_COPY_DATA_LENGTH : MAX_SMALL_MESSAGE_LENGTH)) {
      // PostgreSQL's pq_getmessage(): FATAL, the stream cannot be read past a message that is not read
      writeError(ERROR_SEVERITY.FATAL, "invalid message length", SQLSTATE_PROTOCOL_VIOLATION);
      fatalErrorSent = true;
      shutdown = true;
      return;
    }
    if (bodyLength > 0)
      channel.getDataInput().skipNBytes(bodyLength);
  }

  /**
   * Reads what has already arrived of the body of a message that was refused with a FATAL error, once the error is written:
   * closing a socket with unread data resets it, and the client can then lose the error. Only the bytes at hand and no more than
   * {@link #MAX_SMALL_MESSAGE_LENGTH}: a client that declared a body and did not send it is not waited for.
   */
  private void drainRefusedMessage(final long bodyLength) {
    try {
      final DataInputStream input = channel.getDataInput();
      final long toSkip = Math.min(Math.min(bodyLength, MAX_SMALL_MESSAGE_LENGTH), input.available());
      if (toSkip > 0)
        input.skipNBytes(toSkip);
    } catch (final IOException e) {
      // The connection is closing anyway
    }
  }

  /** A message whose type is not one its reader accepts. Nothing of its body has been read. */
  private static final class UnexpectedMessageTypeException extends PostgresProtocolException {
    private final char type;
    private final long bodyLength;

    private UnexpectedMessageTypeException(final char type, final long bodyLength, final String messageName) {
      super("Unexpected message type " + (int) type + " for message " + messageName);
      this.type = type;
      this.bodyLength = bodyLength;
    }
  }

  private void parseCommand(final long messageBodyLength) {
    // The statement as its engine is handed it, which the answer to a refusal is decided from: null until the text is read
    Query query = null;
    try {
      // PARSE
      final String portalName = readString(messageBodyLength);
      if (portalName == null) {
        refuseMessageAndClose("parse message has a statement name that is too long or not terminated within the message");
        return;
      }
      long bytesLeft = messageBodyLength - lastStringBytes;

      final String statementTextAsSent = readStatementText(bytesLeft);
      if (statementTextAsSent == null) {
        if (statementTextTooLong)
          refuseMessageAndClose("parse message has a statement text " + statementTooLongMessage(), SQLSTATE_PROGRAM_LIMIT_EXCEEDED);
        else
          refuseMessageAndClose("parse message has a statement text that is not terminated within the message");
        return;
      }
      bytesLeft -= lastStringBytes;

      // Normalized HERE, once, for every branch below and for everything that reads portal.query later (issue
      // #8245): PostgresTransactionStatement.parse() matches whole tokens up to the end of the text, and
      // PostgresCommandTag reads portal.query for the command tag. The healthy transaction-control branch used to read the
      // raw wire text, so "BEGIN;", "COMMIT;", "\nCOMMIT" or "COMMIT " fell through to sqlEngine.parse(), whose
      // grammar accepts them (parse : statement SEMICOLON? EOF): the ENGINE began/committed/rolled back at
      // Execute while the protocol's own block state - explicitTransactionStarted, errorInTransaction, the
      // ReadyForQuery status byte - never moved, so a statement pipelined after a failure inside the block still
      // ran and was committed. The same normalization queryCommand() applies to its own text.
      final String statementText = normalizeStatementText(statementTextAsSent);
      if (bytesLeft < 2) {
        // The strings left no room for the count of parameter types
        refuseMessageAndClose("parse message is shorter than its contents");
        return;
      }
      // The whole message is read before anything about the statement can be refused (its language marker below): a
      // refusal answered with the declared parameter types still unread would leave them to be read as the next message
      final int paramCount = channel.readUnsignedShort();
      bytesLeft -= 2;
      // The declared types are the last field: each takes 4 bytes, and they take what is left of the message, no less and no more
      if (paramCount * 4L != bytesLeft) {
        refuseMessageAndClose("parse message declares " + paramCount + " parameter types, but the message has " + bytesLeft
            + " bytes left for them");
        return;
      }
      final long[] declaredTypes = new long[paramCount];
      for (int i = 0; i < paramCount; i++)
        declaredTypes[i] = channel.readUnsignedInt();

      statementConformingStrings = sessionSettings.standardConformingStrings();
      // Counted on the text the engine lexes, where a $N is resolved: the wire text still carries PostgreSQL's literals, whose
      // backslashes mean something else under standard_conforming_strings (issue #11018 review). Reused for the parse below
      final String engineText;
      try {
        query = getLanguageAndQuery(statementText);
        engineText = toEngineText(query.language, query.query);
      } catch (final PostgresQueryLanguages.Refusal | CommandParsingException refusal) {
        // A pipeline that already failed discards this Parse unanswered, and an aborted block refuses it, as they do every
        // other statement below: a refused marker, or a text whose literals cannot be read, is no transaction-end statement, the
        // one thing still accepted there
        if (skipUntilSync)
          return;
        if (errorInTransaction) {
          refuseParseInAbortedTransaction(portalName);
          return;
        }
        // Not left for a Bind to find, as below for a statement refused later
        if (portalName.isEmpty())
          dropPreparedStatement(portalName);
        throw refusal;
      }

      final PostgresPortal portal = new PostgresPortal(query.query, query.language);
      portal.standardConformingStrings = statementConformingStrings;
      // The type PostgreSQL infers for a placeholder the client left untyped: the count of a LIMIT, SKIP, OFFSET or FETCH FIRST is a
      // bigint, so a driver that sends it as text (node-postgres, libpq, pgjdbc with stringtype=unspecified) or reads the type out of
      // ParameterDescription (asyncpg, pgx, tokio-postgres) is understood, where a text value was refused by the engine as not a number.
      // Collected by the scan that counts the placeholders, so the statement text is still read once per Parse
      final BitSet rowCountPlaceholders = new BitSet();
      final int highestPlaceholder = scanPlaceholders(engineText, rowCountPlaceholders);
      final long rowCountType = PostgresType.LONG.code;

      if (paramCount > 0) {
        portal.parameterTypes = new ArrayList<>(Math.max(paramCount, Math.min(highestPlaceholder, MAX_STATEMENT_PARAMETERS)));
        // A type the client declared is kept: only the ones it left to the server (0) are inferred
        for (int i = 0; i < paramCount; i++)
          portal.parameterTypes.add(declaredTypes[i] == 0L && rowCountPlaceholders.get(i + 1) ? rowCountType : declaredTypes[i]);
        // The statement requires a value for every $N up to the highest its text references, declared or not (issue #11018):
        // PostgreSQL infers the type of the ones the client left out, and bindCommand() checks the count against this list.
        // UNSPECIFIED is what bindCommand() already deserialized those values as.
        if (highestPlaceholder <= MAX_STATEMENT_PARAMETERS)
          for (int i = paramCount; i < highestPlaceholder; i++)
            portal.parameterTypes.add(rowCountPlaceholders.get(i + 1) ? rowCountType : 0L);
      } else if (highestPlaceholder > 0 && highestPlaceholder <= MAX_STATEMENT_PARAMETERS) {
        // Client sent paramCount=0 (e.g., asyncpg, node-postgres): the $N placeholders in the query are the parameter count.
        // VARCHAR (OID 1043) rather than 0 (unspecified) keeps asyncpg from introspecting unknown types via pg_type.
        portal.parameterTypes = new ArrayList<>(highestPlaceholder);
        for (int i = 0; i < highestPlaceholder; i++)
          portal.parameterTypes.add(rowCountPlaceholders.get(i + 1) ? rowCountType : (long) PostgresType.VARCHAR.code);
      }

      final int actualParamCount = portal.parameterTypes != null ? portal.parameterTypes.size() : 0;
      if (DEBUG)
        LogManager.instance()
            .log(this, Level.INFO, "PSQL: parse (portal=%s) -> %s (params=%d, detected=%d) (errorInTransaction=%s thread=%s)",
                portalName, portal.query, paramCount, actualParamCount, errorInTransaction, Thread.currentThread().threadId());

      if (errorInTransaction) {
        // Only a COMMIT/END/ROLLBACK is parsed in an aborted block, the statement a client ends the block with
        // (issue #6548). Its Execute ends the block, not this Parse. Every other statement is refused below.
        // Unlike the non-aborted BEGIN/COMMIT/ROLLBACK recognition below (gated inside the "sql" case of the
        // portal.language switch), this check runs regardless of portal.language - intentionally, matching
        // queryCommand()'s own aborted-transaction branch, which has no language gate either. No real client
        // sends a transaction-control statement under a non-"sql" language mid-session.
        // portal.query is already trimmed and stripped of a trailing ';' at the top of this method (issue #8245),
        // which is what isTransactionEndStatement()'s token matching needs here too - a
        // client that sends "ROLLBACK;" must not fall through to the refusal below (issue #6548 review
        // follow-up).
        final String abortedUpperCaseText = portal.query.toUpperCase(Locale.ENGLISH);
        final PostgresTransactionStatement endStatement = PostgresTransactionStatement.parse(abortedUpperCaseText);
        final PostgresPortal.TransactionControl endControl =
            endStatement != null && endStatement.endsBlock() ? endStatement.control : parsedTransactionControl(portal);
        if (endsTransactionBlock(endControl)) {
          if (refuseLiveNamedStatement(portalName))
            return;
          // The Bind and the Execute the client pipelines behind this Parse are not discarded by the state the failure left
          // behind (see the #6548 tests). A deliberate leniency of this server over PostgreSQL, which waits for the Sync.
          skipUntilSync = false;
          // Registered as the statement the client sent, exactly as in a healthy session: a prepared statement outlives the
          // block it was parsed in, and pgjdbc runs the COMMIT it prepared here again for every later commit. Registered as
          // a ROLLBACK, it discarded each of those transactions while commit() reported success. That a COMMIT ends an
          // aborted block as a rollback, with the tag ROLLBACK, is decided at Execute, by the state it finds then.
          portal.transactionControl = endControl;
          portal.query = endControl.name();
          portal.ignoreExecution = true;
          registerPreparedStatement(portalName, portal);
          writeMessage("parse complete", null, '1', 4);
        } else if (!skipUntilSync)
          refuseParseInAbortedTransaction(portalName);
        return;
      }

      if (skipUntilSync)
        // Autocommit, and an earlier message in this same pipeline already errored: PostgreSQL discards every
        // message up to the client's Sync (issue #7775), so this statement must not be parsed, registered or
        // answered. The aborted-block branch above runs first on purpose - a transaction-end statement is the
        // one thing that is still accepted, per the note there.
        return;

      // THE DESTINATION NAME IS INVALIDATED BEFORE ANYTHING THAT CAN FAIL, which is PostgreSQL's own rule for
      // the unnamed statement (`drop_unnamed_stmt()` runs at the top of `exec_parse_message`) and the only safe
      // reading of a named one: a Parse that is refused must not leave the name usable. The registration at the
      // end of this method used to be the only writer, so every failure path - the three catch arms and the
      // ROLLBACK TO refusal below - left whatever had been parsed under this name BEFORE still registered, and a
      // Bind that followed resurrected it: the client received, for the statement this server had just refused,
      // a complete successful answer built from a DIFFERENT statement - BindComplete, RowDescription, the old
      // statement's rows and a success tag (issue #7906). Two round trips apart, so skip-until-Sync (#7775) does
      // not reach it. Only the prepared statement is dropped, not the portals already bound from it: each holds the
      // plan it was bound with, as a PostgreSQL portal holds its own reference to the cached plan.
      //
      // Only the UNNAMED statement can be replaced this way (issue #11034): a Parse naming a live statement is refused
      // with 42P05, as StorePreparedStatement() refuses it, and the statement keeps its text. The client closes it first.
      //
      // "ANYTHING THAT CAN FAIL" MEANS ANYTHING THAT CAN FAIL AND LEAVE THE CONNECTION USABLE, which is where
      // this sits rather than immediately after readString() reads the name. The reads above it - the query
      // text, the parameter count, the parameter type OIDs - are wire-level: a failure in one of them has left
      // the channel misaligned, so no later message can be framed and what is registered under a statement name
      // cannot matter to anybody. The two early returns above it are the deliberate half of the boundary: an
      // aborted block and a skip-until-Sync discard are PostgreSQL DISCARDING this message, not refusing it, and
      // a discarded Parse must leave the name exactly as it found it.
      if (refuseLiveNamedStatement(portalName))
        return;
      dropPreparedStatement(portalName);
      checkStatementLength(query);

      if (highestPlaceholder > MAX_STATEMENT_PARAMETERS) {
        // No Bind can carry that many values (its count is an int16), so the statement could never run: refused here rather
        // than registered with a parameter list sized by a number the client chose
        setExtendedProtocolError();
        writeError(ERROR_SEVERITY.ERROR, "there is no parameter $" + highestPlaceholder, "42P02");
        return;
      }

      if (PostgresQueryLanguages.SQL.equals(query.language)
          && PostgresQuotedIdentifierRewriter.splitStatements(statementText, statementConformingStrings, QUOTED_IDENTIFIERS)
          .size() > 1) {
        // Only a simple query may hold several statements (issue #11483): PostgreSQL's exec_parse_message() refuses them
        // with this message, where the engine answered a syntax error pointing at the second statement
        setExtendedProtocolError();
        writeError(ERROR_SEVERITY.ERROR, "cannot insert multiple commands into a prepared statement", "42601");
        return;
      }

      final String upperCaseText = portal.query.toUpperCase(Locale.ENGLISH);
      final PostgresSystemQuery systemQuery = PostgresSystemQuery.parse(portal.query);

      if (isEmptyStatement(portal.query)) {
        // An empty statement is a statement (issue #11028): PostgreSQL's exec_parse_message registers it and answers
        // ParseComplete, its Describe answers NoData and its Execute EmptyQueryResponse. Answering EmptyQueryResponse HERE gave
        // the Parse a reply that belongs to Execute and left the name unregistered, so the Bind/Describe/Execute pipelined
        // behind it failed with "prepared statement does not exist" (pgjdbc's prepareStatement("") among them)
        portal.query = "";
        portal.emptyQuery = true;
        portal.isExpectingResult = false;
        portal.ignoreExecution = true;
      } else if (upperCaseText.startsWith("SAVEPOINT ") ||
          upperCaseText.startsWith("RELEASE ")) {
        portal.ignoreExecution = true;
      } else if (upperCaseText.startsWith("ROLLBACK TO ")) {
        // Mirror queryCommand()'s ROLLBACK TO refusal (issue #7846): failed here, at Parse, the same way a
        // statement this server can't parse is - no portal is registered and no ParseComplete is sent, only
        // the ErrorResponse. bindCommand() already drains a Bind that names a missing prepared statement
        // without resurrecting it (issue #6660), so the rest of this pipelined request is handled the same
        // way it is for any other rejected Parse.
        setExtendedProtocolError();
        writeError(ERROR_SEVERITY.ERROR, ROLLBACK_TO_NOT_SUPPORTED_MESSAGE, PostgresCopyStatement.SQLSTATE_FEATURE_NOT_SUPPORTED);
        return;
      } else if (isSettingCommand(upperCaseText)) {
        // portal.query arrives here without its trailing ';' (normalized at the top of this method, issue #8245):
        // a Parse message keeps the terminator glued onto the text, which otherwise reaches parseSetCommand()
        // attached to the value (issue #6701).
        // Parsed here but APPLIED at Execute (issue #8135), the same split as BEGIN/COMMIT/ROLLBACK below: Parse
        // prepares a statement, it does not run one, so a SET that is only prepared must not change the session,
        // and every later Bind+Execute of the cached statement must apply it again rather than only answer it.
        // RESET is a SET to the reset value and travels the same way (issue #8242).
        // A SET this server cannot parse is refused HERE, at Parse, where PostgreSQL reports a malformed statement:
        // it used to be logged and registered anyway, and its Execute answered CommandComplete SET having applied
        // nothing (issue #8392). The catch arms below answer the ErrorResponse and register no statement.
        portal.setting = resolveSetCommand(portal.query);
        portal.ignoreExecution = true;
      } else if ("sql".equalsIgnoreCase(portal.language) && PostgresSessionCommand.isSessionCommand(upperCaseText)) {
        // Parsed here, applied at Execute like a SET (issue #9328). The text becomes the command tag, which is what
        // PostgresCommandTag reads at Execute, and a statement this server cannot parse is refused here, at Parse
        portal.sessionCommand = PostgresSessionCommand.parse(portal.query);
        portal.query = portal.sessionCommand.tag();
        portal.ignoreExecution = true;
      } else if (systemQuery != null) {
        createResultSet(portal, systemQuery.columnName, systemQueryValue(systemQuery.function));

      } else if (upperCaseText.startsWith("SHOW ")) {
        // Answered here too, so Describe has the columns and an unknown name is refused at Parse; Execute reads the
        // value again, since a BEGIN ISOLATION or a SET between Parse and Execute changes it
        portal.showName = portal.query.substring(5);
        portal.executed = true;
        // Held as the portal's full result, so the one slicing path in executeCommand honours the Execute row limit
        // for SHOW ALL as for any other multi-row answer (issue #8708)
        portal.fullResultSet = showResultSet(portal.showName);
        portal.columns = getColumns(portal.fullResultSet);

      } else if (PostgresCopyStatement.isCopy(portal.query)) {
        // COPY ... TO STDOUT (issue #7188): the Arrow ADBC driver sends it through Parse/Bind/Describe/Execute
        // (PQexecParams), so it is a portal like any other, except that Describe answers NoData and Execute
        // streams CopyData. The query INSIDE the COPY is what the SQL engine parses, so a syntax error in it is
        // reported here, at Parse, the way it is for a plain statement.
        portal.copyStatement = PostgresCopyStatement.parse(portal.query, portal.language, statementConformingStrings);
        if ("sql".equalsIgnoreCase(portal.language)) {
          final SQLQueryEngine sqlEngine = (SQLQueryEngine) database.getQueryEngine("sql");
          portal.sqlStatement = sqlEngine.parse(toEngineText("sql", portal.copyStatement.getQuery()), (DatabaseInternal) database);
        }

      } else {
        // A query about the emulated system catalog. Every family of these used to be matched by string
        // equality here, several of them only when application_name was literally "dbvis", so the same
        // question asked by any other client fell through to ArcadeDB's SQL engine and failed (issue #6412).
        //
        // One that carries parameters cannot be answered yet: the JDBC driver puts the name patterns of its
        // table and column lists in them, and their values only arrive with the Bind message. It is marked
        // here and answered in executeCommand, with the values in hand.
        final CatalogAnswer catalogAnswer = handleCatalogQuery(portal.query);
        if (catalogAnswer != null && actualParamCount > 0) {
          // Recognised, but its filters are bound parameters whose values only arrive with Bind: the answer
          // computed here would ignore them, so it is thrown away and recomputed in executeCommand.
          portal.catalogQuery = true;
        } else if (catalogAnswer != null) {
          portal.executed = true;
          // Re-read at Execute: the schema may change between this Parse and the Execute of a prepared statement (issue #10922)
          portal.catalogAnsweredAtParse = true;
          // Sliced by the Execute row limit exactly like the same catalog query with bound parameters (issue #8708)
          portal.fullResultSet = catalogAnswer.rows();
          portal.columns = catalogAnswer.columns();
        } else {
          switch (portal.language) {
          case "sql":
            // BEGIN/COMMIT/ROLLBACK (in any of their recognized forms) are handled directly below and must
            // never reach sqlEngine.parse(): the grammar's beginStatement/commitStatement/rollbackStatement
            // productions accept only the bare keyword (or BEGIN's own ISOLATION clause and COMMIT's own RETRY
            // clause) - "BEGIN TRANSACTION"/"COMMIT WORK"/"ROLLBACK TRANSACTION"/etc. all fail to parse as SQL.
            // Checking first, the same way queryCommand's simple-query dispatch already does, keeps this
            // branch from ever calling parse() on text the grammar was never going to accept (issue #6543).
            // Recognized here, but APPLIED at Execute (see applyTransactionControl): Parse prepares a statement,
            // it does not run one, and a client is free to Parse a statement and Sync without ever binding it -
            // pgjdbc and psycopg3 both prepare ahead of use. Moving the state at Parse meant a Parse("COMMIT")
            // alone made the next Sync commit the open transaction, and a Parse("ROLLBACK") discarded it on the
            // spot, in both cases without the client having executed anything.
            // MARKED ignoreExecution, where these three used to be given an EMPTY materialized result set
            // instead, and that difference is the whole of issue #7905. An empty result set leaves a non-null
            // (but empty) column map behind, which describeCommand()'s second arm matches, and
            // writeRowDescription() returns early only on a NULL map - so a zero-field RowDescription went out
            // in front of the tag, which is the exact byte the simple-query fix removed: libpq reports
            // PGRES_TUPLES_OK instead of PGRES_COMMAND_OK for it, and a client that checks the status when it
            // opens a transaction gives up. PQexecParams/PQexecPrepared - psycopg3, asyncpg and the Arrow ADBC
            // driver with them - always Describe('P') before Execute, so the extended protocol is where those
            // clients actually send BEGIN. SAVEPOINT/RELEASE/SET were already on the right side of this line;
            // these three now join them, and Execute answers them identically either way (the ignoreExecution
            // arm writes the same CommandComplete an empty cachedResultSet produced).
            // PostgreSQL's own spellings (issue #9631) are recognized by PostgresTransactionStatement: START
            // TRANSACTION, ABORT, BEGIN <modes>, AND [NO] CHAIN. One this server cannot honor is refused HERE, at
            // Parse, like a SET it cannot honor, so no statement is registered for it. The query becomes the tag
            // (START TRANSACTION, or the canonical BEGIN/COMMIT/ROLLBACK), which is what PostgresCommandTag reads at Execute.
            final PostgresTransactionStatement transactionStatement = PostgresTransactionStatement.parse(upperCaseText);
            if (transactionStatement != null) {
              transactionStatement.checkSupported();
              portal.transactionControl = transactionStatement.control;
              portal.isolationLevel = transactionStatement.isolation;
              portal.query = transactionStatement.tag;
              portal.ignoreExecution = true;
            } else {
              final SQLQueryEngine sqlEngine = (SQLQueryEngine) database.getQueryEngine("sql");
              portal.sqlStatement = sqlEngine.parse(engineText, (DatabaseInternal) database);
              final PostgresPortal.TransactionControl transactionControl = transactionControlOf(portal.sqlStatement);
              if (portal.sqlStatement instanceof EmptyStatement) {
                // Only comments: an empty statement like the one above, registered, described as NoData and answered
                // EmptyQueryResponse at Execute (issues #11028, #13380)
                portal.sqlStatement = null;
                portal.query = "";
                portal.emptyQuery = true;
                portal.isExpectingResult = false;
                portal.ignoreExecution = true;
              } else if (transactionControl != null) {
                // A spelling the exact matchers above miss but the grammar accepts (issue #8273): recorded and
                // applied exactly like the three above, never executed by the engine behind the block state. The
                // query becomes the canonical keyword, which is what PostgresCommandTag reads the command tag from.
                portal.transactionControl = transactionControl;
                portal.isolationLevel = isolationOf(portal.sqlStatement);
                portal.sqlStatement = null;
                portal.ignoreExecution = true;
                portal.query = transactionControl.name();
              }
            }
            break;

          default:
            //nooop
          }
        }
      }

      portal.namedStatement = !portalName.isEmpty();
      portal.parsedAtSync = syncs;
      registerPreparedStatement(portalName, portal);

      // ParseComplete
      writeMessage("parse complete", null, '1', 4);

    } catch (final PostgresCopyStatement.CopyException e) {
      setExtendedProtocolError();
      writeError(ERROR_SEVERITY.ERROR, e.getMessage(), e.sqlState);
    } catch (final Exception e) {
      setExtendedProtocolError();
      writeError(ERROR_SEVERITY.ERROR,
          statementErrorMessage("parsing", e, query != null ? query.language : null, query != null ? query.query : null), sqlStateFor(e));
    }
  }

  /**
   * Refuses a statement over the maximum length before anything here reads it: the catalog queries and the session commands are
   * answered without the engine, which asks the same of the statements it runs. The languages the engine does not parse have no limit.
   */
  private void checkStatementLength(final Query query) {
    switch (query.language.toLowerCase(Locale.ENGLISH)) {
    case "sql", "sqlscript" -> StatementLengthLimit.checkSql(database, query.query);
    case "cypher", "opencypher" -> StatementLengthLimit.checkCypher(database, query.query);
    default -> {
      // not parsed by the engine
    }
    }
  }

  /**
   * True for the statements {@link #parseSetCommand} answers: {@code SET ...} and {@code RESET ...} (issue #8242).
   */
  private static boolean isSettingCommand(final String upperCaseText) {
    return upperCaseText.startsWith("SET ") || upperCaseText.startsWith("RESET ");
  }

  /**
   * Parses a Postgres {@code SET <param> = <value>}, {@code SET <param> TO <value>}, {@code SET TIME ZONE <value>},
   * {@code RESET <param>} or {@code RESET ALL} command.
   * <p>
   * The optional {@code SESSION}/{@code LOCAL} scope modifier (issue #6701) is not part of the parameter name:
   * {@code SET SESSION datestyle = 'ISO'} and {@code SET LOCAL datestyle = 'ISO'} name the same {@code datestyle} as a
   * plain {@code SET datestyle = 'ISO'}. {@code LOCAL} is kept on the result (issue #8242): its value lasts only until
   * the end of the transaction, while {@code SESSION} is what a plain {@code SET} already is.
   * <p>
   * A command can only use one of the two separators, but its value may legitimately contain the other
   * one as plain text (e.g. {@code SET search_path TO 'a=b'} or {@code SET x = 'a TO b'}), so this picks
   * whichever separator - the first '=' or the first case-insensitive ' TO ' - occurs FIRST in the string
   * and splits on that one only, leaving every other occurrence of either inside the value untouched
   * (issue #6423). The parameter name is lower-cased for case-insensitive comparison; a quoted value
   * has its surrounding quotes stripped. An unquoted {@code DEFAULT} keyword comes back as a null value, meaning "reset
   * to the default" (issue #8217), so it stays distinct from the quoted string literal {@code 'DEFAULT'}, as in
   * PostgreSQL; {@code RESET <param>} is the same null value and {@code RESET ALL} is
   * {@link PostgresSessionSettings.Assignment#RESET_ALL}. Returns null for a malformed command.
   */
  static PostgresSessionSettings.Assignment parseSetCommand(final String query) {
    if (query.regionMatches(true, 0, "RESET ", 0, 6)) {
      final String name = parameterName(query.substring("RESET ".length()));
      if (name.isEmpty() || name.indexOf(' ') >= 0)
        return null;
      return "all".equals(name) ? PostgresSessionSettings.Assignment.RESET_ALL : new PostgresSessionSettings.Assignment(name, null, false);
    }

    // Use original query to preserve case of values
    String q = query.substring("SET ".length()).trim();

    boolean local = false;
    final Matcher scopeModifier = SET_SCOPE_MODIFIER.matcher(q);
    if (scopeModifier.find()) {
      local = scopeModifier.group(1).equalsIgnoreCase("LOCAL");
      q = q.substring(scopeModifier.end());
    }

    final String paramName;
    String value;
    final Matcher timeZone = SET_TIME_ZONE.matcher(q);
    if (timeZone.find()) {
      // SET TIME ZONE <value> is PostgreSQL's SQL-standard spelling of SET timezone TO <value>, with no separator;
      // its LOCAL value is the reset value, like DEFAULT.
      paramName = "timezone";
      value = q.substring(timeZone.end()).trim();
      if ("LOCAL".equalsIgnoreCase(value))
        value = "DEFAULT";
    } else {
      final int eqPos = q.indexOf('=');
      final Matcher toMatcher = SET_TO_SEPARATOR.matcher(q);
      final boolean toFound = toMatcher.find();

      final String[] parts;
      if (toFound && (eqPos < 0 || toMatcher.start() < eqPos))
        parts = new String[] { q.substring(0, toMatcher.start()), q.substring(toMatcher.end()) };
      else if (eqPos >= 0)
        parts = StringUtils.splitKeyValue(q);
      else
        return null;

      paramName = parts[0].trim().toLowerCase(Locale.ENGLISH);
      value = parts[1].trim();
    }
    if (paramName.isEmpty() || value.isEmpty())
      // An empty parameter name (e.g. "SET = somevalue") is as malformed as a missing separator.
      return null;

    if (value.startsWith("'") || value.startsWith("\"")) {
      // A quoted value needs a matching closing delimiter: a single stray quote (e.g. "SET x = '") is a
      // malformed command, not a closed quoted value, so it is rejected the same way a missing separator
      // is - rather than throw StringIndexOutOfBoundsException on an unconditional substring(1, length - 1),
      // or silently store a value still carrying its opening quote.
      final char quote = value.charAt(0);
      if (value.length() < 2 || value.charAt(value.length() - 1) != quote)
        return null;
      value = value.substring(1, value.length() - 1);
    } else if ("DEFAULT".equalsIgnoreCase(value))
      value = null;

    return new PostgresSessionSettings.Assignment(paramName, value, local);
  }

  private void applySettingCommand(final String query) {
    sessionSettings.apply(resolveSetCommand(query));
  }

  /**
   * Resolves a {@code SET}/{@code RESET} to the assignment it makes, or refuses it (issue #8392). A command neither
   * {@link #parseKeywordSetCommand} nor {@link #parseSetCommand} understands used to be logged and answered
   * {@code CommandComplete SET} having applied nothing - {@code SET SESSION AUTHORIZATION} and {@code SET ROLE}
   * included, so a client that dropped privileges was told it had while it kept them. It is a syntax error now, as it is
   * in PostgreSQL.
   *
   * @throws PostgresSessionSettings.SettingException {@code 42601} for a command that is not a {@code SET}/{@code RESET}
   *                                                  this server can parse, or the SQLSTATE of a keyword form it
   *                                                  refuses
   */
  static PostgresSessionSettings.Assignment resolveSetCommand(final String query) {
    PostgresSessionSettings.Assignment assignment = parseKeywordSetCommand(query);
    if (assignment == null)
      assignment = parseSetCommand(query);
    if (assignment == null)
      throw new PostgresSessionSettings.SettingException(
          "syntax error in \"" + query + "\": expected SET [SESSION | LOCAL] <parameter> { TO | = } <value>, or RESET <parameter>",
          PostgresCopyStatement.SQLSTATE_SYNTAX_ERROR);
    return assignment;
  }

  /**
   * The {@code SET} forms PostgreSQL spells with keywords rather than a {@code =}/{@code TO} separator (issue #8392),
   * mapped onto the parameter each one sets, so {@link PostgresSessionSettings} decides once what is accepted whichever
   * spelling reached it:
   * <ul>
   *   <li>{@code SET [SESSION | LOCAL] SESSION AUTHORIZATION <user> | DEFAULT} - {@code session_authorization};</li>
   *   <li>{@code SET [SESSION | LOCAL] ROLE <role> | NONE} - {@code role};</li>
   *   <li>{@code SET NAMES <encoding>} - {@code client_encoding}, and {@code SET SCHEMA <schema>} - {@code search_path};</li>
   *   <li>{@code SET TRANSACTION <modes>} - {@code transaction_isolation}, and
   *   {@code SET SESSION CHARACTERISTICS AS TRANSACTION <modes>} - {@code default_transaction_isolation};</li>
   *   <li>{@code SET CONSTRAINTS ALL DEFERRED | IMMEDIATE} - nothing: no constraint of this server is deferrable, and
   *   PostgreSQL accepts the statement without effect on non-deferrable constraints.</li>
   * </ul>
   * Returns null when the command is none of these.
   */
  static PostgresSessionSettings.Assignment parseKeywordSetCommand(final String query) {
    if (!query.regionMatches(true, 0, "SET ", 0, 4))
      return null;
    final Matcher m = SET_KEYWORD_FORM.matcher(query.substring(4).trim());
    if (!m.matches())
      return null;

    final boolean local = "LOCAL".equalsIgnoreCase(m.group(1));
    final String keyword = m.group(2).replaceAll("\\s+", " ").toUpperCase(Locale.ENGLISH);
    final String rest = m.group(3).trim();
    return switch (keyword) {
      case "SESSION AUTHORIZATION" -> new PostgresSessionSettings.Assignment("session_authorization", keywordSetValue(query, rest), local);
      case "ROLE" -> new PostgresSessionSettings.Assignment("role", keywordSetValue(query, rest), local);
      case "NAMES" -> new PostgresSessionSettings.Assignment("client_encoding", keywordSetValue(query, rest), local);
      case "SCHEMA" -> new PostgresSessionSettings.Assignment("search_path", keywordSetValue(query, rest), local);
      case "TRANSACTION" -> {
        if (rest.regionMatches(true, 0, "SNAPSHOT", 0, 8))
          throw new PostgresSessionSettings.SettingException("SET TRANSACTION SNAPSHOT is not supported by this server",
              PostgresSessionSettings.SQLSTATE_FEATURE_NOT_SUPPORTED);
        yield transactionModes(query, rest, "transaction_isolation");
      }
      case "SESSION CHARACTERISTICS AS TRANSACTION" -> transactionModes(query, rest, "default_transaction_isolation");
      case "CONSTRAINTS" -> {
        final String named = constraintsBeforeMode(rest);
        if (named == null)
          throw syntaxError(query);
        final String constraints = named.trim();
        if (!"ALL".equalsIgnoreCase(constraints)) {
          // THIS SERVER HAS NO NAMED CONSTRAINTS FOR A SET CONSTRAINTS TO NAME, SO THE FIRST NAME IS UNDEFINED
          final int comma = constraints.indexOf(',');
          throw new PostgresSessionSettings.SettingException(
              "constraint \"" + (comma < 0 ? constraints : constraints.substring(0, comma).trim()) + "\" does not exist",
              "42704"); // undefined_object
        }
        yield PostgresSessionSettings.Assignment.NO_OP;
      }
      default -> null;
    };
  }

  /**
   * What {@code rest} names before the {@code DEFERRED} or {@code IMMEDIATE} that ends it and the blanks in front of that, or null
   * when it is not {@code <names> <blank> DEFERRED | IMMEDIATE}. Read from its end, so that a long run of blanks inside the names
   * is passed once and not once per blank it holds.
   */
  private static String constraintsBeforeMode(final String rest) {
    final int length = rest.length();
    final int mode;
    if (rest.regionMatches(true, length - 8, "DEFERRED", 0, 8))
      mode = length - 8;
    else if (rest.regionMatches(true, length - 9, "IMMEDIATE", 0, 9))
      mode = length - 9;
    else
      return null;

    int end = mode;
    while (end > 0 && PostgresStatementText.isBlank(rest.charAt(end - 1)))
      end--;
    // a blank in front of the keyword, and something in front of the blanks
    return end == mode || end == 0 ? null : rest.substring(0, end);
  }

  /**
   * The value of a keyword {@code SET} form: quotes stripped, and {@code DEFAULT} as the null reset value. {@code NONE}
   * (of {@code SET ROLE NONE}) comes back as {@code none}, which is what {@code role} is reset to.
   */
  private static String keywordSetValue(final String query, final String rawValue) {
    if (rawValue.startsWith("'") || rawValue.startsWith("\"")) {
      final char quote = rawValue.charAt(0);
      if (rawValue.length() < 2 || rawValue.charAt(rawValue.length() - 1) != quote)
        throw syntaxError(query);
      return rawValue.substring(1, rawValue.length() - 1);
    }
    if ("DEFAULT".equalsIgnoreCase(rawValue))
      return null;
    if ("NONE".equalsIgnoreCase(rawValue))
      return "none";
    return rawValue;
  }

  /**
   * The transaction modes of a {@code SET TRANSACTION} / {@code SET SESSION CHARACTERISTICS AS TRANSACTION}: the
   * isolation level becomes an assignment of {@code isolationParameter}, which {@link PostgresSessionSettings} accepts
   * only for the level the transactions really run at; {@code READ WRITE} and {@code [NOT] DEFERRABLE} change nothing
   * here ({@code DEFERRABLE} only matters to a SERIALIZABLE READ ONLY transaction), and {@code READ ONLY} is refused.
   */
  private static PostgresSessionSettings.Assignment transactionModes(final String query, final String modes,
      final String isolationParameter) {
    // The same mode parser BEGIN / START TRANSACTION use (issue #9631), so both refuse the same things the same way
    final String isolation = PostgresTransactionStatement.isolationOfModes(query,
        TRANSACTION_MODE_SEPARATOR.split(modes.toUpperCase(Locale.ENGLISH)), 0);
    return isolation != null ? new PostgresSessionSettings.Assignment(isolationParameter, isolation, false) : PostgresSessionSettings.Assignment.NO_OP;
  }

  private static PostgresSessionSettings.SettingException syntaxError(final String query) {
    return new PostgresSessionSettings.SettingException("syntax error in \"" + query + "\"", PostgresCopyStatement.SQLSTATE_SYNTAX_ERROR);
  }

  /**
   * Applies the {@code SET}/{@code RESET} a portal carries, at Execute (issue #8135) - {@code parseCommand()} only
   * parses it and records it on the portal. The marker is cleared once applied, like {@code applyTransactionControl()}'s:
   * a new Bind of the prepared statement copies it afresh out of the template, so a cached SET re-executed through a
   * new Bind applies again, while re-running the same already-executed portal does not. Cleared only AFTER it applied:
   * a SET can be refused ({@link PostgresSessionSettings#set} refuses a read-only parameter or an invalid value, as
   * PostgreSQL does), and a marker consumed by the refused attempt would let a retry of the same portal answer
   * {@code CommandComplete SET} having applied nothing.
   * <p>
   * Issue #8261: this ordering has no wire-observable form any more. In autocommit, the Sync after a refused
   * Execute ends the implicit transaction and drops the portal with it (#8212), so a retry is answered {@code
   * 34000} (portal missing) before it ever reaches this method. Inside an explicit block, the refusal aborts the
   * block and {@code ROLLBACK TO SAVEPOINT} is refused at Parse (#7846), so nothing can recover the block and retry
   * the same portal either. Static and package-private so {@code PostgresApplyPendingSettingTest} pins the ordering
   * directly; {@code PostgresSessionSettingsIT.refusedSetIsRefusedAgainOnReplay} pins what the wire still shows,
   * that a replay is answered as an error and never as {@code CommandComplete SET}.
   * <p>
   * Recorded in this connection's own settings (issue #8217), never in the database: a {@code SET datestyle} used to
   * rewrite the schema's date-time format, shared by every session on every protocol.
   */
  static void applyPendingSetting(final PostgresSessionSettings sessionSettings, final PostgresPortal portal) {
    final PostgresSessionSettings.Assignment setting = portal.setting;
    if (setting == null)
      return;
    sessionSettings.apply(setting);
    portal.setting = null;
  }

  /**
   * Applies a {@code DISCARD}/{@code DEALLOCATE}/{@code CLOSE} (issue #9328) with PostgreSQL's own refusals. {@code
   * DISCARD ALL} is what a pooler runs between two client sessions: every setting goes back to its reset value and
   * every prepared statement and portal is dropped. {@code PLANS}, {@code SEQUENCES} and {@code TEMP} have nothing to
   * discard on this server (no plan cache a client can see, no session sequence cache, no temporary table) and are
   * accepted as the no-ops they are.
   *
   * @throws PostgresSessionSettings.SettingException {@code 25001} for {@code DISCARD ALL} inside a transaction block,
   *                                                   {@code 26000}/{@code 34000} for a name that does not exist
   */
  private void applySessionCommand(final PostgresSessionCommand command) {
    switch (command.kind()) {
    case DISCARD_ALL -> {
      // The statements of a multi-statement message form an implicit transaction block, which PostgreSQL's
      // PreventInTransactionBlock() refuses DISCARD ALL in too (issue #11483)
      if (explicitTransactionStarted || multiStatementQuery)
        throw new PostgresSessionSettings.SettingException("DISCARD ALL cannot run inside a transaction block", "25001");
      sessionSettings.resetAll();
      dropPreparedStatements();
      dropPortals();
    }
    // The portals bound from a deallocated statement stay executable, as after a Close('S'): see closeCommand() (issue #11034)
    case DEALLOCATE_ALL -> dropPreparedStatements();
    case DEALLOCATE -> {
      if (!dropPreparedStatement(command.name()))
        throw new PostgresSessionSettings.SettingException("prepared statement \"" + command.name() + "\" does not exist", "26000");
    }
    case CLOSE_ALL -> dropPortals();
    case CLOSE -> {
      final PostgresPortal closed = portals.remove(command.name());
      if (closed == null)
        throw new PostgresSessionSettings.SettingException("cursor \"" + command.name() + "\" does not exist", "34000");
      releasePortal(closed);
    }
    case DISCARD_PLANS, DISCARD_SEQUENCES, DISCARD_TEMP -> {
      // Nothing to discard on this server
    }
    }
  }

  /**
   * Publishes the {@code statement_timeout} of this connection as the deadline of the commands the current statement
   * runs (issue #9329), or leaves them under the database's own {@code arcadedb.command.timeout}. The earlier of the two
   * wins, so a session can ask for less time than the database allows but not for more. Cleared by
   * {@link CommandTimeoutOverride#clear()} when the statement ends.
   */
  private void publishStatementTimeout() {
    final long statementTimeout = sessionSettings.statementTimeoutMillis();
    if (statementTimeout <= 0)
      return;
    final long databaseTimeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMAND_TIMEOUT);
    CommandTimeoutOverride.set(databaseTimeout > 0 ? Math.min(databaseTimeout, statementTimeout) : statementTimeout);
  }

  /**
   * The value of an emulated system-information function (issue #5290). {@code current_schema} answers the
   * database name rather than PostgreSQL's {@code public}, and {@code current_database} answers the same
   * name: ArcadeDB has one namespace per database, so the distinction PostgreSQL draws between a catalog
   * and a schema inside it has nothing on this side to map onto, and a client using either to qualify a
   * name needs the one name that works.
   */
  private String systemQueryValue(final PostgresSystemQuery.Function function) {
    return switch (function) {
      case VERSION -> buildServerVersionString();
      case CURRENT_SCHEMA, CURRENT_DATABASE, CURRENT_CATALOG -> database.getName();
      case CURRENT_USER, SESSION_USER, CURRENT_ROLE, USER -> userName;
    };
  }

  private String buildServerVersionString() {
    return "PostgreSQL " + PG_SERVER_VERSION + " (ArcadeDB " + Constants.getRawVersion() + ")";
  }

  /**
   * The parameter name a SHOW or RESET names, spelled the way {@link #parseSetCommand} spells it for SET, so one
   * parameter has one name whichever statement names it. {@code TIME ZONE} is PostgreSQL's SQL-standard spelling of
   * {@code timezone}: {@code SHOW TIME ZONE} answered an empty string while {@code SHOW timezone} answered the value, and
   * {@code RESET TIME ZONE} was rejected as malformed (issue #8391).
   */
  static String parameterName(final String rawName) {
    final String name = rawName.trim();
    if (TIME_ZONE_NAME.matcher(name).matches())
      return "timezone";
    // SHOW/RESET SESSION AUTHORIZATION name session_authorization, as SET SESSION AUTHORIZATION does (issue #8392)
    if (SESSION_AUTHORIZATION_NAME.matcher(name).matches())
      return "session_authorization";
    // SHOW/RESET TRANSACTION ISOLATION LEVEL, the SQL-standard spelling pgjdbc's getTransactionIsolation() sends
    if (TRANSACTION_ISOLATION_LEVEL_NAME.matcher(name).matches())
      return "transaction_isolation";
    return name.toLowerCase(Locale.ENGLISH);
  }

  /**
   * The isolation level of the open transaction, else the level the next one will run at.
   */
  private Database.TRANSACTION_ISOLATION_LEVEL currentIsolationLevel() {
    final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
    return tx != null && tx.isActive() ? tx.getIsolationLevel() : database.getTransactionIsolationLevel();
  }

  /**
   * The answer to {@code SHOW <rawName>}: one row whose one column is the parameter's PostgreSQL name, or for
   * {@code SHOW ALL} one {@code name}/{@code setting}/{@code description} row per parameter, as PostgreSQL answers it.
   * Every spelling of a parameter reaches the one value {@link PostgresSessionSettings#show} answers: {@code SHOW
   * TRANSACTION ISOLATION LEVEL} used to be answered by a branch of its own that read the database default instead of
   * the open transaction's level, under a column named {@code LEVEL} (issue #8569).
   *
   * @throws PostgresSessionSettings.SettingException {@code 42704} for a parameter PostgreSQL does not know (issue #8573)
   */
  private List<Result> showResultSet(final String rawName) {
    final String name = parameterName(rawName);
    if ("all".equals(name)) {
      final List<String[]> all = sessionSettings.showAll();
      final List<Result> rows = new ArrayList<>(all.size());
      for (final String[] parameter : all) {
        final Map<String, Object> row = new LinkedHashMap<>(4);
        row.put("name", parameter[0]);
        row.put("setting", parameter[1]);
        row.put("description", "");
        rows.add(new ResultInternal(row));
      }
      return rows;
    }
    final String value = sessionSettings.show(name);
    return createResultSet(PostgresSessionSettings.canonicalName(name), value);
  }

  private void sendServerParameter(final String name, final String value) {
    final byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
    final byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);

    final int length = 4 + nameBytes.length + 1 + valueBytes.length + 1;

    writeMessage("parameter status", () -> {
      writeString(name);
      writeString(value);
    }, 'S', length);
  }

  /**
   * Re-resolves the user this connection authenticated as against the live security state before each message, so a
   * user deleted, re-passworded or stripped of the database grant while connected is cut off on its next request, as
   * on HTTP. The connection is closed with a FATAL error when it is no longer valid.
   */
  private boolean revalidateUser() {
    try {
      final ServerSecurityUser current = server.getSecurity().revalidate(authenticatedUser);
      if (!current.canAccessToDatabase(databaseName))
        throw new ServerSecurityException("User '" + current.getName() + "' has no access to database '" + databaseName + "'");
      if (current != authenticatedUser) {
        authenticatedUser = current;
        // Rebinds the principal the engine's per-type gates enforce against: the group refresh reaches this one.
        DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(current.getDatabaseUser(database));
      }
      return true;
    } catch (final ServerSecurityException e) {
      shutdown = true;
      writeError(ERROR_SEVERITY.FATAL, "Credentials not valid", "28P01");
      return false;
    } catch (final RuntimeException e) {
      // The context may still hold the rights read before the change: the connection ends rather than serving on them
      shutdown = true;
      LogManager.instance().log(this, Level.WARNING,
          "PSQL: cannot compute the permissions of user '%s' on database '%s', closing the connection (error: %s)",
          authenticatedUser.getName(), databaseName, e.toString());
      writeError(ERROR_SEVERITY.FATAL, "Cannot compute the permissions of the user on the database", "42501");
      return false;
    }
  }

  private boolean openDatabase() {
    if (databaseName == null) {
      writeError(ERROR_SEVERITY.FATAL, "Database not selected", "HV00Q");
      return false;
    }

    try {
      final ServerSecurityUser dbUser = server.getSecurity().authenticate(userName, userPassword, databaseName);
      authenticatedUser = dbUser;

      database = server.getDatabaseForClient(databaseName);

      DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(dbUser.getDatabaseUser(database));
      sessionSettings.setSuperuser(ServerSecurityUser.ROOT_USER.equals(dbUser.getName()));
      sessionSettings.setSessionUser(dbUser.getName());
      sessionSettings.setCurrentSchema(database.getName());
      sessionSettings.setIsolationLevels(this::currentIsolationLevel, database::getTransactionIsolationLevel);
      // The user and the database are known now: what the startup packet asked for about them is decided, as PostgreSQL does
      // after the login
      sessionSettings.checkStartupRequests();

      database.setAutoTransaction(true);

    } catch (final ServerSecurityException e) {
      writeError(ERROR_SEVERITY.FATAL, "Credentials not valid", "28P01");
      return false;
    } catch (final PostgresSessionSettings.SettingException e) {
      // A startup parameter this connection cannot honour: the client is told before it sends a statement, and the
      // connection is closed by the caller
      writeError(ERROR_SEVERITY.FATAL, e.getMessage(), e.sqlState);
      return false;
    } catch (final DatabaseOperationException e) {
      refuseDatabase(e);
      return false;
    }

    return true;
  }

  /**
   * Answers a connection whose database the server refused to resolve, with a FATAL error: the caller closes the connection.
   * A database the server HAS but does not serve now (a restore holds its name, a close database closed it, it is being
   * dropped) is not a database that does not exist: the advice differs, the client retries one and corrects the name of the
   * other. The name that is no database is answered as PostgreSQL answers it, 3D000 invalid_catalog_name (issue #10795): HV00Q
   * is an FDW code (fdw_schema_not_found) no driver associates with a database name.
   */
  private void refuseDatabase(final DatabaseOperationException e) {
    final ErrorCategory category = ErrorCategory.of(e);
    if (category == ErrorCategory.UNAVAILABLE)
      writeError(ERROR_SEVERITY.FATAL, "Database is not available", SQLSTATE_CANNOT_CONNECT_NOW);
    else if (category == ErrorCategory.DATABASE_NOT_FOUND)
      writeError(ERROR_SEVERITY.FATAL, "Database does not exist", SQLSTATE_INVALID_CATALOG_NAME);
    else
      // Deliberately unchanged: any other failure to open the database (an I/O error, a corrupted directory) keeps the answer it
      // always had. It is neither a held database nor a missing name, and giving it a code of its own is not this branch's call
      writeError(ERROR_SEVERITY.FATAL, "Database does not exist", "HV00Q");
  }

  /**
   * Re-resolves the database this connection serves when the instance it holds has been closed, before each message (issue
   * #10692). {@link #openDatabase()} resolves the name once, at connect, while the server replaces the instance behind a name on
   * a {@code close database} followed by {@code open database}, on a restore with {@code overwrite} and on a {@code drop database}
   * followed by a {@code create database}. A connection that kept the closed instance answered every later statement with
   * {@code XX000} internal_error for the rest of its life, which for a pooled connection is hours, while a fresh connection worked.
   * <p>
   * Three outcomes:
   * <ul>
   *   <li>the name resolves again: the connection serves the new instance from this message on, as a fresh connection would;</li>
   *   <li>it does not ({@code close database} not yet followed by {@code open database}, a restore still running, a drop): the
   *   connection is closed with the FATAL error the connect path gives for the same name - {@code 57P03} cannot_connect_now for a
   *   database the server holds, {@code 3D000} invalid_catalog_name for one that is gone - which is how PostgreSQL treats the
   *   backends of a database taken away under them. A pool replaces the connection, and the new one is refused at connect until
   *   the name is served again;</li>
   *   <li>a transaction was open on the closed instance - an explicit {@code BEGIN} block, or an extended-protocol pipeline whose
   *   portals a Sync has not ended yet: its work went with the instance, so carrying on against the new one would let the client
   *   commit a block of which only the later statements exist. The connection is closed with {@code 57P01} admin_shutdown, as
   *   PostgreSQL terminates a backend whose database an administrator took away.</li>
   * </ul>
   * Costs one {@code isOpen()} read when nothing changed.
   *
   * @return false when the connection was refused and is closing
   */
  private boolean rebindReplacedDatabase() {
    if (database == null || database.isOpen())
      return true;

    // Every refusal below is FATAL: shutdown ends the message loop once this message returns, as revalidateUser() does, so the
    // connection is closed after the error instead of reading the next message against a closed instance
    if (explicitTransactionStarted || !portals.isEmpty()) {
      shutdown = true;
      writeError(ERROR_SEVERITY.FATAL,
          "terminating connection because database '" + databaseName + "' was closed under its open transaction",
          SQLSTATE_ADMIN_SHUTDOWN);
      return false;
    }

    final Database live;
    try {
      live = server.getDatabaseForClient(databaseName);
      // The thread's context for the path was removed when the old instance closed: this one belongs to the new instance. The
      // user is the one revalidateUser() has just re-resolved and checked against this database name; a user the new instance
      // does not grant gets the engine's deny-all database user, as at connect
      DatabaseContext.INSTANCE.init((DatabaseInternal) live).setCurrentUser(authenticatedUser.getDatabaseUser(live));
    } catch (final DatabaseOperationException e) {
      shutdown = true;
      refuseDatabase(e);
      return false;
    } catch (final RuntimeException e) {
      // Answered rather than left to escape: the main loop would log it and answer nothing, and the client would wait for good
      shutdown = true;
      writeError(ERROR_SEVERITY.FATAL, clientMessage("Error on reopening database '" + databaseName + "': " + e.getMessage(), e),
          sqlStateFor(e));
      return false;
    }

    database = live;
    sessionSettings.setIsolationLevels(this::currentIsolationLevel, live::getTransactionIsolationLevel);
    live.setAutoTransaction(true);
    // The schema types memoized on the prepared statements are the closed instance's: re-resolved against the new schema on next
    // use, and the closed instance's schema is no longer reachable from this connection
    for (final PostgresPortal statement : preparedStatements.values()) {
      statement.queryTargetType = null;
      statement.queryTargetTypeResolved = false;
    }
    return true;
  }

  /**
   * Layers TLS over the connection after the {@code S} answer to an SSLRequest, and carries on with a channel over the
   * encrypted socket. The previous channel is dropped without being closed: closing it would close the socket the TLS
   * socket is layered on.
   */
  private void upgradeToTls() throws IOException {
    final ContextConfiguration configuration = server.getConfiguration();
    try {
      channel = new ChannelBinaryServer(sslHelper.wrapWithTls(channel.socket), configuration);
    } catch (final IOException e) {
      // FINE like the closed connection the caller logs: a scanner or a health probe controls what reaches this line
      // before authenticating, so it must not be able to fill the log at the default level.
      LogManager.instance().log(this, Level.FINE, "PSQL: TLS handshake with %s failed: %s", channel.socket.getRemoteSocketAddress(),
          e.getMessage());
      throw e;
    }
    tlsActive = true;
  }

  private boolean readStartupMessage(final boolean firstPacket) {
    try {
      final long len = channel.readUnsignedInt();
      // The declared length used to be read and then ignored, so the parameter loop below ran until the
      // client chose to stop it and every pair it sent was retained (issue #6377). PostgreSQL rejects an
      // over-long startup packet outright rather than counting what is inside it, and this does the same:
      // one rule bounds the pair count, the total bytes and the time spent reading them, and it is the
      // client's own declared length that is being held to, not a limit invented here.
      if (len < 8 || len > MAX_STARTUP_MESSAGE_LENGTH)
        throw new PostgresProtocolException("Invalid startup message length " + len);

      final long protocolVersion = channel.readUnsignedInt();
      if (protocolVersion == 80877103) {
        // REQUEST FOR SSL. Only the first request of a connection is honored: a second one, or one inside TLS, is a
        // protocol violation.
        if (!firstPacket)
          throw new PostgresProtocolException("Unexpected SSL request");

        if (sslHelper.getTlsMode() == PostgresSslHelper.TlsMode.DISABLED) {
          channel.writeByte((byte) 'N');
          channel.flush();

          LogManager.instance().log(this, Level.FINE,
              "PSQL: received an SSL connection request but TLS is not enabled (" + GlobalConfiguration.POSTGRES_SSL.getKey()
                  + "). Telling the client to continue in plaintext");
        } else {
          // A client sends nothing before it has read the answer: bytes already buffered behind the SSLRequest were
          // sent in plaintext by someone who did not wait for it, and are refused rather than dropped silently or
          // replayed into the session (the class of attack of CVE-2021-23222). Only what has ALREADY arrived is seen: later
          // plaintext goes into the TLS engine and fails the handshake, so this is not an exhaustive check, and it need not be.
          if (channel.inputHasData())
            throw new PostgresProtocolException("Unexpected data after SSL request");

          channel.writeByte((byte) 'S');
          channel.flush();
          upgradeToTls();
        }

        // THE REAL STARTUP MESSAGE FOLLOWS
        return readStartupMessage(false);
      } else if (protocolVersion == 80877104) {
        // GSSAPI ENCRYPTION REQUEST: NOT SUPPORTED. libpq sends it before the SSLRequest when it has Kerberos
        // credentials (gssencmode=prefer, its default) and carries on with the SSLRequest or a plain startup after
        // the N, so answering anything else - or taking it for a startup packet - fails stock clients.
        if (gssEncRequestAnswered || tlsActive)
          throw new PostgresProtocolException("Unexpected GSSAPI encryption request");
        gssEncRequestAnswered = true;

        channel.writeByte((byte) 'N');
        channel.flush();
        return readStartupMessage(firstPacket);
      } else if (protocolVersion == 80877102) {
        // CANCEL REQUEST: stops the statement the named connection is running, as PostgreSQL does - not the connection,
        // which is what Statement.cancel() and pgjdbc's query timeout send it for (issue #9689). The secret is the
        // request's only credential, and the request gets no answer either way
        final int pid = (int) channel.readUnsignedInt();
        final int secret = (int) channel.readUnsignedInt();

        final PostgresNetworkExecutor session = ACTIVE_SESSIONS.get(pid);
        if (session == null)
          // A connection that just closed, in a race with its own cancel: routine
          LogManager.instance().log(this, Level.FINE, "PSQL: cancel request for backend %d ignored: no such backend", pid);
        else if (session.cancelSecret != secret)
          // An open connection's pid with the wrong secret is no client's race: somebody guessing keys
          logRefusedCancel(pid);
        else {
          final boolean cancelled = session.cancelRunningStatement(session.userName);
          LogManager.instance().log(this, Level.FINE, "PSQL: cancel request for backend %d: %s", pid,
              cancelled ? "statement cancelled" : "no statement running");
        }

        close();
        return false;
      }

      // THE VERSION OF THE PROTOCOL THE CLIENT SPEAKS. The startup packet is the one message of the protocol that carries
      // its own version, and the three values read above are not versions at all (they are the SSL request, the GSSAPI
      // encryption request and the cancel request). Any other value is the version the client announces, and PostgreSQL
      // refuses a startup packet whose major version is not the one it speaks (issue #12974): a client that announces a
      // protocol the server does not implement must be told so while it can still read the answer, not left to discover
      // the mismatch later, when the messages it sends are read as something else.
      final int majorVersion = (int) ((protocolVersion >> 16) & 0xFFFF);
      final int minorVersion = (int) (protocolVersion & 0xFFFF);
      if (majorVersion != PG_PROTOCOL_MAJOR) {
        // Read the rest of the packet (bounded by the length check above) before answering: closing a socket with unread
        // data sends an RST that can make the client lose the error.
        if (len > 8)
          channel.readBytes(new byte[(int) (len - 8)]);
        LogManager.instance().log(this, Level.FINE,
            "PSQL: refusing a client that speaks the frontend protocol %d.%d: this server speaks %d.%d", majorVersion,
            minorVersion, PG_PROTOCOL_MAJOR, PG_PROTOCOL_MINOR);
        writeError(ERROR_SEVERITY.FATAL, "unsupported frontend protocol " + majorVersion + "." + minorVersion
            + ": server supports " + PG_PROTOCOL_MAJOR + "." + PG_PROTOCOL_MINOR, SQLSTATE_PROTOCOL_VIOLATION);
        return false;
      }

      if (!tlsActive && sslHelper.getTlsMode() == PostgresSslHelper.TlsMode.REQUIRED) {
        // Read the rest of the packet (bounded by the length check above) before answering: closing a socket with unread
        // data sends an RST that can make the client lose the error.
        channel.readBytes(new byte[(int) (len - 8)]);
        writeError(ERROR_SEVERITY.FATAL, "SSL connection is required", "28000");
        return false;
      }

      if (len > 8) {
        final byte[] body = new byte[(int) (len - 8)];
        channel.readBytes(body);
        readStartupParameters(body);
      }
    } catch (final IOException e) {
      setErrorInTx();
      throw new PostgresProtocolException("Error on parsing startup message", e);
    }
    return true;
  }

  /**
   * Reads the {@code name\0value\0...\0} parameter section of a startup message out of the bytes the
   * message declared, rather than off the socket until the client sends a terminator (issue #6377).
   */
  private void readStartupParameters(final byte[] body) {
    int pos = 0;
    while (pos < body.length && body[pos] != 0) {
      final int nameEnd = indexOfTerminator(body, pos);
      final String paramName = new String(body, pos, nameEnd - pos, DatabaseFactory.getDefaultCharset());
      pos = nameEnd + 1;

      final int valueEnd = indexOfTerminator(body, pos);
      final String paramValue = new String(body, pos, valueEnd - pos, DatabaseFactory.getDefaultCharset());
      pos = valueEnd + 1;

      switch (paramName) {
      case "user":
        userName = paramValue;
        break;
      case "database":
        databaseName = paramValue;
        break;
      case "options":
        // libpq's PGOPTIONS / pgjdbc's "options": the run-time parameters it names with -c are set like the ones above
        sessionSettings.setFromStartupOptions(paramValue);
        break;
      case "replication":
        // NOT SUPPORTED, IGNORE IT
        break;
      default:
        // A run-time parameter (DateStyle, TimeZone, application_name, ...): the connection starts with it set, and
        // SHOW answers it (issue #8217).
        sessionSettings.setFromStartup(paramName, paramValue);
      }
    }
  }

  private static int indexOfTerminator(final byte[] body, final int from) {
    for (int i = from; i < body.length; i++)
      if (body[i] == 0)
        return i;
    throw new PostgresProtocolException("Unterminated string in startup message");
  }

  /**
   * The SQLSTATE for a failure raised while running a statement (issue #5628). Everything used to be reported as
   * {@code XX000} internal_error, which tells a driver the server broke - so a caller who divided by zero, hit a
   * unique index or lost an optimistic-concurrency race got a code that made their own mistake look like ours, and
   * a retryable conflict got a code no driver retries.
   * <p>
   * The classification itself lives in {@link ErrorCategory} so every wire protocol answers it the same way; only
   * the translation into Postgres' vocabulary is here.
   * <p>
   * {@code SCHEMA} reports {@code 42P01} undefined_table because the query-reachable case is overwhelmingly a
   * missing type, which is this database's table; the same category also covers a missing bucket or property, for
   * which a Postgres client would rather have seen {@code 42704}. As with the arithmetic split, the class - here
   * 42, syntax error or access rule violation - carries the client-vs-server verdict either way.
   */
  static String sqlStateFor(final Throwable error) {
    if (error instanceof PostgresCopyStatement.CopyException copy)
      return copy.sqlState;
    if (error instanceof PostgresSessionSettings.SettingException setting)
      return setting.sqlState;
    if (error instanceof PostgresCatalog.Refusal refusal)
      return refusal.sqlState; // program_limit_exceeded (issue #10228), feature_not_supported (issue #10371)
    if (error instanceof PostgresQueryLanguages.Refusal refusal)
      return refusal.sqlState; // feature_not_supported: a language marker this protocol does not honour
    if (error instanceof PostgresType.UnsupportedTypeException)
      return PostgresType.UnsupportedTypeException.SQLSTATE; // feature_not_supported: a parameter type this protocol does not decode
    if (error instanceof PostgresType.MalformedValueException malformed)
      return malformed.sqlState; // invalid_text_representation, invalid_binary_representation: the client's value is no value of its type
    if (CauseChain.contains(error, PostgresSessionHeap.NoRoomException.class))
      return PostgresSessionHeap.NoRoomException.SQLSTATE; // out_of_memory: not a conflict to run the statement again for
    return switch (ErrorCategory.of(error)) {
      // serialization_failure - the code drivers auto-retry on. Also a follower's refusal naming the leader (issue
      // #9845): the wire has no redirect code, so the leader is named in the message instead (see withLeaderRedirect)
      case RETRY -> "40001";
      case ARITHMETIC -> arithmeticSqlState(error);
      case DUPLICATED_KEY -> "23505"; // unique_violation
      case ALREADY_EXISTS -> alreadyExistsSqlState(error);
      case NOT_FOUND -> "P0002";      // no_data_found - class 02 is a completion condition, not an error
      case SCHEMA -> "42P01";         // undefined_table - a type is this database's table
      case SECURITY -> "42501";       // insufficient_privilege
      case VALIDATION -> validationSqlState(error);
      case PARSING -> CauseChain.contains(error, UnknownFunctionException.class) ?
          "42883" :                   // undefined_function (issue #11314)
          "42601";                    // syntax_error
      case TIMEOUT -> "57014";        // query_canceled
      case TERMINATED -> "57014";     // query_canceled - what a CancelRequest or pg_cancel_backend ends a statement with
      case UNAVAILABLE -> SQLSTATE_CANNOT_CONNECT_NOW; // cannot_connect_now - a database that is held, not one that does not exist
      case DATABASE_NOT_FOUND -> SQLSTATE_INVALID_CATALOG_NAME; // invalid_catalog_name - one that does not exist (issue #10795)
      case SERVER -> CauseChain.contains(error, HeapLimitExceededException.class) ?
          SQLSTATE_PROGRAM_LIMIT_EXCEEDED : // a value, a row or a result that is too large, whoever else is running
          "XX000";                    // internal_error
    };
  }

  /**
   * The SQLSTATE Postgres answers the same taken name with (issue #10153): {@code 42P07} duplicate_table for what Postgres calls a
   * relation - a type is this database's table, and an index or a view is a relation there too - {@code 42701} duplicate_column for
   * a property, and {@code 42710} duplicate_object for everything else, a constraint, a trigger or a function among them. All three
   * are class 42, so a client that only reads the class still sees its own mistake, not a server fault ({@code XX000}) nor a
   * missing table ({@code 42P01}), which is what it was told before.
   */
  private static String alreadyExistsSqlState(final Throwable error) {
    // An index (or a constraint's index) that exists already under another name (issue #11392): an index is a relation
    if (CauseChain.contains(error, EquivalentIndexException.class))
      return "42P07";                                                         // duplicate_table
    final AlreadyExistsException taken = CauseChain.find(error, AlreadyExistsException.class);
    final AlreadyExistsException.Kind kind = taken != null ? taken.getKind() : null;
    if (kind == null)
      return "42710";
    return switch (kind) {
      case TYPE, INDEX, MATERIALIZED_VIEW, CONTINUOUS_AGGREGATE -> "42P07"; // duplicate_table
      case PROPERTY -> "42701";                                             // duplicate_column
      default -> "42710";                                                   // duplicate_object
    };
  }

  /**
   * The SQLSTATE Postgres answers the same refused value with (issue #11314). Every one of them was {@code 22023}
   * invalid_parameter_value, so a client that branches on the code (Rails' NotNullViolation, Django's IntegrityError for class
   * 23 against DataError for class 22, Hibernate's ConstraintViolationException) could not tell a violated constraint from a bad
   * argument:
   * <ul>
   * <li>a declared constraint, by the {@link ValidationException.Kind} it carries: MANDATORY and NOTNULL are {@code 23502}
   * not_null_violation; MIN, MAX, REGEXP and READONLY, rules on the value that Postgres writes as CHECK constraints, are
   * {@code 23514} check_violation; a string or a binary over its MAX length is {@code 22001} string_data_right_truncation, what
   * a {@code varchar(n)} answers; a value of another type is {@code 42804} datatype_mismatch; a character the storage charset
   * cannot encode is {@code 22021} character_not_in_repertoire;</li>
   * <li>a conversion the value fails: a number the type cannot hold is {@code 22003} numeric_value_out_of_range, text that is
   * not a date {@code 22007} invalid_datetime_format, text that is not a number {@code 22P02} invalid_text_representation;</li>
   * <li>a runtime type error ({@link TypeMismatchException}) is {@code 42804} datatype_mismatch.</li>
   * </ul>
   * Anything else keeps {@code 22023}. The kind is read first: it is the engine's own verdict, while a conversion's cause can
   * sit anywhere below a refusal that says more.
   */
  private static String validationSqlState(final Throwable error) {
    final ValidationException refused = CauseChain.find(error, ValidationException.class);
    final ValidationException.Kind kind = refused != null ? refused.getKind() : null;
    if (kind != null)
      return switch (kind) {
        case MANDATORY, NOT_NULL -> "23502";       // not_null_violation
        case MIN, MAX, REGEXP, READONLY -> "23514"; // check_violation
        case MAX_LENGTH -> "22001";                // string_data_right_truncation
        case TYPE -> "42804";                      // datatype_mismatch
        case ENCODING -> "22021";                  // character_not_in_repertoire
      };
    if (CauseChain.contains(error, ValueOutOfRangeException.class))
      return "22003";                              // numeric_value_out_of_range
    if (CauseChain.contains(error, DateTimeException.class))
      return "22007";                              // invalid_datetime_format
    if (CauseChain.contains(error, NumberFormatException.class))
      return "22P02";                              // invalid_text_representation
    if (CauseChain.contains(error, TypeMismatchException.class))
      return "42804";                              // datatype_mismatch
    if (CauseChain.contains(error, ObjectInUseException.class))
      return "55006";                              // object_in_use: a non-empty type, an indexed property (issue #11803)
    if (CauseChain.contains(error, ImplicitTransactionRequiredException.class))
      return "25001";                              // active_sql_transaction: CALL { ... } IN TRANSACTIONS in a transaction (#12161)
    return "22023";                                // invalid_parameter_value
  }

  /**
   * Splits ArcadeDB's two arithmetic failures into the two SQLSTATEs Postgres uses for them. Both live in class 22
   * (data exception), so the client-vs-server verdict does not depend on getting the split right; a message the
   * engine grows later and this does not recognise still reports as a data exception rather than a server fault.
   */
  private static String arithmeticSqlState(final Throwable error) {
    final ArithmeticErrorException arithmetic = CauseChain.find(error, ArithmeticErrorException.class);
    final String message = arithmetic != null ? arithmetic.getMessage() : null;
    return message != null && message.contains("by zero") ?
        "22012" :   // division_by_zero
        "22003";    // numeric_value_out_of_range
  }

  /**
   * The text a client is told for a failure the ENGINE raised: the message itself, or, in production mode, the one
   * placeholder every surface uses ({@link ArcadeDBServer#CONCEALED_ERROR_MESSAGE}). The SQLSTATE sent alongside is
   * the bounded part a driver acts on and stays. Without it the {@code M} field carried the raw exception text, which
   * for a duplicated key holds the customer's stored values (issue #8931). Errors the protocol layer itself words
   * ({@link PostgresProtocolException}) are bounded text and do not go through here.
   * <p>
   * A follower's refusal that names the leader also gets the leader's address, in every mode: see
   * {@link #withLeaderRedirect}.
   */
  private String clientMessage(final String message, final Throwable cause) {
    return withLeaderRedirect(concealableMessage(message, cause), cause);
  }

  /**
   * The text of the ErrorResponse for the failure of the statement {@code statement} of {@code language}, as the query or the
   * portal holds it: {@link #clientMessage}, except that the refusal of that statement at COMPILATION (a syntax error, an unknown
   * function or procedure, an undefined variable) is answered in full in production mode too (issue #15774, the rule of #15765).
   * It names the client's own text, which is what it needs to fix it. What fails while the statement runs stays concealed, and so
   * does the refusal of a statement the engine compiled from a value it read: it names another text.
   * <p>
   * A refusal revealed in production mode is worded from the frame {@link ErrorConcealment#isCompileRefusal} vetted
   * ({@link ErrorConcealment#reasonOf}) and never from the cause of the failure caught, a frame nothing vouches for.
   *
   * @param action    what the protocol was doing with the statement: "executing" or "parsing"
   * @param language  the language of the statement, null when the failure came before its text was read
   * @param statement the statement without its language marker, null when there is none
   */
  private String statementErrorMessage(final String action, final Exception error, final String language, final String statement) {
    final boolean syntax = error instanceof CommandParsingException;
    final String prefix = (syntax ? "Syntax error on " : "Error on ") + action + " query: ";
    if (server.isProductionMode() && ErrorConcealment.isCompileRefusal(error, compiledTextOf(language, statement)))
      return prefix + ErrorConcealment.describe(ErrorConcealment.reasonOf(error));
    if (!syntax)
      return clientMessage(prefix + error.getMessage(), error);
    // The "Syntax error" wording assumes only genuine parse failures are a CommandParsingException, which holds on the paths that
    // run an already-parsed statement, where execution failures are CommandExecutionException. If one ever wraps a non-parse
    // cause, sqlStateFor reports that cause - correctly, and clients branch on the SQLSTATE - while this text still reads
    // "Syntax error". A cause that has no message of its own says nothing: the reason of the failure is named instead of "null"
    final String cause = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
    return clientMessage(prefix + (cause != null && !cause.isBlank() ? cause : ErrorConcealment.describe(ErrorConcealment.reasonOf(error))),
        error);
  }

  /**
   * The text the engine compiled for the statement {@code statement} of {@code language}, which is the one its refusal names
   * (the statement {@link CommandParsingException#isCompiledFrom} is asked about): the engine text ({@link #toEngineText}) of the statement,
   * or of the query inside a {@code COPY (query) TO STDOUT}, the only part of a COPY an engine is handed. Null when there is
   * nothing to compare. Computed on the error path only.
   */
  private String compiledTextOf(final String language, final String statement) {
    if (language == null || statement == null)
      return null;
    try {
      return toEngineText(language, PostgresCopyStatement.isCopy(statement) ?
          PostgresCopyStatement.parse(statement, language, statementConformingStrings).getQuery() :
          statement);
    } catch (final RuntimeException e) {
      // A COPY this server declines: no engine compiled anything of it
      return null;
    }
  }

  /**
   * {@code text}, followed by the leader's address when {@code error} is a follower's refusal of leader-only work that
   * names one (issue #9845). The Postgres wire has no redirect and the SQLSTATE stays {@code 40001} - see
   * {@link #sqlStateFor} - so the address in the message is the only thing a client, a connection pool or an operator
   * can act on, and it used to be dropped. Appended after concealment, as the gRPC transport does: it is an address the
   * cluster put there, not engine detail.
   */
  static String withLeaderRedirect(final String text, final Throwable error) {
    return ServerIsNotTheLeaderException.withLeaderSentence(text, error);
  }

  /** {@link #clientMessage} without the leader redirect: the message, or the placeholder in production mode. */
  private String concealableMessage(final String message, final Throwable cause) {
    // A refused SET/DISCARD is text the protocol layer wrote, with no user data in it, and the explanation is what the
    // client is owed; it is also a client mistake, never a server fault (issue #9327). A refused catalog query is the same: text
    // this server wrote, with at most the relation the client named in it (issue #10371). So is a refused language marker,
    // with at most the language name the client sent. So is a refused parameter type, with only the OID the client sent (issue #12312) and, for
    // the row type of a relation the user may read, the name pg_type answers that user with (issue #13978). So is a parameter value
    // that is no value of its type, with at most the value the client sent itself (issue #14424): no stored data, and a client
    // mistake that must not be logged as a server fault with its stack trace once per malformed Bind
    if (!server.isProductionMode() || cause instanceof PostgresSessionSettings.SettingException
        || cause instanceof PostgresCatalog.Refusal || cause instanceof PostgresQueryLanguages.Refusal
        || cause instanceof PostgresType.UnsupportedTypeException || cause instanceof PostgresType.MalformedValueException)
      return message;
    // The client no longer sees the text, so the server log is the only copy the operator has. A routine, client-driven
    // failure (syntax error, duplicated key, ...) is not an incident: the message alone, no stack trace. Anything the
    // classifier cannot attribute to the client is a server fault and keeps its severity and its stack trace
    if (ErrorCategory.of(cause) == ErrorCategory.SERVER)
      LogManager.instance().log(this, Level.SEVERE, "PSQL: %s", cause, message);
    else
      LogManager.instance().log(this, Level.INFO, "PSQL: %s", null, message);
    return ArcadeDBServer.CONCEALED_ERROR_MESSAGE;
  }

  private void writeError(final ERROR_SEVERITY severity, final String message, final String errorCode) {
    // Every field of an ErrorResponse ends at its first NUL, and a NUL where a field should start ends the response: a message
    // that echoes one the client sent (a parameter value, a statement) would cut the severity and the SQLSTATE off (issue #14424)
    final String errorMessage = message.indexOf('\0') < 0 ? message : message.replace("\0", "\\0");
    try {
      final String sev = severity.toString();

      final int length = 4 + //
          1 + errorMessage.getBytes(StandardCharsets.UTF_8).length + 1 +//
          1 + sev.getBytes(StandardCharsets.UTF_8).length + 1 +//
          1 + errorCode.getBytes(StandardCharsets.UTF_8).length + 1 +//
          1;

      channel.writeByte((byte) 'E');
      channel.writeUnsignedInt(length);

      channel.writeByte((byte) 'M');
      writeString(errorMessage);

      channel.writeByte((byte) 'S');
      writeString(sev);

      channel.writeByte((byte) 'C');
      writeString(errorCode);

      channel.writeByte((byte) 0);
      flushReplies();
    } catch (final IOException e) {
      setErrorInTx();
      throw new PostgresProtocolException("Error on sending error '" + errorMessage + "' to the client", e);
    }
  }

  private void writeMessage(final String messageName, final WriteMessageCallback callback, final char messageCode,
      final long length) {
    try {
      channel.writeByte((byte) messageCode);
      channel.writeUnsignedInt((int) length);
      if (callback != null)
        callback.write();
      // Not flushed here, see unflushedReplies: with TCP_NODELAY set, a flush per message was a write and a TCP segment per message
      unflushedReplies = true;
      if (messageCode == 'Z')
        flushReplies();

      if (DEBUG)
        LogManager.instance().log(this, Level.INFO, "PSQL:-> %s (%s - %s) (thread=%s)", null, messageName, messageCode,
            FileUtils.getSizeAsString(length), Thread.currentThread().threadId());

    } catch (final IOException e) {
      setErrorInTx();
      throw new PostgresProtocolException("Error on sending '" + messageName + "' message", e);
    }
  }

  /**
   * Reads the client's next message, blocking on the socket until its first byte arrives (issue #6410).
   * <p>
   * This used to open with {@code if (!channel.inputHasData()) { sleep(100); return false; }}, which made
   * every idle connection wake its thread ten times a second to ask an empty socket whether anything had
   * turned up - and a Postgres client pool is expected to hold long-lived, mostly-idle connections, so the
   * cost was 10 wakeups per second per pooled connection, for no work. It also meant the end of the stream
   * was never read: a client that went away left its thread polling a socket that would never produce
   * another byte, because {@code available()} answers 0 for a closed peer exactly as it does for an idle one.
   * <p>
   * Blocking is safe on both of the paths that have to keep working. A server-side {@link #close()} - the
   * cancel-request path uses it on another connection's executor - closes the socket, and closing a socket
   * breaks a thread blocked reading it. A client that closes cleanly produces the EOF the arm below already
   * handled. Before authentication the socket carries the handshake timeout armed in the constructor, so a
   * silent client is bounded by it rather than by a poll loop of this method's own (issue #6377).
   *
   * @return false when the connection is finished - end of stream, or a socket closed under it - in which
   * case the caller must stop reading from it. True when a message was read and dispatched.
   */
  private boolean readMessage(final String messageName, final ReadMessageCallback callback, final long maxLength,
      final char... expectedMessageCodes) {
    try {
      // About to wait for the client: what it is owed goes out first, unless the next message is already here (a pipeline). Any byte
      // of it counts: a client finishes a message it started before it waits for a reply. Over TLS only decrypted bytes are seen,
      // which flushes once more than needed, never once less
      if (unflushedReplies && !reuseLastByte && !channel.inputHasData())
        flushReplies();
      final char type = (char) readNextByte();
      final long length = channel.readUnsignedInt();

      // Checked before anything of the message is read, so that a message that declares more than its reader accepts is refused at
      // once instead of being waited for or read through
      if (length > maxLength)
        throw new PostgresProtocolException("Invalid length " + length + " for message " + messageName);

      if (expectedMessageCodes != null && expectedMessageCodes.length > 0) {
        // VALIDATE MESSAGES
        boolean valid = false;
        for (int i = 0; i < expectedMessageCodes.length; i++) {
          if (type == expectedMessageCodes[i]) {
            valid = true;
            break;
          }
        }

        if (!valid)
          // Answered by the caller, which knows what it was waiting for, and the connection ends: the body is not read here. It
          // used to be read to its end first, which waited on a client that declared a body and did not send it
          throw new UnexpectedMessageTypeException(type, length - 4, messageName);
      }

      //if (length > 4)
      callback.read(type, length - 4);

      return true;

    } catch (final EOFException e) {
      // CLIENT CLOSES THE CONNECTION
      setErrorInTx();
      return false;
    } catch (final IOException e) {
      setErrorInTx();
      if (shutdown)
        // The socket was closed under the blocked read, by this executor's own close() - the cancel-request
        // path calls it from another connection's thread. That is a shutdown, not a protocol error, and it
        // must not be logged as one.
        return false;
      throw new PostgresProtocolException("Error on reading " + messageName + " message: " + e.getMessage(), e);
    }
  }

  private int readNextByte() throws IOException {
    if (reuseLastByte) {
      // USE THE BYTE ALREADY READ
      reuseLastByte = false;
      return nextByte;
    }

    return nextByte = channel.readUnsignedByte();
  }

  private void reuseLastByte() {
    reuseLastByte = true;
  }

  private String readString() throws IOException {
    return readString(Long.MAX_VALUE);
  }

  /**
   * Reads a null-terminated string out of at most {@code limit} bytes, the ones a message has left.
   *
   * @return the string, or null when it does not fit: those bytes end before its terminator, or it is longer than the read buffer.
   * Nothing is read past the {@code limit}, and what is left of the message is not read at all
   */
  private String readString(final long limit) throws IOException {
    int len = 0;
    for (; len < buffer.length; len++) {
      if (len >= limit)
        return null;
      final int b = readNextByte();
      if (b == 0) {
        lastStringBytes = len + 1;
        return new String(buffer, 0, len, DatabaseFactory.getDefaultCharset());
      }

      buffer[len] = (byte) b;
    }

    if (limit != Long.MAX_VALUE)
      // A string of a message of known length that fills the buffer: the rest of it is not read to find where it ends
      return null;

    len = readUntilTerminator(len);

    throw new PostgresProtocolException("String content (" + len + ") too long (>" + BUFFER_LENGTH + ")");
  }

  /**
   * Reads the text of a simple Query out of exactly the bytes its message declares (issue #15572): never a byte of the message
   * that follows, and never a byte less than the whole message, whatever the text looks like. A text read up to its first zero
   * byte took the messages behind an unterminated one as statement text, and left what follows an early terminator to be read as
   * the next message.
   *
   * <p>
   * As {@link #readStatementText(long)} does for a Parse, the text is read into the buffer and, once that is full, into an array
   * that grows with the bytes that actually arrive, up to {@link #statementTextLimit()}: past it the bytes are read and not kept.
   *
   * @return the text, or null when its terminator is not the last byte of the message (there is none, or bytes follow it) or
   * when the text is well formed and longer than the maximum ({@link #statementTextTooLong} tells which). The message is read
   * whole in every case
   */
  private String readSimpleQueryText(final long messageBodyLength) throws IOException {
    final int maxLength = statementTextLimit();
    byte[] bytes = buffer;
    long terminatorAt = -1;
    int len = 0;
    statementTextTooLong = false;
    for (long i = 0; i < messageBodyLength; i++) {
      final int b = readNextByte();
      if (terminatorAt < 0) {
        if (b == 0)
          terminatorAt = i;
        else if (len < maxLength) {
          if (len == bytes.length)
            bytes = Arrays.copyOf(bytes, (int) Math.min(2L * len, maxLength));
          bytes[len++] = (byte) b;
        }
      }
    }

    if (terminatorAt < 0 || terminatorAt != messageBodyLength - 1)
      return null;

    if (terminatorAt > maxLength) {
      statementTextTooLong = true;
      return null;
    }

    return new String(bytes, 0, len, DatabaseFactory.getDefaultCharset());
  }

  /**
   * Reads the null-terminated text of a statement, the one string of the protocol that is not a name: it may be far longer than the
   * {@link #BUFFER_LENGTH} a name is read into (a generated INSERT, a long IN list, a script), as in PostgreSQL where it can take
   * 1 GB. It is read into the buffer and, once that is full, into an array that grows with the bytes that actually arrive, up to
   * {@link #statementTextLimit()}, so a client that declares a long message and stops sending holds the bytes
   * it sent and not the length it declared.
   *
   * @param limit the bytes the message has left; nothing is read past it
   *
   * @return the text, or null when the message ends before its terminator or the text is longer than the maximum ({@link
   * #statementTextTooLong} tells which: a text past the maximum whose message ends before its terminator is an unterminated one),
   * in which case the bytes read so far are dropped, and what is left of the message is read only to look for the terminator
   */
  private String readStatementText(final long limit) throws IOException {
    final int maxLength = statementTextLimit();
    byte[] bytes = buffer;
    int len = 0;
    statementTextTooLong = false;
    while (true) {
      if (len >= limit)
        return null;
      final int b = readNextByte();
      if (b == 0) {
        lastStringBytes = len + 1;
        return new String(bytes, 0, len, DatabaseFactory.getDefaultCharset());
      }
      if (len >= maxLength) {
        // Too long is told from unterminated only by the message's own end: what is left of it is read, not kept, to see whether
        // the terminator is in it. A text with no bound (limit) is read to its terminator by the caller. Reading it costs no
        // memory, and it is also what lets the client read the refusal: closing the socket on bytes it is still sending resets
        // the connection, and a reset drops the error on its way to the client
        statementTextTooLong = limit == Long.MAX_VALUE || hasTerminatorWithin(limit - len - 1);
        return null;
      }
      if (len == bytes.length)
        bytes = Arrays.copyOf(bytes, (int) Math.min(2L * len, maxLength));
      bytes[len++] = (byte) b;
    }
  }

  /** Reads at most {@code remaining} bytes, keeping none, and tells whether a terminator is among them. */
  private boolean hasTerminatorWithin(final long remaining) throws IOException {
    for (long i = 0; i < remaining; i++)
      if (readNextByte() == 0)
        return true;
    return false;
  }

  /**
   * The longest statement text accepted: {@link GlobalConfiguration#POSTGRES_MAX_PARAM_SIZE}, and never less than the
   * {@link #MIN_STATEMENT_TEXT_LIMIT} a statement could be before that setting bounded it, so a server that lowered the setting for
   * its bind parameters keeps running the statements it ran.
   */
  private int statementTextLimit() {
    return Math.max(MIN_STATEMENT_TEXT_LIMIT, server.getConfiguration().getValueAsInteger(GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE));
  }

  private String statementTooLongMessage() {
    return "longer than " + statementTextLimit() + " bytes (" + GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.getKey() + ", at least "
        + MIN_STATEMENT_TEXT_LIMIT + ")";
  }

  private void writeString(final String text) throws IOException {
    channel.writeBytes(text.getBytes(StandardCharsets.UTF_8));
    channel.writeByte((byte) 0);
  }

  private int readUntilTerminator(int len) throws IOException {
    // OUT OF BUFFER SIZE, CONTINUE READING AND DISCARD THE CONTENT
    for (; readNextByte() != 0; len++) {
    }
    return len;
  }

  private void readBytes(final long len) throws IOException {
    for (long i = 0; i < len; i++)
      readNextByte();
  }

  /** A CommandComplete for a statement the server did not parse: tagged from its text, see {@link PostgresCommandTag}. */
  private void writeCommandComplete(final String queryText, final long resultSetCount) {
    writeCommandComplete(null, queryText, resultSetCount);
  }

  /**
   * A CommandComplete tagged from {@code statement} when the server parsed one, and from {@code queryText} otherwise (issues
   * #11312, #11313): see {@link PostgresCommandTag}.
   */
  private void writeCommandComplete(final Statement statement, final String queryText, final long resultSetCount) {
    final String tag = PostgresCommandTag.of(statement, queryText, resultSetCount);
    writeMessage("command complete",
        () -> writeString(tag), 'C', 4 + tag.length() + 1);
  }

  /**
   * True for any statement that ends an explicit transaction block, whichever keyword the client used
   * (issue #6457) - COMMIT, END, ROLLBACK, ABORT, with their {@code WORK}/{@code TRANSACTION} and {@code AND NO CHAIN}
   * forms (issue #9631). While the transaction is aborted, real Postgres treats them all identically - a plain
   * rollback - rather than distinguishing COMMIT (which would otherwise try to persist writes that already failed).
   * An {@code AND CHAIN} is not one: this server cannot honor it, so it is refused like any other statement there.
   */
  private static boolean isTransactionEndStatement(final String upperCaseText) {
    final PostgresTransactionStatement statement = PostgresTransactionStatement.parse(upperCaseText);
    return statement != null && statement.endsBlock();
  }

  private void writeNoData() {
    writeMessage("no data", null, 'n', 4);
  }

  /**
   * Writes ParameterDescription message ('t') describing the parameters of a prepared statement.
   * This is required by the PostgreSQL extended query protocol for DESCRIBE 'S' (Statement).
   */
  private void writeParameterDescription(final PostgresPortal portal) {
    final int paramCount = portal.parameterTypes != null ? portal.parameterTypes.size() : 0;
    // Message format: 't' + int32 length + int16 param count + int32[] type OIDs
    final int messageLength = 4 + 2 + (paramCount * 4);

    writeMessage("parameter description", () -> {
      channel.writeShort((short) paramCount);
      if (portal.parameterTypes != null) {
        for (final Long typeOid : portal.parameterTypes) {
          channel.writeUnsignedInt(typeOid != null ? typeOid.intValue() : 0); // 0 = unspecified type
        }
      }
    }, 't', messageLength);
  }

  /**
   * How many values a Bind of {@code statement} must supply: one per entry of its parameter list, which Parse sized to the highest
   * {@code $N} the text references or to the types the client declared, whichever is larger (issue #11018).
   */
  private static int requiredParameters(final PostgresPortal statement) {
    return statement.parameterTypes != null ? statement.parameterTypes.size() : 0;
  }

  /**
   * The highest {@code $N} placeholder {@code query} references (e.g. 3 for a text that mentions {@code $3}), 0 for none, and a
   * number above {@link #MAX_STATEMENT_PARAMETERS} for one no Bind could ever supply.
   * <p>
   * Read the way the ArcadeDB SQL lexer reads the text, because a value is now refused when the count is wrong (issue #11018), so
   * {@code query} is the ENGINE text ({@link #toEngineText}), whose string literals are already in the lexer's form: a {@code $N}
   * inside a single- or double-quoted string, a back-tick quoted name, a line comment ({@code -- } to the end of the line) or a
   * block comment is not a placeholder, and a backslash escapes the character after it in all three quoted forms. A PostgreSQL
   * dollar-quoted literal ({@code $$...$$}, {@code $tag$...$tag$}), which the engine text keeps as it was, is skipped too. A
   * {@code $N} followed by a letter or digit is part of an identifier, as {@code $1abc} is. It used to be a regular expression over
   * the raw text, which counted {@code '$5'} as a fifth parameter.
   */
  static int highestParameterPlaceholder(final String query) {
    return scanPlaceholders(query, null);
  }

  /**
   * The numbers of the placeholders {@code $N} of {@code query} that are the count of rows of a {@code LIMIT}, {@code SKIP},
   * {@code OFFSET} or {@code FETCH FIRST | NEXT}: a bigint whatever the client sent it as, which is what PostgreSQL infers for them.
   */
  static BitSet rowLimitPlaceholders(final String query) {
    final BitSet rowCounts = new BitSet();
    scanPlaceholders(query, rowCounts);
    return rowCounts;
  }

  /**
   * One pass over {@code query} for both answers Parse needs: returns what {@link #highestParameterPlaceholder} documents and, when
   * {@code rowCounts} is given, sets in it the number of each placeholder that is the operand of a row-count keyword (those above
   * {@link #MAX_STATEMENT_PARAMETERS} left out: no Bind supplies them, and the set stays bounded whatever number the text spells).
   * <p>
   * The operand of a keyword is the placeholder whose preceding token, whitespace and comments apart, is that keyword:
   * {@code LIMIT /* count *}{@code / $1} is one, and neither a keyword inside a comment or a literal nor {@code LIMIT (1) + $1} is.
   * The words are compared where they stand in the text, so the scan allocates nothing per word.
   */
  private static int scanPlaceholders(final String query, final BitSet rowCounts) {
    int highest = 0;
    // The word right before the current position (-1: what precedes is not a word), and the word right before that one
    int wordStart = -1;
    int wordEnd = -1;
    int earlierStart = -1;
    int earlierEnd = -1;
    final int length = query.length();
    int i = 0;
    while (i < length) {
      final char c = query.charAt(i);
      if (c == '\'' || c == '"' || c == '`') {
        // A quoted string or name: skip to the matching quote, stepping over every escaped character
        ++i;
        while (i < length && query.charAt(i) != c)
          i += query.charAt(i) == '\\' ? 2 : 1;
        ++i;
        wordStart = -1;
      } else if (c == '-' && i + 2 < length && query.charAt(i + 1) == '-' && query.charAt(i + 2) == ' ') {
        while (i < length && query.charAt(i) != '\n')
          ++i;
      } else if (c == '/' && i + 1 < length && query.charAt(i + 1) == '*') {
        final int end = query.indexOf("*/", i + 2);
        i = end < 0 ? length : end + 2;
      } else if (Character.isWhitespace(c)) {
        ++i;
      } else if (Character.isLetter(c)) {
        int end = i + 1;
        while (end < length && (Character.isLetterOrDigit(query.charAt(end)) || query.charAt(end) == '_'))
          ++end;
        earlierStart = wordStart;
        earlierEnd = wordEnd;
        wordStart = i;
        wordEnd = end;
        i = end;
      } else if (c == '$' && i + 1 < length && query.charAt(i + 1) >= '0' && query.charAt(i + 1) <= '9') {
        long position = 0;
        int j = i + 1;
        for (; j < length && query.charAt(j) >= '0' && query.charAt(j) <= '9'; ++j)
          position = Math.min(position * 10 + (query.charAt(j) - '0'), Integer.MAX_VALUE);
        final boolean partOfIdentifier = j < length && (Character.isLetterOrDigit(query.charAt(j)) || query.charAt(j) == '_');
        if (!partOfIdentifier) {
          if (position > highest)
            highest = (int) position;
          if (rowCounts != null && wordStart >= 0 && position <= MAX_STATEMENT_PARAMETERS
              && isRowCountKeyword(query, wordStart, wordEnd, earlierStart, earlierEnd))
            rowCounts.set((int) position);
        }
        wordStart = -1;
        i = j;
      } else if (c == '$') {
        final int end = endOfDollarQuotedLiteral(query, i);
        i = end > 0 ? end : i + 1;
        wordStart = -1;
      } else {
        wordStart = -1;
        ++i;
      }
    }
    return highest;
  }

  /**
   * Whether the word at {@code [start, end)} of {@code query} takes a count of rows as its operand: {@code LIMIT}, {@code SKIP},
   * {@code OFFSET}, or the {@code FIRST} / {@code NEXT} of a {@code FETCH}, whose own word is at {@code [earlierStart, earlierEnd)}.
   */
  private static boolean isRowCountKeyword(final String query, final int start, final int end, final int earlierStart,
      final int earlierEnd) {
    if (isWord(query, start, end, "LIMIT") || isWord(query, start, end, "SKIP") || isWord(query, start, end, "OFFSET"))
      return true;
    return earlierStart >= 0 && isWord(query, earlierStart, earlierEnd, "FETCH") && (isWord(query, start, end, "FIRST") || isWord(query,
        start, end, "NEXT"));
  }

  private static boolean isWord(final String query, final int start, final int end, final String keyword) {
    return end - start == keyword.length() && query.regionMatches(true, start, keyword, 0, keyword.length());
  }

  /**
   * The index right after the PostgreSQL dollar-quoted literal opened at {@code start} ({@code $$...$$} or
   * {@code $tag$...$tag$}, a tag not starting with a digit), or -1 when none opens there or it is not closed.
   */
  private static int endOfDollarQuotedLiteral(final String query, final int start) {
    final int length = query.length();
    int i = start + 1;
    if (i < length && (Character.isLetter(query.charAt(i)) || query.charAt(i) == '_'))
      while (i < length && (Character.isLetterOrDigit(query.charAt(i)) || query.charAt(i) == '_'))
        ++i;
    if (i >= length || query.charAt(i) != '$')
      return -1;
    final String tag = query.substring(start, i + 1);
    final int close = query.indexOf(tag, i + 1);
    return close < 0 ? -1 : close + tag.length();
  }

  private PostgresPortal getPortal(final String name, final boolean remove) {
    if (remove)
      return portals.remove(name);
    else
      return portals.get(name);
  }

  private void createResultSet(final PostgresPortal portal, final Object... elements) {
    portal.executed = true;
    portal.fullResultSet = createResultSet(elements);
    portal.columns = getColumns(portal.fullResultSet);
  }

  private List<Result> createResultSet(final Object... elements) {
    if (elements.length % 2 != 0)
      throw new IllegalArgumentException("Result set elements must be in pairs");

    final List<Result> resultSet = new ArrayList<>();
    for (int i = 0; i < elements.length; i += 2) {
      final Map<String, Object> map = new HashMap<>(2);
      map.put((String) elements[i], elements[i + 1]);
      resultSet.add(new ResultInternal(map));
    }
    return resultSet;
  }

  /**
   * Trims a statement's text and strips ONE trailing {@code ';'} (and the whitespace in front of it), the form every
   * statement matcher of this class expects: {@link PostgresTransactionStatement#parse} matches whole tokens up to the
   * end of the text, and {@link PostgresCommandTag} derives the command tag from the text. Shared by the simple-query and the
   * extended-query protocol so the two cannot disagree on what a transaction-control statement looks like (issue #8245).
   */
  static String normalizeStatementText(final String text) {
    String normalized = text.trim();
    if (normalized.endsWith(";"))
      normalized = normalized.substring(0, normalized.length() - 1).trim();
    return normalized;
  }

  /**
   * True for a statement text made only of {@code ;} and whitespace, empty included: PostgreSQL's parser finds no statement in
   * it, so it is the empty query on both protocols (issue #11028). {@link #normalizeStatementText} strips one {@code ;} only,
   * so {@code ";;"} reaches here as {@code ";"}.
   */
  static boolean isEmptyStatement(final String text) {
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c != ';' && !Character.isWhitespace(c))
        return false;
    }
    return true;
  }

  /**
   * The language of {@code query} and the text its engine is handed. Only a {@code {language}} marker that is the first
   * token of the statement selects a language, and only one {@link GlobalConfiguration#POSTGRES_LANGUAGES} permits: see
   * {@link PostgresQueryLanguages}.
   *
   * @throws PostgresQueryLanguages.Refusal for a leading marker this protocol does not honour
   */
  private Query getLanguageAndQuery(final String query) {
    final PostgresQueryLanguages.Selection selection = languages.select(query);
    final String language = selection.language();
    String queryText = selection.text();

    if (QUOTED_IDENTIFIERS && ("sql".equals(language) || "sqlscript".equals(language)) && !isSessionCommand(queryText))
      // POSTGRES CLIENTS QUOTE IDENTIFIERS WITH DOUBLE QUOTES, WHILE ARCADEDB SQL USES BACK-TICKS (ISSUE #5369)
      queryText = PostgresQuotedIdentifierRewriter.rewrite(queryText, statementConformingStrings);

    return new Query(language, queryText);
  }

  /**
   * The text the engine of {@code language} is handed for {@code text}: for SQL, Cypher, Gremlin and the MongoDB language, every
   * string literal written in the form the lexer of that language decodes to the value PostgreSQL reads, under the
   * {@code standard_conforming_strings} the text was received with (issue #10871). Applied where the engine is called and
   * not in {@link #getLanguageAndQuery}: the catalog, {@code COPY} and transaction-control parsers of this module read the statement
   * with PostgreSQL's own literal rules.
   */
  private String toEngineText(final String language, final String text) {
    return "sql".equalsIgnoreCase(language) || "sqlscript".equalsIgnoreCase(language) ?
        PostgresQuotedIdentifierRewriter.toEngineLiterals(text, statementConformingStrings) :
        PostgresLanguageLiterals.toEngineLiterals(language, text, statementConformingStrings);
  }

  /**
   * Session commands such as {@code SET search_path TO "$user", public} are handled by the protocol itself and never
   * reach the SQL engine, so their double quotes must be left alone.
   * <p>
   * The emulated system-information queries are in the same category, and for the same reason: rewriting the
   * quotes in {@code SELECT current_schema() AS "schema"} left an alias in back-ticks that
   * {@link PostgresSystemQuery} no longer recognised, and the query fell through to a SQL engine that has no
   * such function (issue #5290).
   */
  private static boolean isSessionCommand(final String queryText) {
    return queryText.regionMatches(true, 0, "SET ", 0, 4) || queryText.regionMatches(true, 0, "RESET ", 0, 6)
        || queryText.regionMatches(true, 0, "SHOW ", 0, 5) || PostgresSystemQuery.parse(queryText) != null;
  }

  private void emptyQueryResponse() {
    writeMessage("empty query response", null, 'I', 4);
  }

  private void portalSuspendedResponse() {
    writeMessage("portal suspended response", null, 's', 4);
  }

  private void setErrorInTx() {
    if (explicitTransactionStarted)
      errorInTransaction = true;
  }

  /**
   * Ends the transaction a successful simple query ran in, the way PostgreSQL's {@code exec_simple_query()} does with
   * {@code finish_xact_command()} (issue #8214). Outside an explicit BEGIN block a 'Q' is a transaction of its own,
   * but it can arrive while an extended-protocol pipeline's implicit block is still open - opened at Execute by
   * {@link #beginImplicitTransactionBlock}, normally ended by a Sync - and then it runs inside that block. Leaving the
   * block open after acknowledging the 'Q' let a later failure in the same pipeline make the Sync roll back a write
   * the client had already been told was complete. PostgreSQL commits the pipeline's pending writes together with
   * the 'Q''s own; the rest of the pipeline runs in a fresh block its next write opens. Inside an explicit block
   * the 'Q' just joins it, and nothing is committed before the client's COMMIT.
   * <p>
   * A no-op for the ordinary autocommit 'Q', which leaves no transaction behind: its statement-level implicit
   * transaction has already committed itself.
   */
  private void commitSimpleQueryTransaction() {
    // A statement of a multi-statement message that more statements follow leaves the message's implicit block open for
    // them: the last one commits it, an error in any of them discards it, SETs included (issue #11483)
    if (!explicitTransactionStarted && !simpleQueryBlockContinues) {
      if (database.isTransactionActive())
        database.commit();
      // A SET outside an explicit block is a transaction of its own too, and a SET LOCAL there ends with it (#8242)
      sessionSettings.commit();
    }
  }

  /**
   * The failure half of {@link #commitSimpleQueryTransaction()} (issue #8214): PostgreSQL aborts the transaction a
   * failed simple query ran in, so outside an explicit block the pending writes of an open pipeline the 'Q' was
   * interleaved into are discarded with it, instead of being left for the pipeline's Sync to commit. The simple
   * query protocol does not enter skip-until-Sync, so the rest of the pipeline still runs. Inside an explicit block
   * the block is aborted instead, and only the client's COMMIT/ROLLBACK/END ends it.
   */
  private void abortSimpleQueryTransaction() {
    setErrorInTx();
    if (!explicitTransactionStarted) {
      rollbackActiveTransaction();
      sessionSettings.rollback();
    }
  }

  /**
   * Answers a failed simple query: the ErrorResponse for the failure FIRST, and only then the abort of the transaction
   * it ran in, the order of PostgreSQL's {@code PostgresMain} ({@code EmitErrorReport()} before
   * {@code AbortCurrentTransaction()}). Aborting first meant a rollback that threw skipped the ErrorResponse, and the
   * client saw its query end with a bare ReadyForQuery while the cause went to the server log only (issue #8264).
   */
  private void failSimpleQuery(final String message, final String sqlState) {
    writeError(ERROR_SEVERITY.ERROR, message, sqlState);
    abortOrCloseConnection(this::abortSimpleQueryTransaction);
  }

  /**
   * Runs the abort that follows an error, and closes the connection when that abort itself fails: a transaction that
   * could not be rolled back is in an unknown state, and running the client's next statement inside it could commit
   * the writes it was just told had failed. The client receives a FATAL ErrorResponse and nothing after it, the way
   * PostgreSQL ends a backend whose abort failed (issue #8264). The connection's own close then retries the rollback.
   *
   * @return false when the abort failed and the connection is closing
   */
  private boolean abortOrCloseConnection(final Runnable abort) {
    try {
      abort.run();
      return true;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "PSQL: cannot roll back the transaction after an error, closing the connection", e);
      writeError(ERROR_SEVERITY.FATAL,
          clientMessage("Cannot roll back the transaction after an error, closing the connection: " + e.getMessage(), e), "XX000");
      fatalErrorSent = true;
      shutdown = true;
      return false;
    }
  }

  /**
   * Rolls back the transaction the connection holds, if any. Every rollback of this class but the connection's final
   * one goes through here.
   */
  private void rollbackActiveTransaction() {
    if (database.isTransactionActive()) {
      final Runnable testHook = TEST_ROLLBACK_HOOK;
      if (testHook != null)
        testHook.run();
      database.rollback();
    }
  }

  /**
   * Records an ErrorResponse raised while handling an extended-protocol message: the session enters
   * {@link #skipUntilSync} whatever the transaction state is, and additionally aborts the transaction block when
   * one is open. Every Parse/Bind/Describe/Execute/Close failure goes through here rather than through
   * {@link #setErrorInTx()} alone; the simple query protocol ('Q') keeps the latter, since it ends each statement
   * with its own ReadyForQuery and never forms a multi-statement block for a Sync to discard.
   */
  private void setExtendedProtocolError() {
    skipUntilSync = true;
    setErrorInTx();
  }

  /**
   * Opens the implicit transaction block a run of extended-protocol messages terminated by one Sync forms, when the
   * client has not opened an explicit one. PostgreSQL rolls that whole block back when any statement in it fails, so
   * the block has to be a real transaction: without it every write statement opened and committed its own
   * statement-level implicit transaction ({@code Statement.beginImplicitTransaction}, issue #7096), which made a
   * failed pipeline - a JDBC {@code executeBatch()}, a psycopg3 pipeline - leave the statements that ran before the
   * failure behind (issue #7775). An already-active transaction is joined rather than nested, which is what makes the
   * statement-level one stand down; {@link #syncCommand()} then commits or discards the block as a whole.
   * <p>
   * Only a portal that can WRITE opens one. A read has nothing to roll back, and the extended protocol is where the
   * overwhelming majority of SELECT traffic arrives: opening a transaction around each one would charge every JDBC
   * read the allocation of a transaction's page maps and the database read lock for no gain. A read that follows a
   * write in the same pipeline still sees it - the block is already open by then, and this joins it rather than
   * deciding again. The proof that a portal cannot write comes from the parsed statement ({@code isIdempotent()},
   * which is how the engine itself classifies a statement) or from the portal being one of the kinds that execute
   * nothing at all; anything unproven - another language, a statement this server did not parse - opens one.
   * <p>
   * An EXPLICIT block opened over this protocol needs the same treatment, which is why the guard asks the database
   * and not {@code explicitTransactionStarted}: {@code parseCommand()}'s BEGIN branch only raises that flag - unlike
   * {@code queryCommand()}'s, which calls {@code database.begin()} beside it - so a client that sends BEGIN through
   * Parse/Bind/Execute (pgx in extended mode, any pipelining client) had no engine transaction at all. Every write
   * in the "block" committed itself statement by statement and the client's ROLLBACK then found nothing to roll back
   * and silently kept them, while ReadyForQuery reported 'T' throughout. Executing the BEGIN portal opens the
   * transaction here instead, which is the moment PostgreSQL starts the block on too - at Execute, not at Parse.
   * A transaction-control portal never reaches this method at all: {@link #applyTransactionControl(PostgresPortal)}
   * has already done whatever it needs, BEGIN's own {@code database.begin()} included, and says so by returning true.
   * Left to this method, COMMIT and ROLLBACK would open an empty transaction of their own - nothing is active by the
   * time they run - and hand it to Sync to commit, the very cost the isIdempotent() gate above removes from reads.
   * <p>
   * {@code executed} is the same exemption reached from the other side: several Parse branches compute the whole
   * answer there and mark the portal done - a catalog query whose filters are not bound parameters, SHOW and the
   * system queries through {@code createResultSet}, the aborted-block recovery portal - and none of them sets any of
   * the flags above or leaves a {@code sqlStatement} for the idempotency check to read. Their Execute runs nothing,
   * so a transaction opened for them would only be an empty one for Sync to commit, and connection setup issues
   * several of them per connection. It is also what makes a second Execute of an already-materialized portal (a
   * Describe that ran the query, a resumed cursor) not open a second transaction.
   *
   * @param describedPortalName the name of the portal when a Describe runs it, so that its own Execute is still to come; null at
   *                            the Execute
   */
  private void beginImplicitTransactionBlock(final PostgresPortal portal, final String describedPortalName) {
    if (portal.ignoreExecution || portal.catalogQuery || portal.executed)
      return;
    if (portal.sqlStatement != null && portal.sqlStatement.isIdempotent())
      return;
    if (!database.isTransactionActive()) {
      database.begin();
      // Opened by this server, not by a client BEGIN: an implicit transaction, where CALL { ... } IN TRANSACTIONS runs
      // (issue #11588). A BEGIN that joins it later declares it the client's, which ends that
      ((DatabaseInternal) database).getTransaction().setImplicit(true);
    } else
      endImplicitOnceItHoldsEarlierWrites();
    keepTheBlocksWritesOnThisReplica(describedPortalName);
  }

  /**
   * Declares the implicit block a write is about to run in one block on an HA replica (issue #13760), so that the write runs in it
   * there and commits through Raft at Sync with the rest of the block, instead of being forwarded to the leader, where it committed as
   * a request of its own that the rollback of a failed block could not undo: a JDBC batch whose last statement failed kept the writes
   * before it on a follower, and nothing on the leader. DDL is still forwarded, as inside a client's BEGIN.
   * <p>
   * The one write left to the forward is the block's only one: nothing was written into the block before it, and the client has
   * already sent the Sync that ends the block with nothing but this portal's own Execute in front of it, so no later statement can
   * fail the block. That is a single autocommit statement, the bulk of a follower's write traffic, which keeps being executed by the
   * leader as before. When the messages that follow have not all arrived yet the block is declared all the same, which only costs the
   * statement the forward. Decided again for every write of the block, and only on a replica. A transaction the client opened is one
   * block already.
   */
  private void keepTheBlocksWritesOnThisReplica(final String describedPortalName) {
    if (!isHAFollower())
      return;
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    if (tx.isClientManaged())
      return;
    tx.setEndedAsOneBlock(!tx.hasChangedNothing() || !onlyTheSyncFollows(describedPortalName));
  }

  /**
   * True when the messages the client sent after the current one are already received and are a Sync, preceded at most by the
   * Execute of {@code describedPortalName} when a Describe is running that portal. Never blocks and consumes nothing: it reads only
   * bytes the socket already holds, and puts them back. A message not received yet, one larger than the look-ahead, or anything else
   * in front of the Sync answers false.
   */
  private boolean onlyTheSyncFollows(final String describedPortalName) {
    if (reuseLastByte)
      // A byte of the next message already read: never the case between two messages today, and false is always safe
      return false;
    final InputStream in = channel.inStream;
    if (in == null || !in.markSupported())
      return false;
    in.mark(SYNC_LOOK_AHEAD_BYTES);
    try {
      boolean executeExpected = describedPortalName != null;
      int budget = SYNC_LOOK_AHEAD_BYTES;
      while (true) {
        if (budget < 5 || in.available() < 5)
          return false;
        final int type = in.read();
        final int length = (in.read() << 24) | (in.read() << 16) | (in.read() << 8) | in.read();
        budget -= 5;
        if (type == 'S')
          return length == 4;
        if (type != 'E' || !executeExpected || length < 4 || length - 4 > budget || in.available() < length - 4)
          return false;
        // Execute: the portal name (a C string) and the row limit
        final byte[] payload = in.readNBytes(length - 4);
        budget -= payload.length;
        final byte[] expected = describedPortalName.getBytes(DatabaseFactory.getDefaultCharset());
        if (payload.length != expected.length + 5 || payload[expected.length] != 0
            || !Arrays.equals(payload, 0, expected.length, expected, 0, expected.length))
          return false;
        executeExpected = false;
      }
    } catch (final IOException e) {
      // The connection is broken: the next read fails the same way, where it is handled
      return false;
    } finally {
      try {
        in.reset();
      } catch (final IOException e) {
        // Within the mark limit by construction
        LogManager.instance().log(this, Level.SEVERE, "PSQL: cannot reset the look-ahead of the input stream", e);
      }
    }
  }

  /**
   * Stops treating the implicit block a statement is about to join as that statement's own transaction once an earlier
   * statement of the block wrote into it (issue #13222). {@code CALL { ... } IN TRANSACTIONS} commits what its statement wrote
   * before its first batch (#13172), and in a block shared by several statements that commit took the earlier statements'
   * writes with it: a later failure in the same pipeline, which PostgreSQL rolls the whole block back for, could no longer
   * undo them. Such a block is no longer implicit, so the statement is refused before anything runs, as inside a client's
   * transaction (#11588). A block nothing has written into yet stays implicit: a lone CALL, or one following statements that
   * wrote nothing - a read, an UPDATE matching no row, an earlier CALL whose batches committed on their own - keeps running.
   * The block's own commit at Sync, or at the end of a simple query, is unchanged. Released with the transaction.
   */
  private void endImplicitOnceItHoldsEarlierWrites() {
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    if (tx.isImplicit() && !tx.hasChangedNothing())
      tx.setImplicit(false);
  }

  /**
   * Discards whatever transaction this connection still holds when its loop ends: a client that disconnects between
   * an Execute and its Sync - or inside an explicit BEGIN it never ends - would otherwise leave the transaction's
   * buffered pages and locks behind on a thread that is about to die. Runs on the executor's own thread, where the
   * transaction lives; {@link #close()} cannot do it, since the cancel-request path calls that from another
   * connection's thread.
   */
  private void rollbackPendingTransaction() {
    try {
      if (database != null && database.isTransactionActive())
        database.rollback();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "PSQL: error on discarding the transaction of a closing connection", e);
    }
  }

  /**
   * Applies the transaction-control statement a portal carries, at Execute, which is where PostgreSQL applies one -
   * {@code parseCommand()} only recognizes the keyword and records it, so that a statement merely prepared and never
   * run cannot move the session's transaction state. A no-op for every other portal.
   * <p>
   * COMMIT commits here rather than leaving the transaction for the next Sync to persist: the CommandComplete this
   * Execute is about to write tells the client the commit succeeded, and until the data is actually committed that
   * acknowledgement can still be taken back - by {@link #rollbackPendingTransaction()} if the client disconnects
   * before its Sync, or by {@link #syncCommand()} if a later message in the same pipeline fails, which is a plain
   * loss of acknowledged data. It is the same two lines queryCommand() runs for a COMMIT on the simple query
   * protocol, so both protocols now persist an explicit block at exactly the same point.
   * <p>
   * COMMIT and ROLLBACK act on whatever transaction the connection holds, asking the database rather than
   * {@code explicitTransactionStarted} (issue #8028). That flag is raised only by a BEGIN, and since issue
   * #7775 a pipeline sent without one runs inside the implicit block {@link #beginImplicitTransactionBlock}
   * opens, where it is false: guarding on it made both arms answer the client and do nothing, so a ROLLBACK
   * left the block for the next Sync to COMMIT - the writes the client was told were discarded were kept -
   * and a COMMIT left it for the same Sync to discard if anything later in the pipeline failed, which is the
   * loss of acknowledged data described above. PostgreSQL ends an implicit block on either keyword
   * ({@code EndTransactionBlock}/{@code UserAbortTransactionBlock} on {@code TBLOCK_IMPLICIT_INPROGRESS}); a
   * write that follows in the same pipeline opens a fresh block at its own Execute.
   * <p>
   * {@link #endTransactionBlockState()} rather than clearing {@code explicitTransactionStarted} alone, so
   * there is one rule for ending a block on both protocols. The other two flags it clears are already false
   * here: {@code executeCommand()} is the only caller and returns on {@code skipUntilSync} before reaching
   * this method, and handles {@code errorInTransaction} before reaching it - an aborted block's own
   * COMMIT/ROLLBACK is run by {@code executeCommand()}'s aborted branch (issue #8029); every other portal is answered
   * with {@link #refuseInAbortedTransaction()}.
   * <p>
   * The marker is cleared once applied. Portals outlive their Execute on purpose (a limit-hit Execute suspends and
   * the client fetches the rest through the same portal, issue #6458), so without this a second Execute of a
   * retained ROLLBACK portal would roll back whatever transaction had been opened since.
   *
   * @return true when the portal carried a transaction-control statement, so the caller knows not to open an
   * implicit block for it - the marker is gone by then and cannot be asked again.
   */
  private boolean applyTransactionControl(final PostgresPortal portal) {
    if (portal.transactionControl == null)
      return false;

    applyTransactionControl(portal.transactionControl, portal.isolationLevel);
    portal.transactionControl = null;
    return true;
  }

  /**
   * Moves the block state and the engine transaction for a transaction-control statement, the one implementation both
   * protocols share. It acts on whatever transaction the connection holds, not only one an explicit BEGIN opened
   * (issue #8028): a 'Q' or a portal can arrive while the implicit block of an extended-protocol pipeline is still
   * open, and leaving that block for the Sync to decide contradicted the tag the client had just been sent. A BEGIN
   * that finds a transaction already open - a second BEGIN, or such an implicit block - joins it instead of stacking a
   * nested one under it, which is what PostgreSQL does too (with a warning), and so ignores the isolation level asked
   * for.
   *
   * @param isolationLevel the level a {@code BEGIN ISOLATION <level>} asked for (issue #8273), or null for the default
   */
  private void applyTransactionControl(final PostgresPortal.TransactionControl transactionControl,
      final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel) {
    switch (transactionControl) {
    case BEGIN -> {
      explicitTransactionStarted = true;
      if (!database.isTransactionActive()) {
        if (isolationLevel != null)
          database.begin(isolationLevel);
        else
          database.begin();
      }
      // The client ends this transaction with its own COMMIT/ROLLBACK: an HA replica runs its writes in it (issue #10040)
      ((DatabaseInternal) database).getTransaction().setClientManaged(true);
    }
    case COMMIT -> {
      try {
        if (database.isTransactionActive())
          database.commit();
        sessionSettings.commit();
      } catch (final RuntimeException e) {
        // A COMMIT that fails still ends the block, as in PostgreSQL, where it leaves the session idle rather than
        // aborted: the transaction is discarded and the error is reported by the caller. Left in place, the block
        // turned aborted and refused every statement until the client sent a ROLLBACK for a transaction it had
        // already been told was over (issue #8264).
        try {
          rollbackActiveTransaction();
        } catch (final RuntimeException rollbackException) {
          e.addSuppressed(rollbackException);
        }
        sessionSettings.rollback();
        endTransactionBlockState();
        throw e;
      }
      endTransactionBlockState();
    }
    case ROLLBACK -> {
      rollbackActiveTransaction();
      sessionSettings.rollback();
      endTransactionBlockState();
    }
    }
  }

  /**
   * The transaction-control statement the SQL grammar parsed, or null (issue #8273). The protocol's own matcher
   * ({@link PostgresTransactionStatement}) recognizes the PostgreSQL spellings the grammar rejects -
   * {@code BEGIN TRANSACTION}, {@code END}, {@code ... WORK}, {@code START TRANSACTION}, {@code ABORT} - while this recognizes every spelling the grammar
   * ACCEPTS, which the matchers cannot enumerate: a leading or trailing comment (sqlcommenter, OpenTelemetry and
   * pooler routing hints append one to every statement), a doubled {@code ;}, {@code BEGIN ISOLATION <level>},
   * {@code COMMIT RETRY <n>}. Together they leave no transaction-control text for the engine to execute behind the
   * protocol's block state.
   * <p>
   * {@code COMMIT RETRY}'s retry and ELSE clause apply to a SQL script only, where there is a block to run again; a
   * standalone COMMIT has nothing to retry, and {@code CommitStatement} ignores them outside a script too.
   */
  private static PostgresPortal.TransactionControl transactionControlOf(final Statement statement) {
    if (statement instanceof BeginStatement)
      return PostgresPortal.TransactionControl.BEGIN;
    if (statement instanceof CommitStatement)
      return PostgresPortal.TransactionControl.COMMIT;
    if (statement instanceof RollbackStatement)
      return PostgresPortal.TransactionControl.ROLLBACK;
    return null;
  }

  /**
   * The isolation level of a {@code BEGIN ISOLATION <level>}, or null for every other statement. Resolved when the
   * statement is recognized, so an unknown level is refused there and never half-applies a BEGIN.
   */
  private static Database.TRANSACTION_ISOLATION_LEVEL isolationOf(final Statement statement) {
    if (statement instanceof BeginStatement begin && begin.isolation != null) {
      final String level = begin.isolation.getStringValue();
      try {
        return Database.TRANSACTION_ISOLATION_LEVEL.valueOf(level.toUpperCase(Locale.ENGLISH));
      } catch (final IllegalArgumentException e) {
        throw new CommandExecutionException(
            "Unknown transaction isolation level '" + level + "', supported: " + Arrays.toString(Database.TRANSACTION_ISOLATION_LEVEL.values()));
      }
    }
    return null;
  }

  /**
   * The transaction-control statement a simple query's text parses as, for the aborted-block branch, which answers
   * before the ordinary dispatch parses anything: a {@code COMMIT; -- done} there must end the block like a bare
   * COMMIT does, or the connection is wedged, every way out refused with 25P02 (issue #8273). Only reached for text
   * the exact matchers did not recognize, so the parse costs nothing on the ordinary path.
   */
  private PostgresPortal.TransactionControl parsedTransactionControl(final String queryText) {
    final Query query;
    try {
      query = getLanguageAndQuery(queryText);
    } catch (final PostgresQueryLanguages.Refusal refusal) {
      // Not a transaction-end statement: refused with 25P02 like any other statement of the aborted block
      return null;
    }
    return "sql".equalsIgnoreCase(query.language) ? transactionControlOf(parseStatement(query.query)) : null;
  }

  /**
   * The extended-protocol counterpart of {@link #parsedTransactionControl(String)}, for a Parse that arrives while the
   * block is aborted.
   */
  private PostgresPortal.TransactionControl parsedTransactionControl(final PostgresPortal portal) {
    return "sql".equalsIgnoreCase(portal.language) ? transactionControlOf(parseStatement(portal.query)) : null;
  }

  /**
   * True for COMMIT and ROLLBACK, the two transaction-control statements that end a block.
   */
  private static boolean endsTransactionBlock(final PostgresPortal.TransactionControl transactionControl) {
    return transactionControl == PostgresPortal.TransactionControl.COMMIT || transactionControl == PostgresPortal.TransactionControl.ROLLBACK;
  }

  /**
   * True for a prepared statement or portal that ends a transaction block - the only statement class PostgreSQL
   * still accepts while the block is aborted ({@code IsTransactionExitStmt}). BEGIN carries a marker too but is not
   * one: PostgreSQL refuses it with {@code 25P02} like any other statement there.
   */
  private static boolean endsTransactionBlock(final PostgresPortal portal) {
    return portal != null && endsTransactionBlock(portal.transactionControl);
  }

  /**
   * Refuses an extended-protocol message that arrived while the transaction block is aborted, the way PostgreSQL
   * refuses every command in that state: SQLSTATE {@code 25P02}, and the session enters skip-until-Sync so the rest
   * of the pipeline behind this message is discarded rather than refused one ErrorResponse at a time.
   */
  private void refuseInAbortedTransaction() {
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.ERROR, ABORTED_TRANSACTION_MESSAGE, "25P02");
  }

  /**
   * Refuses the Parse of a statement that does not end the aborted block. Answered, not swallowed (issue #16029): the unnamed statement
   * is dropped first, as {@code exec_parse_message()} does, or the Bind that follows would run the one parsed before it, such as the
   * COMMIT a client prepared in this block and never executed. A named one that is live keeps its text.
   */
  private void refuseParseInAbortedTransaction(final String statementName) {
    if (statementName.isEmpty())
      dropPreparedStatement(statementName);
    refuseInAbortedTransaction();
  }

  /**
   * Clears every trace of a failure, called on the one event that ends a transaction block: the client's own
   * COMMIT/ROLLBACK/END. {@link #skipUntilSync} goes with the rest - the block those discarded messages belonged
   * to is over, so the statements the client sends next belong to a new one.
   */
  private void endTransactionBlockState() {
    explicitTransactionStarted = false;
    errorInTransaction = false;
    skipUntilSync = false;
    dropPortals();
  }

  /**
   * Drops every bound portal, called when the transaction block they were bound in ends (issue #8212). PostgreSQL
   * portals are transaction-scoped: a non-holdable portal is dropped at the end of its transaction - at Sync for the
   * implicit block of an autocommit pipeline, at COMMIT/ROLLBACK/END for an explicit block, which is also the only
   * way out of an aborted one. Keeping them any longer let an Execute in a later round trip run a portal PostgreSQL
   * would have answered with {@code 34000}, and kept the materialized result of a suspended portal the client
   * abandoned in memory until the connection closed. Prepared statements are session-scoped and are not touched.
   */
  private void dropPortals() {
    if (!portals.isEmpty()) {
      for (final PostgresPortal portal : portals.values())
        releasePortal(portal);
      portals.clear();
    }
  }

  /** The portal is gone: closes its live cursor and gives back the heap it was charged. */
  private static void releasePortal(final PostgresPortal portal) {
    if (portal == null)
      return;
    final boolean withRows = portal.resume();
    if (withRows)
      closePortalCursor(portal);
    portal.releaseHeap(withRows);
  }

  /**
   * Closes the live cursor of a portal, if it has one, and ends the statement it runs (issue #6659). Never throws: it runs
   * on every way out of a portal - the end of its rows, a Close, a Bind of its name, the end of its transaction block, of
   * the connection - and a cursor that fails to close must neither keep the others open nor skip what follows it (the
   * rollback of a dropped connection, the ReadyForQuery a Sync owes). Runs on another thread for a portal that is suspended.
   */
  static void closePortalCursor(final PostgresPortal portal) {
    if (portal == null || portal.cursorStatement == null)
      return;
    final ResultSet cursor = portal.cursor;
    final RunningQuery statement = portal.cursorStatement;
    portal.cursor = null;
    portal.cursorStatement = null;
    try {
      if (cursor != null)
        cursor.close();
    } catch (final RuntimeException e) {
      LogManager.instance().log(PostgresNetworkExecutor.class, Level.WARNING, "PSQL: error on closing the cursor of statement '%s'", e,
          portal.query);
    } finally {
      statement.close();
    }
  }

  /**
   * The columns a portal's rows can be sent under before any of them is read, or null when only its rows can name them
   * (issue #6659): a portal answered from its columns is served from a live cursor, every other one is read whole first.
   *
   * @param describing true for a {@code Describe('P')}, which announces the columns it answers with: only the schema can
   *                   name them then ({@link #declaredProjectionColumns}). An Execute announces nothing, and a portal of a
   *                   statement whose layout a Describe was promised for (issue #6725, #9009) has its rows encoded under
   *                   that layout whichever rows they are, so the layout fixes them too.
   */
  private Map<String, PostgresType> fixedColumnsOf(final PostgresPortal portal, final boolean describing) {
    if (portal.catalogQuery || portal.showName != null || portal.copyStatement != null || portal.promisedNoData()
        || !(portal.sqlStatement instanceof SelectStatement || portal.sqlStatement instanceof MatchStatement))
      return null;
    if (!describing && portal.columnsDescribed && portal.columns != null && !portal.columns.isEmpty())
      return portal.columns;
    return portal.sqlStatement instanceof SelectStatement select ? declaredProjectionColumns(select, resolveQueryTargetType(portal)) : null;
  }

  /**
   * The columns of a SELECT that projects nothing but properties its FROM type declares, named and typed from the schema
   * alone (issue #6659). A record holds a declared property under its declared type, so these are the columns its rows
   * would produce - {@link PostgresType#getTypeFromArcade} agrees with {@link PostgresType#getTypeForValue} by design -
   * and they are known before the first row is read. Null for every other projection - a wildcard, an expression, an
   * undeclared property, an UNWIND, a target that is not a type, a type whose values do not decide one Postgres type -
   * and for a type the user may not read, whose schema a listing would not show them either: such a statement is run
   * and read whole first, and refused the way it always was.
   */
  private Map<String, PostgresType> declaredProjectionColumns(final SelectStatement select, final DocumentType targetType) {
    final Projection projection = select.getProjection();
    if (targetType == null || select.getUnwind() != null || projection == null || projection.isExpand() || projection.getItems() == null
        || projection.getItems().isEmpty()
        || !SecurityHelper.canAccessType((DatabaseInternal) database, targetType, SecurityDatabaseUser.ACCESS.READ_RECORD))
      return null;

    final Map<String, PostgresType> columns = new LinkedHashMap<>();
    for (final ProjectionItem item : projection.getItems()) {
      final Expression expression = item.getExpression();
      if (item.isAll() || item.exclude || expression == null || !expression.isBaseIdentifier())
        return null;
      final String alias = item.getProjectionAliasAsString();
      final Property property = alias != null ? targetType.getPolymorphicPropertyIfExists(expression.getDefaultAlias().getStringValue()) : null;
      if (property == null || !hasRowIndependentColumnType(property)
          || columns.put(alias, PostgresType.getTypeFromArcade(property.getType(), property.getOfType())) != null)
        return null;
    }
    return columns;
  }

  /**
   * True for a declared type whose values all travel under the one Postgres type the schema names for it. Not for a LIST
   * without a scalar element type, which is typed by the elements each list holds, nor for a LINK or an EMBEDDED, whose
   * value is a RID or a record depending on how it was loaded.
   */
  private static boolean hasRowIndependentColumnType(final Property property) {
    return switch (property.getType()) {
      case BOOLEAN, BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL, STRING, DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS,
           DATETIME_NANOS, BINARY, MAP -> true;
      case LIST -> {
        final Type elementType = property.getOfType() != null ? Type.getTypeByName(property.getOfType()) : null;
        yield elementType != null && switch (elementType) {
          case BOOLEAN, BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL, STRING, BINARY -> true;
          default -> false;
        };
      }
      default -> false;
    };
  }

  /**
   * Runs a portal's statement as a live cursor whose rows are sent under {@code columns} (issue #6659). The statement is
   * listed from now until the cursor is closed (issue #9689) and is bound to this thread only while its work runs - here
   * and in each Execute that pulls from it - so a cancel or a termination stops it there, while between two fetches the
   * thread serves the connection's other statements without carrying it. The caller holds the admission slot.
   */
  private void openPortalCursor(final PostgresPortal portal, final Map<String, PostgresType> columns) {
    final RunningQuery statement = server.getRunningQueries()
        .open(database != null ? database.getName() : databaseName, userName, "postgres", null, null,
            RunningQuery.Client.of(String.valueOf(processId), clientSocketAddress()));
    statement.setStatement(portal.language, portal.query);
    final RunningQuery previous = runningStatement;
    boolean opened = false;
    try (final RunningQuery.Binding ignored = statement.bind()) {
      runningStatement = statement;
      portal.cursor = runPortalQuery(portal);
      opened = true;
    } finally {
      runningStatement = previous;
      if (!opened)
        statement.close();
    }
    portal.cursorStatement = statement;
    portal.columns = columns;
    portal.streamed = true;
    portal.executed = true;
  }

  /**
   * Answers an Execute of a portal served from its live cursor (issue #6659): writes the next {@code limit} rows, or every
   * row left for 0, as they are pulled, then PortalSuspended while rows remain, or CommandComplete once the cursor is
   * drained - tagged with the rows of every Execute of the portal, as PostgreSQL tags it - which closes it. No row is held
   * meanwhile, so {@link GlobalConfiguration#POSTGRES_QUERY_MAX_ROWS} does not apply: it bounds the results that have to
   * be read whole before their columns can be announced, and this one is not.
   * <p>
   * Each fetch is admitted on its own (issue #9518) and runs as the cursor's statement (issue #9689): a cursor the client
   * leaves idle holds no admission slot, and a cancel reaches a fetch as it reaches any statement. A large fetch is admitted again
   * for each batch of rows, and writes each batch without a slot ({@link RowStream}). The command timeout is
   * the statement's own, taken once when it starts, as {@code arcadedb.command.timeout} documents: it keeps running while
   * the client waits between two fetches, where PostgreSQL's {@code statement_timeout} restarts with each Execute.
   */
  private void executeFromCursor(final PostgresPortal portal, final int limit, final QueryProfile profile) throws IOException {
    final ResultSet cursor = portal.cursor;
    if (cursor == null) {
      // Drained by an earlier Execute: no row is sent twice, exactly as for a drained materialized portal
      writeCommandComplete(portal.sqlStatement, portal.query, 0);
      return;
    }

    final long serStart = System.nanoTime();
    final RunningQuery statement = portal.cursorStatement;
    final RunningQuery previous = runningStatement;
    int sent = 0;
    boolean more;
    Binary batch = new Binary();
    try (final QueryAdmissionGate.Ticket admission = QueryAdmissionGate.getInstance().admit();
        final RunningQuery.Binding ignoredBinding = statement.bind();
        final RowStream stream = new RowStream(admission, statement, "the fetch");
        final PostgresRowHeap rowHeap = new PostgresRowHeap(heap)) {
      runningStatement = statement;
      Binary bufferValues = new Binary();
      try {
        // Asked with the slot still held, as it may read on
        more = cursor.hasNext();
        while (more && (limit <= 0 || sent < limit)) {
          // The engine checks a termination where it does work, and a cursor past a blocking step (an ORDER BY sorts on the
          // first fetch) only hands out rows it already holds: checked here too, so a cancel or a termination - one that
          // came while the client was between two fetches included - stops the rows as well as the work
          statement.checkNotTerminated("the fetch");
          final Result row = cursor.next();
          if (row != null) {
            appendDataRow(row, portal.columns, portal.resultFormats, batch, bufferValues, rowHeap);
            bufferValues = reusableBuffer(bufferValues);
            ++sent;
          }
          more = cursor.hasNext();
          // The last batch is written below
          if (batch.position() >= COPY_FLUSH_THRESHOLD && more && (limit <= 0 || sent < limit)) {
            stream.write(batch, false, true);
            batch = reusableBuffer(batch);
          }
          rowHeap.endRow();
        }
      } catch (final RuntimeException e) {
        // The rows read before the failure stand, and the ErrorResponse follows them
        if (!statement.isTerminated())
          stream.write(batch, false, false);
        throw e;
      }
      stream.write(batch, false, false);
    } catch (final RuntimeException | IOException e) {
      // The portal has nothing more to give
      closePortalCursor(portal);
      throw e;
    } finally {
      runningStatement = previous;
    }

    portal.cursorRows += sent;
    if (more)
      portalSuspendedResponse();
    else {
      closePortalCursor(portal);
      writeCommandComplete(portal.sqlStatement, portal.query, portal.cursorRows);
    }
    profile.addSerializationNanos(System.nanoTime() - serStart);
  }

  /**
   * Refuses a Parse naming a prepared statement that already exists with PostgreSQL's {@code 42P05} (issue #11034) and answers
   * true, or answers false when the name is free. Only a named statement must be closed before it is redefined: the unnamed one is
   * replaced by every Parse that names it.
   */
  private boolean refuseLiveNamedStatement(final String name) {
    if (name.isEmpty() || !preparedStatements.containsKey(name))
      return false;
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.ERROR, "prepared statement \"" + name + "\" already exists", "42P05");
    return true;
  }

  /**
   * The Bind-side twin of {@link #refuseLiveNamedStatement(String)}: a Bind naming a portal that already exists is refused with
   * {@code 42P03}, as {@code CreatePortal()} refuses it, and the portal is left as it was. Only the unnamed portal is replaced.
   */
  private boolean refuseLiveNamedPortal(final String name) {
    if (name.isEmpty() || !portals.containsKey(name))
      return false;
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.ERROR, "cursor \"" + name + "\" already exists", "42P03");
    return true;
  }

  /**
   * Refuses a Bind or Describe('S') naming a prepared statement that does not exist, with PostgreSQL's own
   * message and SQLSTATE {@code 26000} (issue #8211).
   */
  private void refuseMissingPreparedStatement(final String name) {
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.ERROR,
        name.isEmpty() ? "unnamed prepared statement does not exist" : "prepared statement \"" + name + "\" does not exist",
        "26000");
  }

  /**
   * Refuses an Execute or Describe('P') naming a portal that does not exist, with PostgreSQL's own message and
   * SQLSTATE {@code 34000} (issue #8211).
   */
  private void refuseMissingPortal(final String name) {
    setExtendedProtocolError();
    writeError(ERROR_SEVERITY.ERROR, "portal \"" + name + "\" does not exist", "34000");
  }

  private record Query(String language, String query) {
  }

}
