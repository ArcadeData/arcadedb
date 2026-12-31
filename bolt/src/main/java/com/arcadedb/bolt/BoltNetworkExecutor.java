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
package com.arcadedb.bolt;

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.bolt.message.BeginMessage;
import com.arcadedb.bolt.message.BoltMessage;
import com.arcadedb.bolt.message.DiscardMessage;
import com.arcadedb.bolt.message.FailureMessage;
import com.arcadedb.bolt.message.HelloMessage;
import com.arcadedb.bolt.message.IgnoredMessage;
import com.arcadedb.bolt.message.LogonMessage;
import com.arcadedb.bolt.message.PullMessage;
import com.arcadedb.bolt.message.RecordMessage;
import com.arcadedb.bolt.message.RouteMessage;
import com.arcadedb.bolt.message.RunMessage;
import com.arcadedb.bolt.message.SuccessMessage;
import com.arcadedb.bolt.packstream.PackStreamReader;
import com.arcadedb.bolt.packstream.PackStreamWriter;
import com.arcadedb.bolt.structure.BoltStructureMapper;
import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.Index;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ConstraintDropFailedException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.EquivalentIndexException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.exception.IndexDropFailedException;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.ProcedureCallFailedException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.opencypher.ast.ConditionalStatement;
import com.arcadedb.query.opencypher.ast.CypherDDLStatement;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.procedures.dbms.DbmsComponents;
import com.arcadedb.query.opencypher.query.CypherRoutineCommands;
import com.arcadedb.query.opencypher.query.CypherSchemaCommands;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.ExecutionStep;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.StandaloneTransactionControl;
import com.arcadedb.server.network.PreAuthConnectionGate;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.RetryBackoff;

import java.util.Locale;
import javax.net.ssl.SSLSocket;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.lang.reflect.Array;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

import static com.arcadedb.query.opencypher.executor.steps.FinalProjectionStep.PROJECTION_NAME_METADATA;

/**
 * Handles a single BOLT protocol connection.
 * Implements the BOLT server state machine and processes client messages.
 */
public class BoltNetworkExecutor extends Thread {
  // BOLT magic bytes
  private static final byte[] BOLT_MAGIC = { 0x60, 0x60, (byte) 0xB0, 0x17 };

  // Supported protocol versions (in order of preference). Package-private so the negotiation unit
  // test asserts against the real advertised set rather than a drifting copy.
  // Encoding: [unused(8)][range(8)][minor(8)][major(8)] — major = value & 0xFF, minor = (value >> 8) & 0xFF
  static final int[] SUPPORTED_VERSIONS = {
      0x00000405, 0x00000305, 0x00000205, 0x00000105, 0x00000005, // v5.4, v5.3, v5.2, v5.1, v5.0
      0x00000404, 0x00000304, 0x00000204, 0x00000104, 0x00000004, // v4.4, v4.3, v4.2, v4.1, v4.0
      0x00000003                                                  // v3.0
  };

  // Server states
  private enum State {
    DISCONNECTED,
    NEGOTIATION,
    AUTHENTICATION,
    READY,
    STREAMING,
    TX_READY,
    TX_STREAMING,
    FAILED,
    INTERRUPTED
  }

  private final ArcadeDBServer      server;
  // The readiness gates ROUTE reads (issue #12551), built on the first ROUTE of this connection. Connection thread only.
  private ServerControlPlane        controlPlane;
  private volatile Socket           socket; // Reassigned to the SSLSocket once TLS negotiation completes
  private final BoltSslHelper       sslHelper;
  /**
   * The listener's permit for a connection that has not authenticated yet, handed back the moment it does -
   * or when it goes away without ever doing so (issue #6412).
   */
  private final PreAuthConnectionGate.Ticket preAuthTicket;
  private       BoltChunkedInput    input;
  // The WebSocket framing under input, when the client upgraded: its frame limit follows the one of input
  private       BoltWebSocketInputStream webSocketInput;
  private       BoltChunkedOutput   output;
  private final boolean             debug;
  private final BoltNetworkListener listener; // For notifying when connection closes

  private State              state = State.DISCONNECTED;
  private int                protocolVersion;
  private ServerSecurityUser user;
  private Database           database;
  private String             databaseName;
  // The database HELLO named, if any: what a RUN or BEGIN that names none resolves to (issue #11381)
  private String             helloDatabaseName;

  // Transaction state
  private boolean explicitTransaction = false;
  // The access mode and the timeout BEGIN declared for the explicit transaction (issue #11392). Set by every BEGIN and read
  // only while explicitTransaction holds, so a value left from an earlier transaction is never consulted
  private boolean transactionReadOnly;
  // Whether BEGIN declared the explicit transaction of tx_type IMPLICIT, the auto-commit transaction of a driver (issue #13913).
  // Set by every BEGIN and read only while explicitTransaction holds, as transactionReadOnly
  private boolean transactionOfImplicitType;
  // System.nanoTime() past which the explicit transaction has timed out, or 0 for no timeout
  private long    transactionDeadlineNanos;
  // The tx_metadata BEGIN declared (issue #13682), what CALL tx.getMetaData answers inside the explicit transaction. Read under the same rule
  private Map<String, Object> transactionMetadata = Map.of();

  // GQL session state for this connection (SESSION SET/RESET/CLOSE parameters).
  private final BoltSession session = new BoltSession();

  /**
   * Result streams open on this connection, keyed by qid and iterated in the order they were opened.
   * <p>
   * BOLT 4.0+ allows several open streams inside one explicit transaction, told apart by the qid a RUN returns
   * and a PULL/DISCARD names (issue #6804). Outside a transaction there is at most one entry here.
   * <p>
   * Thread-safety: This class is designed to handle a single connection in a dedicated thread.
   * All state variables are accessed only by the executor thread and do not require synchronization.
   */
  private final Map<Long, BoltQueryStream> openStreams = new LinkedHashMap<>();

  /** Stream a PULL/DISCARD acts on when it carries no qid (or qid -1): the most recently opened one. */
  private BoltQueryStream currentStream;

  /** Next qid to hand out, numbered from 0 per explicit transaction as a Neo4j server does. */
  private long nextQid;

  /**
   * The value {@code PullMessage}/{@code DiscardMessage} report when the client omits the qid, meaning "the
   * stream opened last". It is the only sentinel: any other negative value is malformed and must fail the lookup
   * rather than quietly act on whichever stream happens to be current.
   */
  private static final long OMITTED_QID = -1;
  /** What an empty query is analyzed as: a read. */
  private static final CypherStatement EMPTY_STATEMENT = () -> true;
  /** What a COMMIT or a RUN past the explicit transaction's tx_timeout is refused with (issue #11392). */
  private static final String TRANSACTION_TIMED_OUT_MESSAGE =
      "The transaction has been terminated because it ran longer than the timeout it was begun with (tx_timeout)";
  /** What a statement that needs more stack than the thread has is answered with. */
  private static final String STACK_EXHAUSTED_MESSAGE =
      "The statement is too deeply nested to be evaluated (stack exhausted): simplify the query";
  private static final AtomicLong LAST_CONNECTION_ID = new AtomicLong();
  /** How many bytes of encoded rows a PULL gathers under one query admission slot before it gives it back to write them. */
  private static final int PULL_BATCH_BYTES = 64 * 1024;
  /** What every bookmark this server issues starts with; a bookmark that does not is refused (issue #13680). */
  private static final String BOOKMARK_PREFIX = "arcade:tx:";
  /** The last bookmark handed out by any connection of this server: the next one is above it (see {@link #generateBookmark()}). */
  private static final AtomicLong LAST_BOOKMARK = new AtomicLong();
  /**
   * How {@code SHOW TRANSACTIONS} and {@code list queries} name this connection (issue #9689), and the connection_id its
   * HELLO is answered with (issue #13969).
   */
  private final String connectionId = "bolt-" + LAST_CONNECTION_ID.incrementAndGet();

  public BoltNetworkExecutor(final ArcadeDBServer server, final Socket socket, final BoltNetworkListener listener) {
    this(server, socket, listener, null);
  }

  public BoltNetworkExecutor(final ArcadeDBServer server, final Socket socket, final BoltNetworkListener listener,
      final BoltSslHelper sslHelper) {
    this(server, socket, listener, sslHelper, null);
  }

  public BoltNetworkExecutor(final ArcadeDBServer server, final Socket socket, final BoltNetworkListener listener,
      final BoltSslHelper sslHelper, final PreAuthConnectionGate.Ticket preAuthTicket) {
    super("BOLT-" + socket.getRemoteSocketAddress());
    this.server = server;
    this.socket = socket;
    this.listener = listener;
    this.sslHelper = sslHelper;
    this.preAuthTicket = preAuthTicket;
    // Through the SERVER's configuration, here and at every other read below: these settings are SCOPE.SERVER,
    // and the GlobalConfiguration enum holds only what a system property or an environment variable put there, so
    // a server configuration file or a SET SERVER SETTING used to be ignored without a word (issue #7233).
    this.debug = server.getConfiguration().getValueAsBoolean(GlobalConfiguration.BOLT_DEBUG);
    // NOTE: transport (TLS) negotiation and the socket I/O streams are intentionally set up in run(), on this
    // per-connection thread, so a slow/failed/hostile TLS handshake can never block the shared accept thread.
  }

  @Override
  public void run() {
    ProtocolContext.set("bolt");
    try {
      // Detect plaintext vs TLS and, if TLS, complete the handshake here (never on the listener accept thread).
      if (!negotiateTransport())
        return;

      state = State.NEGOTIATION;

      // Perform handshake. Bound by the same pre-auth read timeout negotiateTransport() armed (issue #5978):
      // a client that never completes the magic-bytes/version handshake must not hold this thread forever.
      try {
        if (!performHandshake())
          return;
      } catch (final EOFException | SocketException | SocketTimeoutException e) {
        if (debug) {
          LogManager.instance().log(this, Level.FINE, "BOLT connection closed during handshake: %s", e.getMessage());
        }
        return;
      }

      state = State.AUTHENTICATION;

      // Main message loop
      while (state != State.DISCONNECTED) {
        try {
          final byte[] messageData;
          try {
            messageData = input.readMessage();
          } catch (final EOFException | SocketException | SocketTimeoutException e) {
            // The peer went away, or the bounded pre-authentication wait ran out: the clauses below already end the connection
            // for these, without a reply
            throw e;
          } catch (final IOException e) {
            // The read stopped part way through a message (a size limit, a malformed frame, a broken transport), so the next
            // byte on the stream is not the start of a request and there is no way to find where one starts: end the connection
            closeAfterUnreadableMessage(e);
            break;
          }
          if (messageData.length == 0) {
            continue;
          }

          final PackStreamReader reader = new PackStreamReader(messageData, server.getConfiguration());
          final Object value = reader.readValue();

          // A message that is not a request is a protocol error like a request out of turn, and fails the connection the same
          // way (issue #10771): a FAILURE that leaves it serving would tell the client it is broken and then go on serving it
          if (!(value instanceof PackStreamReader.StructureValue structure)) {
            sendFailure(BoltException.PROTOCOL_ERROR,
                "Expected structure, got: " + (value != null ? value.getClass().getSimpleName() : "null"));
            state = State.FAILED;
            continue;
          }

          final BoltMessage message;
          try {
            message = BoltMessage.parse(structure);
          } catch (final IOException e) {
            // The one IOException parse() raises is an unknown signature: the client's error, not the database's
            sendFailure(BoltException.PROTOCOL_ERROR, e.getMessage());
            state = State.FAILED;
            continue;
          }
          if (debug) {
            LogManager.instance().log(this, Level.FINE, "BOLT << %s (state=%s)", message, state);
          }

          processMessage(message);

        } catch (final EOFException | SocketException e) {
          // Client disconnected
          if (debug) {
            LogManager.instance().log(this, Level.FINE, "BOLT client disconnected: %s", e.getMessage());
          }
          break;
        } catch (final SocketTimeoutException e) {
          // No data received within the bounded pre-authentication window (issue #5978, mirroring #5912's
          // fix for the Redis wrapper): close instead of holding the connection thread open indefinitely.
          // Authenticated connections never reach here - their read timeout is lifted to infinite in
          // markAuthenticated().
          if (debug) {
            LogManager.instance().log(this, Level.FINE, "BOLT closing idle unauthenticated connection %s", socket.getRemoteSocketAddress());
          }
          break;
        } catch (final Exception e) {
          // Top-level safety net for unexpected dispatch/protocol failures. NeedRetryException (MVCC)
          // classification is handled where those conflicts actually arise - the RUN/PULL/COMMIT
          // query-execution handlers - so this fallback intentionally keeps the generic DATABASE_ERROR.
          if (isPreAuthentication())
            logPeerError("BOLT error processing message: %s", e.toString());
          else
            LogManager.instance().log(this, Level.WARNING, "BOLT error processing message", e);
          try {
            sendFailure(BoltException.DATABASE_ERROR, loggedClientMessage(e.getMessage()));
            state = State.FAILED;
          } catch (final IOException ioe) {
            break;
          }
        }
      }
    } catch (final Exception e) {
      if (isPreAuthentication())
        logPeerError("BOLT connection error: %s", e.toString());
      else
        LogManager.instance().log(this, Level.SEVERE, "BOLT connection error", e);
    } finally {
      ProtocolContext.clear();
      // Whatever ended the loop, the listener's permit must go back: a connection that dies without ever
      // authenticating would otherwise keep its slot for the life of the server (issue #6412).
      releasePreAuthTicket();
      cleanup();
    }
  }

  /**
   * Ends the connection after {@link BoltChunkedInput#readMessage()} failed with something other than the peer going away.
   * The failure leaves the stream anywhere inside the message (a chunk or a frame refused for its declared size is not even
   * read), so what follows it is not framed as a request. Reading on, or reading the rest of the message to get back in step,
   * would take bytes the peer chose for the start of the next request, or read without a bound. The peer is told once, best
   * effort, and the caller leaves the loop, which closes the socket.
   */
  private void closeAfterUnreadableMessage(final IOException cause) {
    final String reason = Objects.requireNonNullElse(cause.getMessage(), "the message is not readable");
    if (isPreAuthentication())
      logPeerError("BOLT closing the connection: an incoming message could not be read: %s", reason);
    else
      LogManager.instance().log(this, Level.WARNING, "BOLT closing the connection: an incoming message could not be read: %s", reason);
    try {
      sendFailure(BoltException.PROTOCOL_ERROR, loggedClientMessage(reason));
    } catch (final IOException e) {
      // The peer is gone or not reading: nobody left to tell
    }
    state = State.DISCONNECTED;
  }

  /**
   * Hands the listener's pre-authentication permit back. Idempotent, so authenticating and then terminating -
   * the normal life of a connection - releases exactly one permit.
   */
  private void releasePreAuthTicket() {
    if (preAuthTicket != null)
      preAuthTicket.release();
  }

  /**
   * Negotiates the transport for this connection on the per-connection thread: peeks the first bytes to tell
   * plaintext from TLS and, when TLS is used, completes the (blocking) handshake here. Running this off the
   * listener accept thread is what prevents a single slow, aborted or untrusted TLS handshake from wedging the
   * shared BOLT listener for all other clients (issue #5106).
   *
   * @return {@code true} if the transport is ready and the BOLT handshake can proceed; {@code false} if the
   * connection was rejected or closed (the caller must stop).
   */
  private boolean negotiateTransport() {
    try {
      Socket connectionSocket = socket;
      byte[] preReadBytes = null;

      // Bound transport detection, the BOLT handshake and the AUTH/HELLO-LOGON phase that follows it with a
      // read timeout (issue #5978, mirroring RedisNetworkExecutor's #5912 fix), so a stalled/hostile client
      // cannot hold this connection thread (and its file descriptors) open forever. Lifted to infinite once
      // authentication succeeds - see markAuthenticated() - and re-armed on LOGOFF - see markUnauthenticated().
      final int handshakeTimeout = server.getConfiguration().getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
      if (handshakeTimeout > 0)
        socket.setSoTimeout(handshakeTimeout);

      if (sslHelper != null && sslHelper.getTlsMode() != BoltSslHelper.TlsMode.DISABLED) {
        final byte[] header = new byte[4];
        final InputStream rawIn = socket.getInputStream();
        int bytesRead = 0;
        while (bytesRead < 4) {
          final int n = rawIn.read(header, bytesRead, 4 - bytesRead);
          if (n == -1) {
            // Client closed before sending the 4 transport-detection bytes: abandon this connection cleanly
            // instead of re-reading a closed stream (the previous busy-spin that pinned a CPU core).
            return false;
          }
          bytesRead += n;
        }

        final boolean isTls = header[0] == 0x16 && header[1] == 0x03;

        if (isTls) {
          // Handshake happens here, on this per-connection thread. A failure throws and only affects us.
          final SSLSocket sslSocket = sslHelper.wrapWithTls(socket, header);
          this.socket = sslSocket; // route all subsequent I/O and cleanup through the TLS socket
          connectionSocket = sslSocket;
        } else if (sslHelper.getTlsMode() == BoltSslHelper.TlsMode.REQUIRED) {
          logPeerError("""
              BOLT rejecting non-TLS connection from %s (TLS is REQUIRED). \
              Configure the client to use bolt+s:// or bolt+ssc://""",
              socket.getRemoteSocketAddress());
          return false;
        } else {
          // OPTIONAL mode with a plaintext connection: replay the peeked bytes into the BOLT handshake.
          preReadBytes = header;
        }

        // Keep the pre-auth window armed through AUTH/HELLO-LOGON: a layered SSLSocket does not reliably
        // inherit the underlying socket's timeout, so re-apply it explicitly on whichever socket subsequent
        // reads actually use. Lifted to infinite only once authentication succeeds (markAuthenticated()).
        if (handshakeTimeout > 0)
          connectionSocket.setSoTimeout(handshakeTimeout);
      }

      final InputStream inputStream = preReadBytes != null
          ? new SequenceInputStream(new ByteArrayInputStream(preReadBytes), connectionSocket.getInputStream())
          : connectionSocket.getInputStream();
      this.input = new BoltChunkedInput(inputStream, server.getConfiguration());
      this.output = new BoltChunkedOutput(connectionSocket.getOutputStream());
      applyReadLimits(true);
      return true;

    } catch (final Exception e) {
      // Any failure here (aborted/untrusted TLS handshake, I/O error, handshake timeout) is scoped to THIS
      // connection. Logging at FINE keeps a hostile client from flooding the log; the shared listener is fine.
      if (debug)
        LogManager.instance().log(this, Level.FINE, "BOLT transport negotiation failed: %s", e.getMessage());
      return false;
    }
  }

  /**
   * Perform BOLT handshake with version negotiation.
   * Supports both raw TCP and WebSocket transport (for Neo4j Desktop/Browser).
   */
  private boolean performHandshake() throws IOException {
    // Read magic bytes
    byte[] magic = input.readRaw(4);

    // Check if this is an HTTP request (WebSocket upgrade or plain HTTP probe)
    if (isHttpRequest(magic)) {
      final Map<String, String> headers = readHttpHeaders();
      final String upgrade = headers.get("upgrade");

      if ("websocket".equalsIgnoreCase(upgrade)) {
        // WebSocket upgrade - Neo4j Desktop/Browser uses WebSocket transport for Bolt
        completeWebSocketUpgrade(headers);

        // Reinitialize I/O with WebSocket framing and read Bolt magic from WebSocket stream
        webSocketInput = new BoltWebSocketInputStream(socket.getInputStream(),
            server.getConfiguration().getValueAsInteger(GlobalConfiguration.BOLT_WEBSOCKET_MAX_FRAME_SIZE));
        input = new BoltChunkedInput(webSocketInput, server.getConfiguration());
        output = new BoltChunkedOutput(new BoltWebSocketOutputStream(socket.getOutputStream()));
        applyReadLimits(true);
        try {
          magic = input.readRaw(4);
        } catch (final EOFException e) {
          // Client closed WebSocket without sending Bolt data (e.g. Neo4j Desktop health/SSO probe)
          if (debug)
            LogManager.instance().log(this, Level.FINE, "BOLT WebSocket closed without Bolt handshake from %s",
                socket.getRemoteSocketAddress());
          return false;
        }
      } else {
        // Plain HTTP request (e.g. SSO/OIDC discovery probe)
        handleHttpOnBoltPort();
        return false;
      }
    }

    if (!Arrays.equals(magic, BOLT_MAGIC)) {
      if (magic[0] == 0x16 && magic[1] == 0x03)
        logPeerError("""
                TLS/SSL connection attempted on BOLT port but TLS is disabled. \
                Configure arcadedb.bolt.ssl=OPTIONAL or REQUIRED to enable TLS, \
                or use bolt:// (unencrypted) on the client""");
      else
        logPeerError("Invalid BOLT magic bytes: [%d, %d, %d, %d]", magic[0], magic[1], magic[2], magic[3]);
      return false;
    }

    return negotiateVersion();
  }

  /**
   * Negotiate BOLT protocol version with the client.
   */
  private boolean negotiateVersion() throws IOException {
    // Read 4 proposed versions (each 4 bytes, big-endian)
    final int[] clientVersions = new int[4];
    for (int i = 0; i < 4; i++)
      clientVersions[i] = input.readRawInt();

    if (debug)
      LogManager.instance().log(this, Level.FINE, "BOLT client versions: %s",
          Arrays.toString(Arrays.stream(clientVersions).mapToObj(v -> String.format("0x%08X", v)).toArray()));

    protocolVersion = selectVersion(clientVersions);

    // Send selected version
    output.writeRawInt(protocolVersion);

    if (protocolVersion == 0) {
      logPeerError("BOLT no compatible version found");
      return false;
    }

    if (debug)
      LogManager.instance().log(this, Level.FINE, "BOLT connection from %s, negotiated version %d.%d",
          socket.getRemoteSocketAddress(), getMajorVersion(protocolVersion), getMinorVersion(protocolVersion));

    return true;
  }

  /**
   * Process a BOLT message based on current state.
   * <p>
   * The two rules of the Bolt state machine that hold for every request are applied here, once, before the handler runs
   * (issue #10771): in FAILED every request but RESET and GOODBYE is answered IGNORED, and a request that is not valid in
   * the current state is answered with a protocol-error FAILURE AND moves the connection to FAILED, so it serves nothing
   * more until the client RESETs. Each handler used to open with its own copy of both checks, and two of thirteen
   * (HELLO, LOGON) had neither the FAILED arm nor the move to FAILED. The handlers keep only what is particular to them.
   */
  private void processMessage(final BoltMessage message) throws IOException {
    final byte signature = message.getSignature();
    if (signature != BoltMessage.RESET && signature != BoltMessage.GOODBYE) {
      if (state == State.FAILED) {
        sendIgnored();
        return;
      }
      if (!isAcceptedIn(signature, state)) {
        sendFailure(BoltException.PROTOCOL_ERROR, BoltMessage.signatureName(signature) + " not expected in state: " + state);
        state = State.FAILED;
        return;
      }
    }

    switch (signature) {
    case BoltMessage.HELLO:
      handleHello((HelloMessage) message);
      break;
    case BoltMessage.LOGON:
      handleLogon((LogonMessage) message);
      break;
    case BoltMessage.LOGOFF:
      handleLogoff();
      break;
    case BoltMessage.GOODBYE:
      handleGoodbye();
      break;
    case BoltMessage.RESET:
      handleReset();
      break;
    case BoltMessage.RUN:
      handleRun((RunMessage) message);
      break;
    case BoltMessage.PULL:
      handlePull((PullMessage) message);
      break;
    case BoltMessage.DISCARD:
      handleDiscard((DiscardMessage) message);
      break;
    case BoltMessage.BEGIN:
      handleBegin((BeginMessage) message);
      break;
    case BoltMessage.COMMIT:
      handleCommit();
      break;
    case BoltMessage.ROLLBACK:
      handleRollback();
      break;
    case BoltMessage.ROUTE:
      handleRoute((RouteMessage) message);
      break;
    case BoltMessage.TELEMETRY:
      sendSuccess(Map.of());
      break;
    }
  }

  /**
   * The states each request is valid in. RESET and GOODBYE are valid in every state and never get here. A signature with
   * no arm - none today, since {@code BoltMessage.parse} refuses an unknown one before dispatch - is valid nowhere, so a
   * request added to the parser without an entry here is refused rather than run in any state.
   * <p>
   * Where this is more lenient than the Bolt specification, it is on purpose and was so before the table existed: LOGON is
   * accepted in READY too, to re-authenticate without a LOGOFF, and TELEMETRY in any state, being a hint the server
   * only acknowledges.
   */
  private static boolean isAcceptedIn(final byte signature, final State state) {
    return switch (signature) {
      case BoltMessage.HELLO -> state == State.AUTHENTICATION || state == State.NEGOTIATION;
      case BoltMessage.LOGON -> state == State.AUTHENTICATION || state == State.READY;
      // READY is precisely the state where no result stream and no explicit transaction can be open (issue #6803)
      case BoltMessage.LOGOFF, BoltMessage.BEGIN -> state == State.READY;
      // ROUTE enumerates every peer's Bolt endpoint, so it must not run for an unauthenticated caller
      case BoltMessage.ROUTE -> state == State.READY;
      // TX_STREAMING accepts RUN: BOLT 4.0+ lets a client hold several result streams open inside one explicit transaction
      // and tell them apart by qid (issue #6804). STREAMING does not: outside a transaction there is nothing to multiplex onto
      case BoltMessage.RUN -> state == State.READY || state == State.TX_READY || state == State.TX_STREAMING;
      case BoltMessage.PULL, BoltMessage.DISCARD -> state == State.STREAMING || state == State.TX_STREAMING;
      case BoltMessage.COMMIT -> state == State.TX_READY;
      case BoltMessage.ROLLBACK -> state == State.TX_READY || state == State.TX_STREAMING;
      case BoltMessage.TELEMETRY -> true;
      default -> false;
    };
  }

  /**
   * Handle HELLO message - authenticate and initialize connection.
   */
  private void handleHello(final HelloMessage message) throws IOException {
    final String scheme = message.getScheme();
    final String principal = message.getPrincipal();
    final String credentials = message.getCredentials();

    // Extract database from routing if present
    final Map<String, Object> extra = message.getExtra();
    if (extra.containsKey("routing")) {
      @SuppressWarnings("unchecked")
      final Map<String, Object> routing = (Map<String, Object>) extra.get("routing");
      if (routing != null && routing.containsKey("db")) {
        helloDatabaseName = (String) routing.get("db");
        databaseName = helloDatabaseName;
      }
    }

    if (deferAuthToLogon(protocolVersion, scheme, principal, credentials)) {
      // Bolt 5.1+ handshake: accept HELLO now, authenticate on the subsequent LOGON.
      sendSuccess(buildHelloSuccessMetadata());
      state = State.AUTHENTICATION;
      return;
    }

    // Try to authenticate
    if ("none".equals(scheme)) {
      // Explicit no-auth is always rejected.
      sendFailure(BoltException.AUTHENTICATION_ERROR, "Authentication required");
      state = State.FAILED;
      return;
    }
    // Covers "basic" with credentials, any other/missing scheme with credentials, and
    // the missing-scheme/missing-credentials case (authenticateUser null-checks and
    // rejects with "Missing credentials" rather than treating it as implicitly
    // authenticated). A legitimate Bolt 5.1+ HELLO with no auth fields never reaches this
    // point - the deferAuthToLogon() check above already routed it to await LOGON.
    if (!authenticateUser(principal, credentials)) {
      return;
    }

    sendSuccess(buildHelloSuccessMetadata());
    state = State.READY;
  }

  /**
   * Builds the HELLO success metadata shared by the authenticated-success path and the Bolt 5.1+
   * auth-deferral path. The "Neo4j" server prefix is used for compatibility with official Neo4j drivers.
   * Insertion order (server first, then connection_id) is significant for wire equality.
   * <p>
   * The connection_id is {@link #connectionId}, the name {@code SHOW TRANSACTIONS} and the running-query list give this
   * connection, so the id a driver logs finds the connection in those listings (issue #13969).
   */
  private Map<String, Object> buildHelloSuccessMetadata() {
    final Map<String, Object> metadata = new LinkedHashMap<>();
    metadata.put("server", "Neo4j/" + DbmsComponents.NEO4J_COMPATIBLE_VERSION + " compatible (ArcadeDB " + Constants.getRawVersion() + ")");
    metadata.put("connection_id", connectionId);
    return metadata;
  }

  /**
   * Handle LOGON message (BOLT 5.1+).
   */
  private void handleLogon(final LogonMessage message) throws IOException {
    final String scheme = message.getScheme();
    final String principal = message.getPrincipal();
    final String credentials = message.getCredentials();

    if (!authenticateUser(principal, credentials)) {
      return;
    }

    sendSuccess(Map.of());
    state = State.READY;
  }

  /**
   * Handle LOGOFF message.
   * <p>
   * BOLT 5.1 lists LOGOFF as valid only from READY, which is precisely the state where no result stream and no
   * explicit transaction can be open. This handler used to be the one request handler with neither a state check
   * nor any cleanup: a LOGOFF sent mid-stream or mid-transaction answered SUCCESS and left the ResultSet and the
   * ArcadeDB transaction pinned on a connection the server had just stopped counting as authenticated. A
   * following HELLO/LOGON as a different user came back to READY with that transaction still open, and its
   * COMMIT then committed writes made before the user changed (issue #6803).
   */
  private void handleLogoff() throws IOException {
    // Belt and braces: READY already implies no open stream and no open transaction, so nothing should be left
    // to release here. Doing it anyway is what keeps "the server considers this connection unauthenticated" from
    // ever meaning "and it still holds a transaction".
    closeAllStreams("LOGOFF");
    rollbackExplicitTransaction();

    user = null;
    // The GQL session parameters belong to the identity that set them: the next one starts with an empty session
    session.reset();
    markUnauthenticated();
    sendSuccess(Map.of());
    state = State.AUTHENTICATION;
  }

  /**
   * Rolls back the explicit transaction, if any, and forgets it. Every level of the transaction of this connection's thread is
   * rolled back, nested ones included, so a RESET, a LOGOFF, a new LOGON and the close all leave the connection without an open
   * transaction. Never throws: it runs on the teardown paths, where a rollback failure must not stop the rest of the teardown.
   */
  private void rollbackExplicitTransaction() {
    if (database != null) {
      try {
        database.rollbackAllNested();
      } catch (final Exception e) {
        // WARNING, not FINE: teardown carries on either way, but a rollback that threw may have left the
        // transaction only half cleaned up, which is worth seeing in the log.
        LogManager.instance().log(this, Level.WARNING, "Failed to roll back the open transaction during teardown", e);
      }
    }
    explicitTransaction = false;
  }

  /**
   * Selects the stream a PULL/DISCARD acts on. -1 is the only sentinel - it is what a driver sends when it omits
   * the field, and it means the most recently opened stream; any other value names one explicitly, which is how a
   * client interleaves several streams inside one transaction. A qid naming nothing, including a malformed
   * negative one that is not the sentinel, fails the session, exactly as a PULL with no result set behind it did
   * before.
   * <p>
   * Outside an explicit transaction the qid is ignored altogether: only one stream can be open there (RUN is not
   * valid in STREAMING), no qid is ever published in an auto-commit RUN SUCCESS, and the BOLT docs are explicit
   * that qid does not apply to auto-commit. Honouring it would let a client that sent one anyway be answered
   * "No active result set for qid ..." for the stream it is plainly asking about.
   */
  private BoltQueryStream resolveStream(final long qid) throws IOException {
    final BoltQueryStream stream = qid == OMITTED_QID || !explicitTransaction ? currentStream : openStreams.get(qid);
    if (stream == null) {
      sendFailure(BoltException.PROTOCOL_ERROR,
          qid == OMITTED_QID ? "No active result set" : "No active result set for qid " + qid);
      state = State.FAILED;
      return null;
    }
    return stream;
  }

  /**
   * Takes a stream back for the PULL or the DISCARD that names it ({@link BoltQueryStream#resume()}). Answers the failure and false
   * when it was closed while it waited for one.
   */
  private boolean useStream(final BoltQueryStream stream) throws IOException {
    if (stream.resume())
      return true;
    final RuntimeException failure = stream.closedFailure(stream.materialized && (stream.commitsBatches || !explicitTransaction));
    // The text of a stream closed for its room is this protocol's own: it names nothing a concealing server keeps to itself
    sendExecutionFailure(classifyExecutionError(failure, BoltErrorCodes.DATABASE_ERROR),
        stream.wasTerminated() ? clientMessage(failure.getMessage(), failure) : failure.getMessage(), failure);
    closeStream(stream, "refused read");
    state = State.FAILED;
    return false;
  }

  /**
   * Registers a freshly executed query as an open stream and makes it the target of a qid-less PULL/DISCARD.
   */
  private void openStream(final BoltQueryStream stream) {
    openStreams.put(stream.qid, stream);
    currentStream = stream;
    ++nextQid;
  }

  /**
   * Completes one stream: releases it and, once nothing is left open, leaves STREAMING / TX_STREAMING. With
   * several streams open in one transaction the session stays in TX_STREAMING until the last one is drained or
   * discarded.
   */
  private void closeStream(final BoltQueryStream stream, final String phase) {
    stream.close(this, phase);
    openStreams.remove(stream.qid);

    if (currentStream == stream) {
      // Fall back to the newest stream still open, so a following qid-less PULL/DISCARD keeps meaning "the last
      // one opened". This relies on openStreams being a LinkedHashMap: the last value the iteration yields is
      // the most recently inserted one. The scan is over a map holding a handful of entries in the worst
      // realistic case.
      currentStream = null;
      for (final BoltQueryStream open : openStreams.values())
        currentStream = open;
    }

    if (openStreams.isEmpty()) {
      state = explicitTransaction ? State.TX_READY : State.READY;
      if (!explicitTransaction)
        nextQid = 0; // an auto-commit stream is always qid 0: the numbering restarts per transaction
    }
  }

  /**
   * Releases every open result stream, for the teardown paths (RESET, LOGOFF, ROLLBACK, connection close) where
   * whatever the client left open has to go regardless of how many streams there were.
   */
  private void closeAllStreams(final String phase) {
    // Every stream is closed, whatever one of them raises: the first Error is held and thrown once none is left open
    Error pending = null;
    for (final BoltQueryStream stream : openStreams.values()) {
      try {
        stream.close(this, phase);
      } catch (final Error e) {
        if (pending == null)
          pending = e;
        else
          pending.addSuppressed(e);
      }
    }
    openStreams.clear();
    currentStream = null;
    nextQid = 0;
    if (pending != null)
      throw pending;
  }

  /**
   * Handle GOODBYE message - close connection gracefully.
   */
  private void handleGoodbye() {
    state = State.DISCONNECTED;
  }

  /**
   * Handle RESET message - reset to initial state.
   */
  private void handleReset() throws IOException {
    // Close every open result set
    closeAllStreams("RESET");

    // Rollback any open transaction
    rollbackExplicitTransaction();

    // NOTE: do not clear the GQL session parameters here. The Bolt RESET message is connection-level
    // housekeeping the driver sends when recycling a pooled connection, not a user request to reset GQL
    // session state; clearing here would drop SESSION SET parameters between auto-commit queries. GQL
    // session parameters are cleared only by an explicit SESSION RESET / SESSION CLOSE statement.

    sendSuccess(Map.of());

    // If the user has authenticated, go to READY (the database may not be selected yet
    // and will be resolved on the next RUN/BEGIN). Only revert to AUTHENTICATION if
    // the user hasn't authenticated at all.
    if (user != null) {
      state = State.READY;
    } else {
      state = State.AUTHENTICATION;
    }
  }

  /**
   * Handle RUN message - execute a Cypher query.
   */
  private void handleRun(final RunMessage message) throws IOException {
    // A RUN whose statement is missing or not a string is not a request the server can run (issue #13826). Neo4j refuses it as an
    // invalid request and answers the next request as usual, so the state is left as it is: a client that sent one by mistake goes
    // on without a RESET. Answered before anything else is read from the message, so no stream is opened and no query is run
    final String rawStatement = message.getQuery();
    if (rawStatement == null) {
      sendFailure(BoltErrorCodes.PROTOCOL_ERROR,
          "Illegal value for field \"statement\": Unexpected type: Expected STRING but got " + message.getStatementType());
      return;
    }

    // A RUN that names a user to run as is refused, inside a transaction as in auto-commit
    if (!acceptsNoUserToRunAs(message.getImpUser()))
      return;

    // Every open stream pins an engine ResultSet (cursors, pages) for as long as its transaction lives, and
    // nothing in the protocol obliges a client ever to consume one, so an unbounded map here is a resource leak a
    // single authenticated session could drive. Read per RUN, like the other BOLT protocol limits, so a runtime
    // change to the setting takes effect on the next message; floored at 1 since a ceiling of 0 would reject
    // every query outright rather than lock anything down.
    final int maxOpenStreams = Math.max(1,
        server.getConfiguration().getValueAsInteger(GlobalConfiguration.BOLT_MAX_OPEN_STREAMS));
    if (openStreams.size() >= maxOpenStreams) {
      sendFailure(BoltException.PROTOCOL_ERROR,
          "Too many result streams open at once (max " + maxOpenStreams + "): consume or discard one first");
      state = State.FAILED;
      return;
    }

    // The bookmarks an auto-commit RUN waits for must be ones this server issued (issue #13680). Inside an explicit transaction the
    // BEGIN carried them already
    if (!explicitTransaction && !acceptsBookmarks(message.getExtra()))
      return;

    // Get database from message extra if specified
    final String db = message.getDatabase();

    // An explicit transaction is bound to the database BEGIN opened it on. A later RUN in the same transaction
    // naming a different one would make ensureDatabase() drop the reference to that database - it nulls it to
    // force the switch - and with it the only handle a rollback has, stranding the transaction BEGIN opened if
    // the new database then fails to open. Neo4j drivers fix the database at BEGIN, so a conforming client
    // never reaches this.
    if (explicitTransaction && isDatabaseSwitch(db)) {
      sendFailure(BoltException.PROTOCOL_ERROR,
          "Cannot switch database to '" + db + "' inside an open transaction started on '" + database.getName() + "'");
      state = State.FAILED;
      return;
    }

    resolveRequestDatabase(db);

    // Neo4j's `CYPHER 5` preparser prefix selects nothing here: dropped before the query is analyzed, so it is classified as a read
    // or a write like the statement it prefixes
    final String query = OpenCypherQueryEngine.stripCypherPreparser(rawStatement);

    final BoltQueryStream stream = new BoltQueryStream(nextQid);

    // Start timing for performance metrics
    stream.queryStartTime = System.nanoTime();

    // Ensure database is open (maps "system"/"neo4j" to default database). This also attaches the
    // connection's GQL session to the thread context, which the engine reads for SESSION statements.
    if (!ensureDatabase())
      return;

    // The transaction of a connection is the one its BEGIN, COMMIT and ROLLBACK messages manage: the statement of the same name
    // is not a way to begin or end it. Refused before anything runs, in READY and inside a transaction alike
    if (StandaloneTransactionControl.isTransactionControl(database, "opencypher", query)) {
      sendFailure(BoltErrorCodes.SEMANTIC_ERROR, "A transaction control statement is not accepted as a query: use the BEGIN, COMMIT "
          + "and ROLLBACK messages of the protocol (the transaction functions of the driver)");
      state = State.FAILED;
      return;
    }

    // The first read of the parameters turns them into the values the engine binds: only a RUN that every check above let
    // through pays for it. It comes before the time budget below is taken, so the conversion is part of what the budget spent
    final Map<String, Object> params = message.getParameters();

    if (debug)
      LogManager.instance().log(this, Level.FINE, "BOLT executing: %s with params %s (db=%s)", query, params, databaseName);

    // The time this statement may run (issue #11392): what is left of the explicit transaction's timeout, or the auto-commit
    // query's own tx_timeout. A transaction already past its timeout runs nothing more
    if (explicitTransaction && transactionTimedOut()) {
      sendFailure(BoltErrorCodes.TRANSACTION_TIMED_OUT_ERROR, TRANSACTION_TIMED_OUT_MESSAGE);
      state = State.FAILED;
      return;
    }
    final long statementTimeoutMs = explicitTransaction ?
        remainingTransactionMillis() :
        txTimeoutMillis(message.getExtra());

    // Asked before anything reads the text: the system queries below are answered without the engine
    try {
      StatementLengthLimit.checkCypher(database, query);
    } catch (final CommandParsingException e) {
      stream.close(this, "RUN failure");
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR),
          clientMessage(failureText(e, "Query parsing error"), e), e);
      state = State.FAILED;
      return;
    }

    // Intercept known system queries (CALL dbms.components(), SHOW DATABASES, etc.)
    if (handleSystemQuery(query, stream, explicitTransaction ? transactionMetadata : txMetadata(message.getExtra()))) {
      // The command's own YIELD/WHERE tail, applied to the table it produced. Parsed and then dropped before
      // issue #7946, so SHOW DATABASES WHERE name = $dbName - Neo4j's bootstrap existence check - answered with
      // every database on the server no matter what was bound.
      try {
        applyShowDatabasesTarget(query, params, stream);
        applySystemQueryTail(query, params, stream, statementTimeoutMs);
      } catch (final CommandParsingException e) {
        stream.close(this, "RUN failure");
        // Through the category, which keeps a genuine parsing failure's own title (classifyParsingError) and lets a failure that
        // outranks parsing, wrapped by this exception, say what it is: a held database is not a syntax error (issue #10553)
        sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR),
            clientMessage(failureText(e, "Query parsing error"), e), e);
        state = State.FAILED;
        return;
      } catch (final Exception e) {
        stream.close(this, "RUN failure");
        LogManager.instance().log(this, Level.WARNING, "BOLT system query error", e);
        sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR),
            loggedClientMessage(failureText(e, "Database error")), e);
        state = State.FAILED;
        return;
      }

      openStream(stream);

      final Map<String, Object> metadata = new LinkedHashMap<>();
      metadata.put("fields", stream.fields);
      metadata.put("t_first", 0L);
      addQidMetadata(metadata, stream);
      sendSuccess(metadata);
      state = explicitTransaction ? State.TX_STREAMING : State.STREAMING;
      return;
    }

    RunningQuery.Binding binding = null;
    // The slot of this RUN (issue #9518): given back before anything is written to the client, on every way out
    QueryAdmissionGate.Ticket admission = null;
    // Set once the stream is registered with the connection: from then on its release is the job of the teardown paths (PULL,
    // DISCARD, RESET, ROLLBACK, connection close). Until then this method owns it, on every way out of it
    boolean streamRegistered = false;
    final boolean readAccessMode = explicitTransaction ? transactionReadOnly : isReadAccessMode(message.getExtra());
    try {
      // Determine if this is a write query using the query analyzer: one it cannot analyze counts as a write, to be safe
      final CypherStatement statement = analyzeStatement(query);
      final Boolean writeQuery = statement == null ? null : !statement.isReadOnly();
      final boolean runAsWrite = writeQuery == null || writeQuery;

      // Detect EXPLAIN / PROFILE prefix so we can later surface the execution plan
      // in PULL SUCCESS metadata (consumed by Neo4j drivers as ResultSummary#plan / #profile).
      // The OpenCypher engine itself also strips the prefix, but we need to know which one
      // was present here to choose between record-streaming (PROFILE) and plan-only (EXPLAIN)
      // and to pick the correct metadata key. Read as the engine reads it, past the comments that precede the keyword: a commented
      // EXPLAIN is run as an EXPLAIN by the engine, so it has to answer its plan here too
      final String trimmedQuery = query == null ? "" : OpenCypherQueryEngine.stripLeadingComments(query);
      // Followed by any whitespace or a comment, as the engine reads the keyword (issue #14355)
      final boolean explainMode = OpenCypherQueryEngine.startsWithPlanKeyword(trimmedQuery, OpenCypherQueryEngine.EXPLAIN);
      final boolean profileMode = !explainMode && OpenCypherQueryEngine.startsWithPlanKeyword(trimmedQuery, OpenCypherQueryEngine.PROFILE);

      // The summary's query type is the one of the statement an EXPLAIN or a PROFILE wraps, as Neo4j reports it (issue #11972).
      // The grammar does not parse the prefix, so the analysis above fails for them and reads as a write: what to run, and in
      // which access mode, stays decided by it, but a PROFILE of a read must not report a write
      final CypherStatement typedStatement = explainMode || profileMode ?
          analyzeStatement(OpenCypherQueryEngine.wrappedByPlanKeyword(trimmedQuery)) :
          statement;
      stream.writeOperation = typedStatement == null || !typedStatement.isReadOnly();
      stream.schemaOperation = typedStatement instanceof CypherDDLStatement;

      // A write in READ access mode is refused before it runs, as Neo4j refuses it (issue #11392): session.executeRead used
      // to write. An EXPLAIN executes nothing, so it is not a write whatever it explains
      if (readAccessMode && Boolean.TRUE.equals(writeQuery) && !explainMode) {
        // A namespaced function or a procedure nothing answers counts as a possible write, since it can be a user-defined
        // function (issue #6418), but it is no write: it is reported as the unknown name it is, a SyntaxError or a
        // ProcedureNotFound as outside READ mode and as Neo4j answers it, by the failure handling below (issue #13564). Only
        // on this way out, and from the cached parse: a statement whose names all resolve is refused as before
        OpenCypherQueryEngine.checkCalledNamesResolve(
            ((DatabaseInternal) database).getCypherStatementCache().getParameterized(query).statement(), database, query);
        stream.close(this, "RUN failure");
        sendFailure(BoltErrorCodes.ACCESS_MODE_ERROR, "Writing in read access mode not allowed");
        state = State.FAILED;
        return;
      }

      // Waits for the query admission gate (issue #9518). The slot covers the work of this message only: the stream RUN leaves
      // open holds none, and each PULL or DISCARD that reads it on is admitted on its own
      admission = QueryAdmissionGate.getInstance().admit();

      // Listed and terminable from now until the stream is closed, after the last PULL (issue #9689). Bound to this
      // thread only while RUN, PULL or DISCARD do its work: between messages the thread serves the other streams of the
      // transaction, and what they run must not carry this entry
      stream.runningQuery = server.getRunningQueries().open(database.getName(), user != null ? user.getName() : null, "bolt",
          null, null, RunningQuery.Client.of(connectionId, socket.getRemoteSocketAddress()));
      stream.runningQuery.setStatement("opencypher", query);
      binding = stream.runningQuery.bind();

      // The budget the engine enforces on the statement (arcadedb.command.timeout), published right before the statement's
      // context is built - after the admission wait, which is not the statement's - so the rows a later PULL reads run against
      // the same deadline. The earlier of the two wins, as for Postgres statement_timeout
      publishStatementTimeout(statementTimeoutMs);

      // Use command() for writes, query() for reads.
      // An AUTO-COMMIT write commits here, at RUN, not at the end of its stream as the Bolt specification has it: a RESET or a
      // dropped connection between RUN and PULL cannot take it back (issue #11392). Deliberate: the engine runs it as one
      // transaction with its own retry on a conflict (#10190), which deferring the commit to the last PULL would give up, and
      // ArcadeDB's page-level conflicts are far more frequent than Neo4j's row locks. A driver pipelines PULL right after RUN, so
      // only a raw client that resets or drops in between sees the difference; an explicit transaction is unaffected
      // In READ access mode a statement the analyzer could not classify runs as a read: query() reports what is wrong with it,
      // and refuses it if it does write (QueryNotIdempotentException, answered as the access-mode refusal below)
      if (runAsWrite && !(readAccessMode && writeQuery == null)) {
        if (explicitTransaction && transactionOfImplicitType)
          endImplicitOnceItHoldsEarlierWrites();
        // A CALL { ... } IN TRANSACTIONS commits its batches on their own: run again, it would apply them twice. A statement the
        // analysis could not read counts as one
        stream.resultSet = runWrite(query, params, typedStatement == null || typedStatement.hasSubqueryInTransactions());
      } else {
        stream.resultSet = database.query("opencypher", query, params);
      }

      // The engine runs a write to its end inside RUN and holds the rows it answers. A conditional statement counts as a write
      // when any branch writes: whether the branch it picked did write is told by the statistics of its result, which the
      // engine attaches to a write that ran and to no read
      stream.materialized = typedStatement != null && !typedStatement.isReadOnly()
          && (!(typedStatement instanceof ConditionalStatement) || stream.resultSet.getStatistics().isPresent());

      stream.commitsBatches = typedStatement != null && typedStatement.hasSubqueryInTransactions();

      // Capture the plan from the engine. EXPLAIN returns ExplainResultSet (one synthetic row
      // exposing getExecutionPlan()); PROFILE returns InternalResultSet with setPlan() set.
      if (explainMode || profileMode) {
        stream.planMetadataKey = explainMode ? "plan" : "profile";
        stream.planMetadata = buildPlanMetadata(stream.resultSet, profileMode);
        if (explainMode) {
          // For EXPLAIN, the only "row" in the result set is the plan itself: drain it so that
          // the client sees zero records, matching Neo4j's EXPLAIN semantics.
          drainResultSet(stream.resultSet);
        }
      }

      stream.fields = extractFieldNames(stream.resultSet, stream, query);

      // The plan above is necessarily built before this query's column list is known (for EXPLAIN the rows have
      // to be drained first), so its identifiers are filled in here. Reading them from a connection-wide field
      // at build time, as this used to, meant the plan carried whatever the PREVIOUS query returned.
      if (stream.planMetadata != null)
        fillPlanColumns(stream.planMetadata, stream.fields);

      if (debug) {
        LogManager.instance().log(this, Level.FINE, "BOLT query fields=%s firstResult=%s", stream.fields,
            stream.firstResult != null ? stream.firstResult.toJSON() : "null");
      }

      openStream(stream);
      streamRegistered = true;

      // Build success response with query metadata
      final Map<String, Object> metadata = new LinkedHashMap<>();
      metadata.put("fields", stream.fields);

      // Calculate time to first record if we already have one buffered
      if (stream.firstResult != null && stream.firstRecordTime > 0) {
        final long tFirstMs = (stream.firstRecordTime - stream.queryStartTime) / 1_000_000;
        metadata.put("t_first", tFirstMs);
      } else {
        metadata.put("t_first", 0L);
      }
      addQidMetadata(metadata, stream);

      admission.close();
      stream.suspend();
      sendSuccess(metadata);
      state = explicitTransaction ? State.TX_STREAMING : State.STREAMING;

    } catch (final CommandParsingException e) {
      closeFailedRun(stream, admission);
      final String parseMsg = failureText(e, "Query parsing error");
      // Through the category, as the system-query catch does (issue #10553)
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR), clientMessage(parseMsg, e, query), e);
      state = State.FAILED;
    } catch (final Exception e) {
      closeFailedRun(stream, admission);
      if (readAccessMode && CauseChain.contains(e, QueryNotIdempotentException.class)) {
        // A write the analyzer could not see in advance, refused by query() in READ access mode (issue #11392)
        sendFailure(BoltErrorCodes.ACCESS_MODE_ERROR, "Writing in read access mode not allowed");
        state = State.FAILED;
        return;
      }
      // MVCC conflicts (NeedRetryException) are expected under contention and auto-retried by the driver,
      // so log them at FINE to avoid flooding WARNING with normal, recoverable flow; genuine errors stay WARNING.
      LogManager.instance().log(this, isRetryableConflict(e) ? Level.FINE : Level.WARNING, "BOLT query error", e);
      final String errorMsg = failureText(e, "Database error");
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR), loggedClientMessage(errorMsg, e, query), e);
      state = State.FAILED;
    } catch (final StackOverflowError e) {
      // A statement whose evaluation needs more stack than the thread has is a failed statement like any other: released first,
      // answered, and the connection goes on serving
      closeFailedRun(stream, admission);
      answerStackExhausted("RUN");
    } finally {
      try {
        CommandTimeoutOverride.clear();
        if (binding != null)
          binding.close();
      } finally {
        // Any other way out of the try block that did not register the stream (an Error that ends the connection among them): the
        // entry of the list of running statements, the result set and the admission slot go back before the exception travels on.
        // A registered stream stays with the connection, but the slot of this RUN never outlives it: closing it again is harmless
        if (!streamRegistered)
          closeFailedRun(stream, admission);
        else if (admission != null)
          admission.close();
      }
    }
  }

  /**
   * Releases what a failed RUN holds, before its FAILURE is written: the stream, then the admission slot, so the next query
   * starts once this one has given back the heap its buffers reserved. Harmless when run twice.
   */
  private void closeFailedRun(final BoltQueryStream stream, final QueryAdmissionGate.Ticket admission) {
    try {
      stream.close(this, "RUN failure");
    } finally {
      if (admission != null)
        admission.close();
    }
  }

  /**
   * Answers a statement whose evaluation needed more stack than the thread has, as any other failed statement is answered. The
   * caller has released the statement's stream already. The stack is unwound by now, so there is room to answer, and the
   * connection goes on serving once the client RESETs.
   */
  private void answerStackExhausted(final String phase) throws IOException {
    LogManager.instance().log(this, Level.WARNING, "BOLT %s error: %s", phase, STACK_EXHAUSTED_MESSAGE);
    sendFailure(BoltErrorCodes.DATABASE_ERROR, STACK_EXHAUSTED_MESSAGE);
    state = State.FAILED;
  }

  /**
   * Checks the {@code imp_user} of a RUN, a BEGIN or a ROUTE, the user the request names to run as. Every request of this server runs
   * as the user the connection authenticated as, and there is no mode that runs one as another: a request that names a user is
   * answered FAILURE {@code Forbidden} and leaves the connection FAILED for the client's RESET, before it touches a database or a
   * transaction. A null or empty value, which some drivers send for "no user", names none and is served.
   *
   * @return true when the request may go on
   */
  private boolean acceptsNoUserToRunAs(final Object requestedUser) throws IOException {
    if (requestedUser == null || requestedUser instanceof String name && name.isEmpty())
      return true;
    sendFailure(BoltErrorCodes.FORBIDDEN_ERROR, "Running as another user is not supported");
    state = State.FAILED;
    return false;
  }

  /**
   * Checks the {@code bookmarks} of a BEGIN or an auto-commit RUN (and, through {@link #acceptsBookmarkList}, of a ROUTE, issue
   * #13938): each must be one this server issued ({@link #generateBookmark()}). Answers FAILURE {@code InvalidBookmark} for the first
   * that is not, as Neo4j does for one it cannot parse (issue #13680), and leaves the connection FAILED for the client's RESET; the
   * transaction or statement is not started. Empty bookmarks are ignored.
   *
   * @return true when the request may go on
   */
  private boolean acceptsBookmarks(final Map<String, Object> extra) throws IOException {
    return acceptsBookmarkList(extra.get("bookmarks"));
  }

  /**
   * The check of {@link #acceptsBookmarks(Map)} on the {@code bookmarks} value itself, for the ROUTE message, which carries the list
   * as a field of its own and not in an extra map.
   *
   * @param bookmarks the list of bookmarks, or null when the request carries none
   *
   * @return true when the request may go on
   */
  private boolean acceptsBookmarkList(final Object bookmarks) throws IOException {
    if (bookmarks == null)
      return true;
    // Anything but a list is no bookmark list at all: refused like a bookmark that is not ours, rather than read as "none"
    if (!(bookmarks instanceof Collection<?> list))
      return refuseBookmark(bookmarks);
    for (final Object bookmark : list)
      if (!(bookmark instanceof String text) || !text.isEmpty() && !isIssuedBookmark(text))
        return refuseBookmark(bookmark);
    return true;
  }

  /**
   * Answers FAILURE {@code InvalidBookmark} and leaves the connection FAILED. The text shows the start of a string bookmark and only
   * the type of anything else, so a nested value the size of the whole message is never rendered just to be cut.
   *
   * @return false, what {@link #acceptsBookmarks} answers for a refused request
   */
  private boolean refuseBookmark(final Object bookmark) throws IOException {
    final String shown;
    if (bookmark instanceof String text)
      shown = text.length() > 64 ? text.substring(0, 64) + "..." : text;
    else
      shown = bookmark == null ? "null" : "a " + bookmark.getClass().getSimpleName();
    sendFailure(BoltErrorCodes.INVALID_BOOKMARK_ERROR,
        "Parsing of supplied bookmarks failed with message: not a bookmark issued by this server: " + shown);
    state = State.FAILED;
    return false;
  }

  /** Whether {@code text} has the shape {@link #generateBookmark()} gives: the prefix and the decimal digits of a positive long. */
  private static boolean isIssuedBookmark(final String text) {
    if (!text.startsWith(BOOKMARK_PREFIX) || text.length() == BOOKMARK_PREFIX.length() || text.length() > BOOKMARK_PREFIX.length() + 18)
      return false;
    for (int i = BOOKMARK_PREFIX.length(); i < text.length(); i++)
      if (text.charAt(i) < '0' || text.charAt(i) > '9')
        return false;
    return true;
  }

  /**
   * Runs the write statement of a RUN (issue #12662). In an explicit transaction that has written nothing yet - under
   * READ_COMMITTED, with no other stream open - a statement refused by a concurrent transaction ({@link NeedRetryException}) runs
   * again in a fresh transaction, up to {@code arcadedb.txRetries} attempts with the engine's backoff, as the engine re-runs an
   * auto-commit statement (#10190). Nothing the client received from the transaction depends on what the refused attempt read,
   * so the fresh transaction is indistinguishable from it to the client; a driver's managed transaction would otherwise re-send
   * the whole transaction after a backoff of a second or more. A statement after the transaction's first write keeps its single
   * attempt: the refusal goes to the client, whose transaction it is. So does a statement that may commit batches on its own
   * ({@code CALL { ... } IN TRANSACTIONS}, which only a BEGIN of tx_type IMPLICIT runs, issue #13913): the batches committed
   * before the refusal would be applied a second time, so it has one attempt, as the engine gives it in auto-commit.
   *
   * @param commitsInBatches whether the statement may hold a {@code CALL { ... } IN TRANSACTIONS}
   */
  private ResultSet runWrite(final String query, final Map<String, Object> params, final boolean commitsInBatches) {
    if (!explicitTransaction || !openStreams.isEmpty())
      return database.command("opencypher", query, params);
    final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
    if (tx == null || tx.hasChanges() || tx.getIsolationLevel() != Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)
      return database.command("opencypher", query, params);
    if (commitsInBatches && tx.isImplicit())
      return database.command("opencypher", query, params);

    final ContextConfiguration configuration = database.getConfiguration();
    final int attempts = configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES);
    final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.onThisNode();
    for (int attempt = 0; ; ++attempt) {
      try {
        return database.command("opencypher", query, params);
      } catch (final RuntimeException e) {
        final NeedRetryException conflict = CauseChain.find(e, NeedRetryException.class);
        if (conflict == null || attempt >= attempts - 1 || !retryPolicy.mayRetry(conflict))
          throw e;
        database.rollback();
        RetryBackoff.sleep(attempt, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
            configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY));
        database.begin();
        // As BEGIN opened it (issues #10040 and #13913)
        declareBegunTransaction();
        // The deadline BEGIN's tx_timeout set is the transaction's, not the attempt's: no attempt starts past it, and one that starts
        // before it has what is left, not the budget the RUN began with. The transaction has run out, so the client is told so
        // (the timeout code, as for a RUN that finds the deadline past), not that the statement lost a conflict it should run again:
        // the conflict is attached as suppressed, not as the cause, which would make it a transient error a driver retries
        if (transactionTimedOut()) {
          final TimeoutException timedOut = new TimeoutException(TRANSACTION_TIMED_OUT_MESSAGE);
          timedOut.addSuppressed(e);
          throw timedOut;
        }
        if (transactionDeadlineNanos != 0L) {
          CommandTimeoutOverride.clear();
          publishStatementTimeout(remainingTransactionMillis());
        }
      }
    }
  }

  /**
   * Declares the transaction just begun for the explicit transaction of this connection what its BEGIN said it is, at BEGIN and
   * again when a refused first write is run in a fresh one ({@link #runWrite}).
   * <p>
   * A BEGIN of tx_type IMPLICIT opens an unconstrained transaction, what a driver sends for one auto-commit statement (the neo4j
   * JDBC driver does for every statement of a connection in auto-commit mode): it is the auto-commit transaction of that
   * statement, so a {@code CALL { ... } IN TRANSACTIONS} runs in it, as in Neo4j (issue #13913). The client still ends it with its
   * own COMMIT/ROLLBACK, which an HA replica has to know (issue #10040) without the transaction ceasing to be implicit: that is
   * what "ended as one block" says. Any other BEGIN opens the client's own transaction.
   */
  private void declareBegunTransaction() {
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    if (transactionOfImplicitType) {
      tx.setImplicit(true);
      tx.setEndedAsOneBlock(true);
    } else
      tx.setClientManaged(true);
    // A key a committed node holds in a UNIQUE index is refused by the statement that writes it, as in Neo4j, not by COMMIT (#13573)
    tx.armEarlyUniqueCheck();
  }

  /**
   * Stops the transaction of a BEGIN of tx_type IMPLICIT from being implicit once it holds the writes of an earlier RUN, before the
   * next write statement runs. The type promises one auto-commit statement, but nothing stops a client from sending several RUNs:
   * a {@code CALL { ... } IN TRANSACTIONS} commits the implicit transaction before its first batch, which would make the writes of
   * the earlier RUNs durable where the client's ROLLBACK can no longer undo them. It is refused instead, as in any transaction
   * holding earlier writes: what the Postgres executor does for the implicit block of a pipeline (issue #13222). A transaction
   * nothing has written into yet stays implicit: a lone CALL, or one following reads, or an earlier CALL whose batches committed
   * on their own.
   * <p>
   * A CALL that committed the writes its own statement made before it left a fresh transaction behind, declared implicit only:
   * that it ends as one block is said again here, for the HA replica (issue #10040).
   */
  private void endImplicitOnceItHoldsEarlierWrites() {
    final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
    if (tx == null || !tx.isActive())
      return;
    tx.setEndedAsOneBlock(true);
    if (tx.isImplicit() && !tx.hasChangedNothing())
      tx.setImplicit(false);
  }

  /** True for a BEGIN whose extra map carries {@code tx_type: "IMPLICIT"}. */
  private static boolean isImplicitTransactionType(final Map<String, Object> extra) {
    return extra != null && extra.get("tx_type") instanceof String type && "IMPLICIT".equalsIgnoreCase(type);
  }

  /** Whether the Bolt {@code mode} of a BEGIN or an auto-commit RUN asks for READ access ({@code "r"}; the default is write). */
  private static boolean isReadAccessMode(final Map<String, Object> extra) {
    return "r".equals(extra.get("mode"));
  }

  /** The {@code tx_metadata} of a BEGIN or an auto-commit RUN, or an empty map when it sets none. */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> txMetadata(final Map<String, Object> extra) {
    return extra.get("tx_metadata") instanceof Map<?, ?> metadata ? (Map<String, Object>) metadata : Map.of();
  }

  /** The {@code tx_timeout} of a BEGIN or an auto-commit RUN, in milliseconds, or 0 when it sets none (absent, 0, negative). */
  private static long txTimeoutMillis(final Map<String, Object> extra) {
    return extra.get("tx_timeout") instanceof Number timeout && timeout.longValue() > 0 ? timeout.longValue() : 0L;
  }

  /**
   * {@code System.nanoTime()} {@code timeoutMs} from now, never 0, which stands for "no deadline". The timeout is capped (at
   * about 73 years) so an absurd {@code tx_timeout} neither overflows the multiplication into a deadline already past nor
   * leaves {@code transactionTimedOut()}'s wrap-safe comparison.
   */
  private static long deadlineNanos(final long timeoutMs) {
    final long deadline = System.nanoTime() + Math.min(timeoutMs, Long.MAX_VALUE / 4 / 1_000_000L) * 1_000_000L;
    return deadline != 0L ? deadline : 1L;
  }

  /** Whether the explicit transaction has a timeout and has run past it. */
  private boolean transactionTimedOut() {
    return transactionDeadlineNanos != 0L && System.nanoTime() - transactionDeadlineNanos >= 0;
  }

  /**
   * What is left of the explicit transaction's timeout, in milliseconds and at least 1 while any of it is left, or 0 for a
   * transaction with no timeout.
   */
  private long remainingTransactionMillis() {
    if (transactionDeadlineNanos == 0L)
      return 0L;
    return Math.max(1L, (transactionDeadlineNanos - System.nanoTime()) / 1_000_000L);
  }

  /**
   * Adds the stream's qid to a RUN SUCCESS, but only inside an explicit transaction: that is where a client may
   * open more than one stream and therefore needs to name them, and it matches what a Neo4j server sends.
   */
  private void addQidMetadata(final Map<String, Object> metadata, final BoltQueryStream stream) {
    if (explicitTransaction)
      metadata.put("qid", stream.qid);
  }

  /**
   * Handle PULL message - fetch records from result stream.
   */
  private void handlePull(final PullMessage message) throws IOException {
    // The rows are produced as they are pulled: the user has to still be the one the server knows, with the database still granted
    if (!authorizeOpenStreams())
      return;

    final BoltQueryStream stream = resolveStream(message.getQid());
    if (stream == null || !useStream(stream))
      return;

    // The statement's work goes on while its rows are pulled: its entry is this thread's meanwhile (issue #9689)
    try (final RunningQuery.Binding ignored = stream.bind()) {
      final long n = message.getN();
      final Map<String, Object> metadata;

      // Handle synthetic results (from system queries)
      if (stream.syntheticResults != null) {
        long count = 0;
        while (!stream.syntheticResults.isEmpty() && (n < 0 || count < n)) {
          sendRecord(stream.syntheticResults.remove(0));
          count++;
        }
        metadata = pullSummary(stream);
      } else if (stream.materialized) {
        // RUN holds every row already: handing them out is no work for the admission gate
        for (long count = 0; (n < 0 || count < n) && stream.hasMore(); count++)
          sendRecord(nextRecordValues(stream));
        metadata = pullSummary(stream);
      } else
        metadata = pullAdmitted(stream, n);

      stream.suspend();
      sendSuccess(metadata);

    } catch (final Exception e) {
      // MVCC conflicts (incl. those raised by an implicit auto-commit here) are expected and auto-retried
      // by the driver, so log at FINE to avoid flooding WARNING with recoverable flow; real errors stay WARNING.
      LogManager.instance().log(this, isRetryableConflict(e) ? Level.FINE : Level.WARNING, "BOLT PULL error", e);
      final String errorMsg = failureText(e, "Error fetching records");
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR), loggedClientMessage(errorMsg), e);
      // The failed stream can neither be pulled nor discarded any more: released now rather than held until the client RESETs
      // or disconnects. A PULL the admission gate does not start (issue #9518) ends here too, with the transient code
      closeStream(stream, "PULL failure");
      state = State.FAILED;
    } catch (final StackOverflowError e) {
      // The rows are evaluated here as they are read: a row that needs more stack than the thread has fails the stream, as it
      // does when it is the one the RUN read
      closeStream(stream, "PULL failure");
      answerStackExhausted("PULL");
    }
  }

  /**
   * Sends up to {@code n} rows (all of them when negative) of a stream whose rows the engine produces as they are read, and
   * answers the summary of the PULL. The rows are read and encoded a batch at a time under a slot of the query admission gate
   * (issue #9518), and written once the slot is back: the slot covers the engine's work, not the writes to the connection.
   * The rows read before a failure are written ahead of it.
   */
  private Map<String, Object> pullAdmitted(final BoltQueryStream stream, final long n) throws IOException {
    final List<byte[]> batch = new ArrayList<>();
    long count = 0;
    while (true) {
      try (final QueryAdmissionGate.Ticket ignored = QueryAdmissionGate.getInstance().admit()) {
        for (int bytes = 0; bytes < PULL_BATCH_BYTES && (n < 0 || count < n) && stream.hasMore(); count++) {
          final byte[] record = encode(new RecordMessage(nextRecordValues(stream)));
          batch.add(record);
          bytes += record.length;
        }
        // Under the slot: asking whether a row is left reads on, and the last batch releases the stream's engine resources
        if (count == n || !stream.hasMore())
          return pullSummary(stream);
      } finally {
        // The ticket is closed by the time this runs
        for (final byte[] record : batch)
          output.writeMessage(record, false);
        batch.clear();
      }
    }
  }

  /** The values of the next row of an engine-backed stream: the row RUN peeked first, then those of the result set. */
  private static List<Object> nextRecordValues(final BoltQueryStream stream) {
    final Result row;
    if (stream.firstResult != null) {
      row = stream.firstResult;
      stream.firstResult = null;
    } else
      row = stream.resultSet.next();
    return extractRecordValues(row, stream.fields);
  }

  /** The summary of a PULL: {@code has_more}, after the completion of the stream when it has no row left. */
  private Map<String, Object> pullSummary(final BoltQueryStream stream) {
    final boolean hasMore = stream.hasMore();
    final Map<String, Object> metadata = hasMore ? new LinkedHashMap<>() : completeStream(stream, "PULL completion");
    metadata.put("has_more", hasMore);
    return metadata;
  }

  /**
   * Handle DISCARD message - discard the next {@code n} records of the stream, or all of them with {@code n = -1}.
   * <p>
   * Bolt 4.0+ defines DISCARD n as the twin of PULL n (issue #11392): the stream stays open, and the answer says
   * {@code has_more = true}, while records remain past the ones discarded, so a following PULL or DISCARD reads on from
   * there. It used to discard every record whatever {@code n} said and close the stream, so a PULL after a partial DISCARD
   * failed the connection. The Java driver always sends {@code n = -1}, which is why its tests never saw it.
   */
  private void handleDiscard(final DiscardMessage discardMessage) throws IOException {
    // The rows skipped are evaluated as they are skipped: checked as a PULL is
    if (!authorizeOpenStreams())
      return;

    final BoltQueryStream stream = resolveStream(discardMessage.getQid());
    if (stream == null || !useStream(stream))
      return;

    final long n = discardMessage.getN();
    final boolean hasMore;
    try (final RunningQuery.Binding ignored = stream.bind()) {
      if (stream.syntheticResults != null) {
        final int size = stream.syntheticResults.size();
        stream.syntheticResults.subList(0, n < 0 ? size : (int) Math.min(n, size)).clear();
        hasMore = stream.hasMore();
      } else {
        // Skipping rows is the statement's work too, admitted as a PULL is (issue #9518), unless RUN holds the rows already
        try (final QueryAdmissionGate.Ticket ignoredSlot = stream.materialized ? null : QueryAdmissionGate.getInstance().admit()) {
          long count = 0;
          if (stream.firstResult != null && (n < 0 || count < n)) {
            stream.firstResult = null;
            count++;
          }
          if (stream.resultSet != null)
            while ((n < 0 || count < n) && stream.resultSet.hasNext()) {
              stream.resultSet.next();
              count++;
            }
          hasMore = stream.hasMore();
        }
      }
    } catch (final RuntimeException e) {
      // ANSWERED AS A FAILED PULL IS (issue #11392): A TIMEOUT, A RETRYABLE CONFLICT MET WHILE SKIPPING ROWS OR A DISCARD THE ADMISSION
      // GATE DOES NOT START (ISSUE #9518) KEEPS ITS CODE, AND THE STREAM GOES NOW, NOT AT THE CLIENT'S RESET
      LogManager.instance().log(this, isRetryableConflict(e) ? Level.FINE : Level.WARNING, "BOLT DISCARD error", e);
      final String errorMsg = failureText(e, "Error discarding records");
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.DATABASE_ERROR), loggedClientMessage(errorMsg), e);
      closeStream(stream, "DISCARD failure");
      state = State.FAILED;
      return;
    } catch (final StackOverflowError e) {
      // As in PULL: the rows skipped are evaluated as they are skipped
      closeStream(stream, "DISCARD failure");
      answerStackExhausted("DISCARD");
      return;
    }

    final Map<String, Object> metadata = hasMore ? new LinkedHashMap<>() : completeStream(stream, "DISCARD");
    metadata.put("has_more", hasMore);
    stream.suspend();
    sendSuccess(metadata);
  }

  /**
   * Closes a stream that has no record left, by PULL or by DISCARD alike, and answers the summary Neo4j sends with the
   * last SUCCESS of a stream: the query type, the time to the last record, the plan of an EXPLAIN / PROFILE (so a client
   * that DISCARDs instead of PULLing still gets {@code ResultSummary#plan()} / {@code #profile()}) and the update counters.
   * Read before the stream is released, which clears them. Leaves TX_STREAMING only once this connection has no other
   * stream still open.
   */
  private Map<String, Object> completeStream(final BoltQueryStream stream, final String phase) {
    final Map<String, Object> metadata = new LinkedHashMap<>();
    metadata.put("type", queryType(stream));
    metadata.put("t_last", (System.nanoTime() - stream.queryStartTime) / 1_000_000);
    // The database the statement ran on, which a driver exposes as ResultSummary.database() (issue #13681)
    if (database != null)
      metadata.put("db", database.getName());
    if (stream.planMetadata != null && stream.planMetadataKey != null)
      metadata.put(stream.planMetadataKey, stream.planMetadata);
    if (stream.resultSet != null) {
      // Computed eagerly when the write is materialized in the query plan, so valid however many rows were read
      final Optional<QueryStatistics> stats = stream.resultSet.getStatistics();
      if (stats.isPresent() && stats.get().containsUpdates())
        metadata.put("stats", BoltResultStats.toStatsMap(stats.get()));
    }
    // The summary that ends an auto-commit transaction carries its bookmark, as Neo4j's does (issue #11511); inside an explicit
    // transaction the COMMIT answers it
    if (!explicitTransaction)
      metadata.put("bookmark", generateBookmark());
    closeStream(stream, phase);
    return metadata;
  }

  /**
   * Handle BEGIN message - start explicit transaction.
   */
  private void handleBegin(final BeginMessage beginMessage) throws IOException {
    // Before the database is resolved and before the transaction is begun
    if (!acceptsNoUserToRunAs(beginMessage.getImpUser()))
      return;

    if (!acceptsBookmarks(beginMessage.getExtra()))
      return;

    // Get database from message if specified
    final String db = beginMessage.getDatabase();
    resolveRequestDatabase(db);

    if (!ensureDatabase()) {
      return;
    }

    try {
      database.begin();
      transactionOfImplicitType = isImplicitTransactionType(beginMessage.getExtra());
      declareBegunTransaction();
      explicitTransaction = true;
      nextQid = 0; // qids are numbered per explicit transaction
      // What session.executeRead and TransactionConfig.withTimeout send (issue #11392): enforced by RUN and COMMIT
      transactionReadOnly = isReadAccessMode(beginMessage.getExtra());
      final long timeoutMs = txTimeoutMillis(beginMessage.getExtra());
      transactionDeadlineNanos = timeoutMs > 0 ? deadlineNanos(timeoutMs) : 0L;
      transactionMetadata = txMetadata(beginMessage.getExtra());

      sendSuccess(Map.of());
      state = State.TX_READY;

    } catch (final Exception e) {
      // Attempt to rollback in case transaction was partially started
      try {
        if (database != null) {
          database.rollback();
        }
      } catch (final Exception rollbackError) {
        LogManager.instance().log(this, Level.WARNING, "Failed to rollback after BEGIN error", rollbackError);
      }
      final String errorMsg = failureText(e, "Transaction error");
      // Through the classifier, exactly as handleCommit does, with TRANSACTION_ERROR kept as the unclassified
      // fallback: opening a transaction can fail on an MVCC conflict, a lock timeout, a deadline or a security
      // refusal, and hand-coding TransactionNotFound for all of them told a driver's retry predicate that a
      // retryable conflict was a permanent client error (issue #7915).
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.TRANSACTION_ERROR), clientMessage(errorMsg, e), e);
      state = State.FAILED;
    }
  }

  /**
   * Handle COMMIT message - commit explicit transaction.
   */
  private void handleCommit() throws IOException {
    // A user revoked while the transaction was open must not be able to commit what it wrote before
    if (database != null && !authorizeDatabase(database.getName())) {
      rollbackExplicitTransaction();
      explicitTransaction = false;
      return;
    }

    // A transaction past the timeout BEGIN gave it is terminated, not committed (issue #11392): what it wrote goes, and the
    // client is told with the code a driver reads as "retry with a longer timeout if you want"
    if (transactionTimedOut()) {
      rollbackExplicitTransaction();
      sendFailure(BoltErrorCodes.TRANSACTION_TIMED_OUT_ERROR, TRANSACTION_TIMED_OUT_MESSAGE);
      state = State.FAILED;
      return;
    }

    try {
      if (database != null) {
        database.commit();
      }
      explicitTransaction = false;
      nextQid = 0; // the numbering is per transaction; BEGIN re-zeroes it too, this just keeps it uniform

      final Map<String, Object> metadata = new LinkedHashMap<>();
      metadata.put("bookmark", generateBookmark());

      sendSuccess(metadata);
      state = State.READY;

    } catch (final Exception e) {
      final String message = failureText(e, "Commit error");
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.TRANSACTION_ERROR), clientMessage(message, e), e);
      state = State.FAILED;
    }
  }

  /**
   * Handle ROLLBACK message - rollback explicit transaction.
   */
  private void handleRollback() throws IOException {
    try {
      closeAllStreams("ROLLBACK");
      if (database != null) {
        database.rollbackAllNested();
      }
      explicitTransaction = false;

      sendSuccess(Map.of());
      state = State.READY;

    } catch (final Exception e) {
      final String message = failureText(e, "Rollback error");
      // The third of the three transaction handlers, routed through the one classifier for the same reason the
      // other two are (issue #7915): closeAllStreams() and rollback() both raise engine exceptions, and a
      // timeout or a security refusal reported as TransactionNotFound is a diagnosis the caller cannot act on.
      sendExecutionFailure(classifyExecutionError(e, BoltErrorCodes.TRANSACTION_ERROR), clientMessage(message, e), e);
      state = State.FAILED;
    }
  }

  /**
   * Handle ROUTE message - return routing table for cluster-aware drivers.
   */
  private void handleRoute(final RouteMessage message) throws IOException {
    // A ROUTE that names a user to run as is refused like the RUN and the BEGIN that would follow it
    if (!acceptsNoUserToRunAs(message.getImpUser()))
      return;

    // The bookmarks of a ROUTE are parsed as those of a BEGIN or an auto-commit RUN are, and refused the same way (issue #13938). Before
    // anything else is asked of the message, as Neo4j decodes them with the message itself
    if (!acceptsBookmarkList(message.getBookmarks()))
      return;

    // Issue #12551: a node of a cluster that cannot take traffic yet (still starting, its HA layer not registered, out of
    // the cluster, its replication stopped) refuses the table instead of describing one. Before, a starting node had no
    // HA plugin yet and took the single-node branch below, naming ITSELF as the writer, and a driver that refreshed its
    // table there sent its writes to a node that had not caught up. A transient error is not fatal to discovery: the
    // driver asks the next router it knows.
    final String refusal = routeRefusalReason();
    if (refusal != null) {
      sendFailure(BoltErrorCodes.DATABASE_UNAVAILABLE_ERROR, "This node cannot serve a routing table: " + refusal);
      state = State.FAILED;
      return;
    }

    final Map<String, Object> rt = new LinkedHashMap<>();
    rt.put("ttl", server.getConfiguration().getValueAsLong(GlobalConfiguration.BOLT_ROUTING_TTL));
    rt.put("db", message.getDatabase() != null ? message.getDatabase() : helloDatabaseName);

    final List<Map<String, Object>> servers = new ArrayList<>();

    final HAServerPlugin ha = server.getHA();
    final HAServerPlugin.RoutingTable table = ha != null ?
        ha.getRoutingTable(HAServerPlugin.ROUTING_PROTOCOL.BOLT) : null;

    if (table != null) {
      // HA cluster with a known leader: the leader is the writer and a router, followers are readers and
      // routers. Writer and readers come from one leader snapshot, so they cannot disagree about the leader.
      final String writer = table.writer();
      final List<String> readers = table.readers();

      final List<String> routers = new ArrayList<>();
      routers.add(writer);
      routers.addAll(readers);

      servers.add(roleEntry(List.of(writer), "WRITE"));
      servers.add(roleEntry(readers.isEmpty() ? List.of(writer) : readers, "READ"));
      servers.add(roleEntry(routers, "ROUTE"));
    } else {
      // No usable routing table. Advertise this node using the actual bound Bolt port of this connection
      // rather than the global default.
      final String address = getBoltAddress(socket.getLocalPort());
      if (ha != null) {
        // HA is active but the cluster cannot name a writer to advertise: either no leader is known yet
        // (mid-election), or the leader's address cannot be told apart from a follower's because the nodes
        // share a host and no bolt: port was declared (issue #6183). Either way this node goes out as reader
        // and router only - never writer, since it may be a follower. The driver keeps reading and re-routes
        // after the TTL, receiving a writer once the cluster can name one, instead of sending a write to a
        // follower and getting an error.
        servers.add(roleEntry(List.of(address), "READ"));
        servers.add(roleEntry(List.of(address), "ROUTE"));
      } else {
        // True single-node deployment: this node is writer, reader, and router.
        servers.add(roleEntry(List.of(address), "WRITE"));
        servers.add(roleEntry(List.of(address), "READ"));
        servers.add(roleEntry(List.of(address), "ROUTE"));
      }
    }

    rt.put("servers", servers);

    sendSuccess(CollectionUtils.singletonMap("rt", rt));
  }

  /**
   * Why this node must not answer ROUTE, or {@code null} when it may (issue #12551). Only a node configured for high
   * availability refuses: other routers can answer for it, and the readiness it reads is the one {@code /api/v1/ready}
   * reads, so a node out of the Service is not a router either. HA is decided by the configuration, not by the plugin
   * being registered, because the plugin registers itself after the Bolt listener starts accepting connections. A
   * standalone server is the only router its clients have, so it keeps answering.
   */
  private String routeRefusalReason() {
    if (!server.isHARequested())
      return null;
    if (server.getHA() == null)
      return "high availability is configured but not active on this node yet";
    ServerControlPlane plane = controlPlane;
    if (plane == null)
      controlPlane = plane = new ServerControlPlane(server);
    return plane.notReadyReason();
  }

  /**
   * Builds a single ROUTE routing-table server entry pairing a list of client-reachable addresses with
   * a Bolt routing role (WRITE, READ, or ROUTE).
   */
  private static Map<String, Object> roleEntry(final List<String> addresses, final String role) {
    final Map<String, Object> entry = new LinkedHashMap<>();
    entry.put("addresses", addresses);
    entry.put("role", role);
    return entry;
  }

  /**
   * Ensure database is open and accessible.
   */
  /**
   * Whether {@code requestedDatabase} names a database other than the one this connection currently has open.
   * {@code "system"} and {@code "neo4j"} are Neo4j virtual names that map to this connection's current (default)
   * database, and an absent name means "keep the current one", so neither counts as a switch. Shared between the
   * in-transaction guard in {@link #handleRun} and {@link #ensureDatabase()} so the two cannot drift apart.
   */
  private boolean isDatabaseSwitch(final String requestedDatabase) {
    return database != null && database.isOpen()
        && requestedDatabase != null && !requestedDatabase.isEmpty()
        && !"system".equals(requestedDatabase) && !"neo4j".equals(requestedDatabase)
        && !database.getName().equals(requestedDatabase);
  }

  /**
   * Binds the database of a RUN or BEGIN. A request that names none must not inherit the database an earlier request on
   * this (pooled) connection named: it falls back to the HELLO/configured default, unless an explicit transaction is open,
   * which stays on the database BEGIN opened it on (issue #11381).
   */
  private void resolveRequestDatabase(final String requested) {
    if (requested != null && !requested.isEmpty()) {
      databaseName = requested;
      return;
    }
    if (explicitTransaction || Objects.equals(databaseName, helloDatabaseName))
      return;
    databaseName = helloDatabaseName;
    // isDatabaseSwitch() ignores an empty name, so drop the open database to force ensureDatabase() to resolve the default
    database = null;
  }

  private boolean ensureDatabase() throws IOException {
    if (database != null && database.isOpen()) {
      if (isDatabaseSwitch(databaseName)) {
        // Database name changed, need to switch
        database = null;
      } else {
        // Re-checked on every request that reuses the open database, not only on the one that opened it: LOGOFF/LOGON
        // keeps the connection, and with it the database the previous user had open, so the user bound NOW is the
        // one that has to be granted it. Past this check a user is always bound.
        if (!authorizeDatabase(database.getName()))
          return false;
        bindContextUser();
        return true;
      }
    }

    // Resolve the target database name, mapping virtual names to real databases
    String targetName = databaseName;
    if (targetName == null || targetName.isEmpty() || "system".equals(targetName) || "neo4j".equals(targetName)) {
      // "system" and "neo4j" are Neo4j virtual databases; map to default ArcadeDB database
      targetName = server.getConfiguration().getValueAsString(GlobalConfiguration.BOLT_DEFAULT_DATABASE);

      if (targetName == null || targetName.isEmpty()) {
        // If no default configured, use the first available database the user is granted, open or not (issue #11068)
        final Collection<String> databases = server.getAvailableDatabaseNames();
        if (databases.isEmpty()) {
          // Not a bad name - the caller named nothing - but a server with no database to fall back on, which is
          // also the state of a server still opening them. Transient, so the same connection succeeds once one
          // is there, rather than the generic DatabaseError that reads as "this server is broken" (issue #7874).
          sendFailure(BoltErrorCodes.DATABASE_UNAVAILABLE_ERROR, "No database available on this server");
          state = State.FAILED;
          return false;
        }
        targetName = null;
        if (user != null)
          for (final String name : databases)
            if (user.canAccessToDatabase(name)) {
              targetName = name;
              break;
            }
        if (targetName == null) {
          sendFailure(BoltErrorCodes.FORBIDDEN_ERROR, "No database on this server is accessible to the current user");
          state = State.FAILED;
          return false;
        }
      }
    }

    // Checked before the database is resolved, so a name the user is not granted is refused the same way whether
    // or not the database exists: the answer must not tell a user which databases the server hosts. Redundant for the
    // fallback just above, which only picks a granted database, and kept on purpose: this is the single check every
    // other way of naming a database (RUN, BEGIN, HELLO routing, the configured default) relies on.
    if (!authorizeDatabase(targetName))
      return false;

    try {
      database = server.getDatabaseForClient(targetName);
      if (database == null) {
        // Defensive, and knowingly so: the server resolves a missing name by THROWING - the catch below
        // classifies it - rather than by answering null, so this is the message a client is least likely to
        // see. It stays because the alternative to a null check here is an NPE on the isOpen() below, caught
        // by that same catch and reported as a generic database error: a worse answer for a condition that
        // would only arise if getDatabase()'s contract changed (PR #7939 review).
        sendFailure(BoltErrorCodes.DATABASE_NOT_FOUND_ERROR, "Database not found: " + targetName);
        state = State.FAILED;
        return false;
      }
      if (!database.isOpen()) {
        // Told apart from the arm above on purpose: a handle that exists but is closed is a database this server
        // HAS, so the name is right and the condition clears itself - the opposite advice to the one a client
        // acts on for DatabaseNotFound (issue #7874).
        database = null;
        sendFailure(BoltErrorCodes.DATABASE_UNAVAILABLE_ERROR, "Database not available: " + targetName);
        state = State.FAILED;
        return false;
      }
      // authorizeDatabase() above only lets a request through with a user bound
      final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.init((DatabaseInternal) database);
      ctx.setCurrentUser(user.getDatabaseUser(database));
      // Attach this connection's GQL session so SESSION statements and param merging can reach it.
      ctx.setQuerySession(session);
      return true;
    } catch (final Exception e) {
      // The database handle is dropped before the failure is reported: getDatabase() assigns the field before the
      // security/context work below it can throw, and leaving a half-initialised handle behind would let the next
      // request on this connection take ensureDatabase()'s already-open fast path.
      database = null;
      final String message = e.getMessage() != null ? e.getMessage() : "Unknown error";
      sendExecutionFailure(classifyDatabaseSelectionError(e),
          "Cannot open database: " + targetName + " - " + clientMessage(message, e), e);
      state = State.FAILED;
      return false;
    }
  }

  /**
   * Whether the user bound to this connection is granted {@code databaseName}, answering the client with a
   * {@code Forbidden} failure when it is not. Every database this connection serves is selected through here, as
   * the HTTP, gRPC, PostgreSQL, Redis and MongoDB listeners do: the deny-all user bound to an ungranted database
   * only rejects the operations routed through the engine's ACL, while this listener answers database and schema
   * listings itself. Fails closed on a connection with no authenticated user.
   * <p>
   * A refusal releases what the connection holds open - its result streams and its explicit transaction - so none of
   * it can be read from or committed afterwards.
   */
  private boolean authorizeDatabase(final String databaseName) throws IOException {
    if (user != null) {
      try {
        // The live principal, not the one bound at LOGON: a user deleted, re-passworded or stripped of the database
        // grant since then must not keep the access it had when it authenticated.
        user = server.getSecurity().revalidate(user);
      } catch (final ServerSecurityException e) {
        // Released before the handle is dropped: the streams and the explicit transaction of the revoked user must not outlive it.
        releaseOpenWork("revalidation");
        user = null;
        database = null;
        sendFailure(BoltErrorCodes.AUTHENTICATION_ERROR, "The credentials of this connection are no longer valid");
        state = State.FAILED;
        return false;
      }
    }
    if (user != null && user.canAccessToDatabase(databaseName))
      return true;
    return refuseDatabase("Access to database '" + databaseName + "' is not allowed");
  }

  /**
   * Answers a {@code Forbidden} failure for a connection that may not read the database it has bound, after releasing its
   * streams and its explicit transaction (see {@link #authorizeDatabase}).
   */
  private boolean refuseDatabase(final String message) throws IOException {
    releaseOpenWork("revalidation");
    sendFailure(BoltErrorCodes.FORBIDDEN_ERROR, message);
    state = State.FAILED;
    return false;
  }

  /**
   * Releases every result stream of this connection, then rolls back its explicit transaction: the streams first, as ROLLBACK
   * does, since they read from the transaction. The rollback runs whatever the release of a stream raised.
   */
  private void releaseOpenWork(final String phase) {
    try {
      closeAllStreams(phase);
    } finally {
      rollbackExplicitTransaction();
    }
  }

  /**
   * The check a RUN makes through {@link #ensureDatabase}, made again before a PULL or a DISCARD reads the rows of an open
   * stream: they are produced as they are pulled, long after the statement started, so the user bound to the connection
   * has to still be the one the server knows and still be granted the database. Refused, the streams and the explicit
   * transaction are released and the connection answers FAILURE. When it holds, the context of the database is rebound to the
   * current principal, so the checks made per record see its current groups.
   */
  private boolean authorizeOpenStreams() throws IOException {
    if (database == null)
      return refuseDatabase("No database is selected for this connection");
    if (!authorizeDatabase(database.getName()))
      return false;
    bindContextUser();
    return true;
  }

  /**
   * Binds the current user and the GQL session of this connection to the context of its open database. Updating the user on
   * the existing context is what makes a LOGOFF/LOGON re-authentication on the same connection, or a change of the user's
   * groups, reach the open transactions without disrupting them.
   */
  private void bindContextUser() {
    final DatabaseContext.DatabaseContextTL ctx =
        DatabaseContext.INSTANCE.getContextIfExists(((DatabaseInternal) database).getDatabasePath());
    if (ctx != null) {
      ctx.setCurrentUser(user.getDatabaseUser(database));
      // Attach this connection's GQL session so SESSION statements and param merging can reach it.
      ctx.setQuerySession(session);
    }
  }

  /**
   * Classify a failure to SELECT a database - the first thing RUN and BEGIN do, and so the first failure a Neo4j
   * driver meets - into a Bolt status code.
   * <p>
   * Kept apart from {@link #classifyExecutionError} because the question is a different one. That method asks
   * what went wrong while running a statement against a database that is already open; this one asks whether the
   * caller named a database this server does not have, named one it cannot serve right now, or is not allowed to
   * reach the one they named. All three used to answer {@code Neo.DatabaseError.General.UnknownError}, so a typo
   * in the {@code database} connection parameter - the most common Bolt misconfiguration there is - arrived at
   * the driver as an unexplained server fault it could not tell from a broken database (issue #7874).
   * <p>
   * The order of the arms is the answer's specificity, not the exception hierarchy's shape:
   * {@link DatabaseNotFoundException} extends {@link DatabaseNotAvailableException}, so the permanent verdict has
   * to be asked for first or it would be reported as the transient one and retried forever. Anything else is
   * handed to {@link #classifyExecutionError} with {@code DATABASE_ERROR} as the fallback, which is what turns a
   * permission denial into {@code Forbidden} instead of hiding it behind a generic open failure - and leaves a
   * genuine open failure (corruption, an I/O error) as the {@code DatabaseError} it really is.
   */
  static String classifyDatabaseSelectionError(final Throwable error) {
    if (CauseChain.contains(error, DatabaseNotFoundException.class))
      return BoltErrorCodes.DATABASE_NOT_FOUND_ERROR;
    // Present but not serveable: closed, dropped under a resolved handle, or a directory an interrupted HA
    // snapshot install left mid-swap. Each clears itself without the caller changing anything.
    if (CauseChain.contains(error, DatabaseNotAvailableException.class)
        || CauseChain.contains(error, DatabaseIsClosedException.class))
      return BoltErrorCodes.DATABASE_UNAVAILABLE_ERROR;
    // ServerSecurityException does not extend java.lang.SecurityException, so ErrorCategory - which lives in the
    // engine and cannot see the server's type - never classifies it. Asked here rather than added there: this is
    // the one path on which that server-side refusal reaches a Bolt client, and reporting it as a database fault
    // is the same wrong diagnosis with a worse consequence, since it reads as "retry against another node".
    if (CauseChain.contains(error, ServerSecurityException.class))
      return BoltErrorCodes.FORBIDDEN_ERROR;
    return classifyExecutionError(error, BoltErrorCodes.DATABASE_ERROR);
  }

  /**
   * Narrows the rows of {@code SHOW DATABASES <name>} to the database it names, as {@code SHOW DATABASES WHERE name = <name>} would
   * (issue #14061), and refuses text after the keywords that is no name, which {@link #handleSystemQuery} answered as the whole
   * listing. The tail of the command is applied to the rows that are left. Any other system query is not touched.
   */
  private void applyShowDatabasesTarget(final String query, final Map<String, Object> params, final BoltQueryStream stream) {
    if (stream.syntheticResults == null || !BoltSystemProcedures.isShowDatabasesQuery(BoltSystemProcedures.normalize(query)))
      return;
    final String named = ShowCommandTail.namedDatabase(database, query, params);
    // The name is compared as spelled, the way the server looks a database up by name. The rows are the mutable list the listing built
    if (named != null)
      stream.syntheticResults.removeIf(row -> !named.equals(row.getFirst()));
  }

  /**
   * Applies a system query's {@code YIELD}/{@code WHERE} tail to the rows {@link #handleSystemQuery} produced.
   * <p>
   * Every intercepted command goes through here, not just {@code SHOW DATABASES}: the tail belongs to the
   * openCypher {@code SHOW}/{@code CALL} grammar, so a command answered from the server rather than from a query
   * plan has to honour it or silently answer a different question - which is what issue #7946 reports. The rows
   * are filtered by the openCypher engine itself, so the predicate means here exactly what it means in a query
   * (see {@link ShowCommandTail}), including the client's own parameters.
   * <p>
   * A command with no tail - by far the common case - costs one lexer pass and nothing else.
   * <p>
   * A tail is a query of the engine, so it runs as the statements of the normal path do: after the admission gate, listed
   * with the running statements where it can be terminated, and under the time budget of the statement.
   */
  private void applySystemQueryTail(final String query, final Map<String, Object> params, final BoltQueryStream stream,
      final long statementTimeoutMs) {
    if (stream.syntheticResults == null || stream.fields == null || !ShowCommandTail.hasTail(query))
      return;

    final ShowCommandTail.Table table;
    try (final QueryAdmissionGate.Ticket admission = QueryAdmissionGate.getInstance().admit();
        final RunningQuery runningQuery = server.getRunningQueries().open(database.getName(), user != null ? user.getName() : null,
            "bolt", null, null, RunningQuery.Client.of(connectionId, socket.getRemoteSocketAddress()))) {
      runningQuery.setStatement("opencypher", query);
      try (final RunningQuery.Binding binding = runningQuery.bind()) {
        publishStatementTimeout(statementTimeoutMs);
        table = ShowCommandTail.apply(database, query, stream.fields, stream.syntheticResults, params, stream.syntheticDefaultFields);
      } finally {
        CommandTimeoutOverride.clear();
      }
    }

    stream.fields = table.fields();
    stream.syntheticDefaultFields = null;
    // Copied into a list PULL may consume destructively: it removes each row as it sends it.
    stream.syntheticResults = new ArrayList<>(table.rows());
  }

  /**
   * Publishes the budget the statement about to run may take, on this thread, for the engine to enforce on it: the earlier of
   * the statement's own ({@code tx_timeout}, or what is left of the explicit transaction's) and the database's
   * {@code arcadedb.command.timeout}, as for Postgres statement_timeout. Does nothing for a statement with no budget of its own.
   * The caller clears it when the statement's work is over.
   */
  private void publishStatementTimeout(final long statementTimeoutMs) {
    if (statementTimeoutMs > 0) {
      final long databaseTimeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMAND_TIMEOUT);
      CommandTimeoutOverride.set(databaseTimeout > 0 ? Math.min(databaseTimeout, statementTimeoutMs) : statementTimeoutMs);
    }
  }

  /**
   * Handles known Neo4j system queries (e.g., dbms.components, SHOW DATABASES).
   * Returns true if the query was handled as a system query - populating {@code stream} with the synthetic
   * fields and rows to serve - false if it should be executed normally.
   */
  private boolean handleSystemQuery(final String query, final BoltQueryStream stream, final Map<String, Object> txMetadata)
      throws IOException {
    final String normalized = BoltSystemProcedures.normalize(query);

    final BoltSystemProcedures.Served system = BoltSystemProcedures.serveSystemProcedure(database, normalized);
    if (system != null) {
      // CALL dbms.components() / dbms.info() / db.ping() / dbms.clientConfig(): answered from CypherProcedureRegistry, the same
      // entries the engine runs for these calls in any other position and over HTTP and gRPC (issue #13719). A null answer
      // means the call carries arguments, which the engine reports as the arity error it reports for every other client.
      stream.fields = system.fields();
      stream.syntheticResults = system.rows();
      return true;

    } else if (BoltSystemProcedures.isShowDatabasesQuery(normalized) || BoltSystemProcedures.isSystemCall(normalized, "dbms.showdatabase")
        || BoltSystemProcedures.isSystemCall(normalized, "dbms.listdatabases")) {
      // SHOW DATABASES or CALL dbms.listDatabases()
      stream.fields = List.of("name", "type", "aliases", "access", "address", "role",
          "writer", "requestedStatus", "currentStatus", "statusMessage", "default", "home",
          "constituents");
      stream.syntheticResults = new ArrayList<>();
      // Narrowed to the databases the user is granted, as every other listener lists them. filterAuthorizedDatabases()
      // reads a null user as "security disabled"; it cannot be null here, because ensureDatabase() already refused
      // this request through authorizeDatabase() had no user been bound.
      // The port this connection reached, as the routing table advertises: the configured one may be 0, which asks
      // the operating system for a free port and is not an address anyone can dial (issue #8209)
      // Open or not (issue #11068): the next request opens one closed for idleness or not opened at startup
      for (final String dbName : ServerControlPlane.filterAuthorizedDatabases(user, server.getAvailableDatabaseNames())) {
        stream.syntheticResults.add(List.of(dbName, "standard", List.of(), "read-write",
            getBoltAddress(socket.getLocalPort()), "primary",
            true, "online", "online", "", dbName.equals(database != null ? database.getName() : ""), false,
            List.of()));
      }
      // Also add the virtual "system" database entry
      stream.syntheticResults.add(List.of("system", "system", List.of(), "read-write",
          getBoltAddress(socket.getLocalPort()), "primary",
          false, "online", "online", "", false, false, List.of()));
      return true;

    } else if (normalized.startsWith("show current user")) {
      // SHOW CURRENT USER
      stream.fields = List.of("user", "roles", "passwordChangeRequired", "suspended", "home");
      stream.syntheticResults = new ArrayList<>();
      final List<Object> userRecord = new ArrayList<>(5);
      userRecord.add(user != null ? user.getName() : "anonymous");
      userRecord.add(currentUserRoles());
      // ArcadeDB has neither a forced password change nor a suspended account, so false is the true answer for both
      userRecord.add(false);
      userRecord.add(false);
      userRecord.add(null); // home database (null = use default)
      stream.syntheticResults.add(userRecord);
      return true;

    } else if (BoltSystemProcedures.isSystemCall(normalized, "dbms.showcurrentuser")) {
      // CALL dbms.showCurrentUser(): the procedure is not the SHOW CURRENT USER command and does not answer its columns. Neo4j's
      // yields exactly (username, roles, flags), which is what a client names in its YIELD (issue #13921) and what SHOW PROCEDURES
      // lists for it, from the same constant
      stream.fields = BoltSystemProcedures.CURRENT_USER_PROCEDURE_COLUMNS;
      stream.syntheticResults = new ArrayList<>();
      final List<Object> userRecord = new ArrayList<>(3);
      userRecord.add(user != null ? user.getName() : "anonymous");
      userRecord.add(currentUserRoles());
      // The flags Neo4j lists are password_change_required and is_suspended: ArcadeDB has neither state, so none is set
      userRecord.add(List.of());
      stream.syntheticResults.add(userRecord);
      return true;

    } else if (BoltSystemProcedures.isSystemCall(normalized, "tx.getmetadata")) {
      // CALL tx.getMetaData - the tx_metadata the open transaction was begun with, or the auto-commit statement was sent with (issue #13682)
      stream.fields = List.of("metadata");
      stream.syntheticResults = new ArrayList<>();
      stream.syntheticResults.add(List.of(txMetadata));
      return true;

    // dbms.components, dbms.info, db.ping and dbms.clientConfig are registry procedures (#13719): the engine answers them
    } else if (BoltSystemProcedures.isShowRoutinesQuery(normalized)) {
      // SHOW PROCEDURES / SHOW [ALL | BUILT IN | USER DEFINED] FUNCTIONS: the rows are the engine's, from its registries (#13541), plus
      // the dbms.* and db.ping calls this layer answers itself. Served here rather than run as a query so the columns are reported
      // when no row comes back, as Neo4j drivers expect; the tail is applied below like on every other SHOW
      final ShowCommandTail.Table table = CypherRoutineCommands.untailedTable((DatabaseInternal) database, query);
      if (table == null)
        return false;
      stream.fields = table.fields();
      stream.syntheticDefaultFields = table.defaultFields();
      stream.syntheticResults = BoltSystemProcedures.withBoltProcedures(table.fields(), table.rows());
      return true;

    } else if (BoltSystemProcedures.isSchemaProcedureQuery(normalized)) {
      // CALL db.labels() / db.relationshipTypes() / db.propertyKeys(), plus the combined UNION form Neo4j
      // Desktop sends. Answered from CypherProcedureRegistry, so the Bolt wire and the native Cypher CALL
      // path run the very same procedure and cannot drift apart (issue #6151). A null answer means the call
      // is not ours to serve - it carries arguments the registry entries do not accept - so it falls through
      // to the engine, which reports the same arity error it reports for any other client.
      final BoltSystemProcedures.Served served = BoltSystemProcedures.serveSchemaProcedure(database, normalized);
      if (served == null)
        return false;
      stream.fields = served.fields();
      stream.syntheticResults = served.rows();
      return true;

    } else if (normalized.startsWith("show ") && (normalized.contains(" index") || normalized.contains(" constraint"))) {
      // SHOW [type] INDEXES / SHOW [kind] CONSTRAINTS: the rows are the engine's (#9706), so a constraint is listed by the
      // name DROP CONSTRAINT takes whichever protocol asks. Served here rather than run as a query so the columns are
      // reported when no row comes back, as Neo4j drivers expect; the tail is applied below like on every other SHOW
      final ShowCommandTail.Table table = CypherSchemaCommands.untailedTable((DatabaseInternal) database, query);
      if (table == null)
        return false;
      stream.fields = table.fields();
      stream.syntheticDefaultFields = table.defaultFields();
      stream.syntheticResults = new ArrayList<>(table.rows());
      return true;

    } else if (BoltSystemProcedures.isSystemCall(normalized, "dbms.licenseagreementdetails")) {
      // CALL dbms.licenseAgreementDetails() - return empty/default
      stream.fields = List.of("name", "status", "version");
      stream.syntheticResults = new ArrayList<>();
      stream.syntheticResults.add(List.of("ArcadeDB", "active", "community"));
      return true;
    }

    return false;
  }

  /**
   * The roles column of {@code SHOW CURRENT USER}: the groups the connection's user holds on the database the connection is bound
   * to, sorted, so ArcadeDB's {@code admin} group is Neo4j's {@code admin} role and every other group keeps its own name. It was
   * the constant {@code ["admin"]}, which told every Neo4j tool that every principal, down to one granted read access to a single
   * type, was an administrator (issue #10766). Informational only: the engine's own access checks never read it.
   */
  private List<String> currentUserRoles() {
    if (user == null || database == null)
      return List.of();
    final String[] groups = user.getDatabaseUser(database).getGroups();
    if (groups == null || groups.length == 0)
      return List.of();
    final String[] sorted = groups.clone();
    Arrays.sort(sorted);
    return List.of(sorted);
  }

  /**
   * Extract field names from result set by peeking at the first result.
   * The first result is buffered and will be returned first during PULL.
   * <p>
   * For single-element results (e.g., RETURN n), the projection name is stored
   * in metadata by FinalProjectionStep and used here to preserve field names.
   */
  private List<String> extractFieldNames(final ResultSet resultSet, final BoltQueryStream stream, final String query) {
    if (resultSet == null) {
      return List.of();
    }

    // Peek at first result to get field names
    if (resultSet.hasNext()) {
      stream.firstResult = resultSet.next();
      stream.firstRecordTime = System.nanoTime(); // Capture time when first record is available

      // Check if this is an unwrapped element with a projection name in metadata
      // This happens for queries like "MATCH (n) RETURN n" where the vertex is
      // returned directly but we need to preserve the field name "n" for Bolt protocol
      if (stream.firstResult.isElement()) {
        final Object projectionName = stream.firstResult.getMetadata(PROJECTION_NAME_METADATA);
        if (projectionName instanceof String name) {
          return List.of(name);
        }
      }

      final Set<String> propertyNames = stream.firstResult.getPropertyNames();
      return propertyNames != null ? new ArrayList<>(propertyNames) : List.of();
    }

    // No row to read the names from: the statement declares them (its RETURN items, the variables in scope of a RETURN *, the
    // yielded fields of a standalone CALL), as Neo4j announces them for a zero-row result and every column-driven client
    // (result.keys(), Browser tables) reads them (issues #11386, #11543). Asked only here, so a result with rows pays nothing
    // for it
    return declaredFieldNames(query);
  }

  /**
   * The columns the statement declares, or none when it declares none it can name without running: a write with no RETURN, a
   * CALL of a procedure the engine does not know without an explicit YIELD, or a statement the cached parse cannot give back (it
   * ran, so that would only be a statement the engine reads differently from the Cypher parser, which is no reason to fail a
   * query that succeeded).
   */
  private List<String> declaredFieldNames(final String query) {
    try {
      final List<String> declared = OpenCypherQueryEngine.declaredColumns((DatabaseInternal) database, query);
      return declared != null ? declared : List.of();
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.FINE, "BOLT could not read the declared columns of: %s", e, query);
      return List.of();
    }
  }

  /**
   * Extract values from a result for sending as a BOLT RECORD.
   * Handles both projection results and element results.
   * <p>
   * For element results (e.g., RETURN n where n is a vertex), the whole element
   * is returned as a single value, converted to BoltNode/BoltRelationship.
   */
  // Package-private and static for Issue12582BoltOnePassPropertiesTest: it reads no state of the executor
  static List<Object> extractRecordValues(final Result result, final List<String> fields) {
    final List<Object> values = new ArrayList<>(fields.size());

    // Check if this is an unwrapped element result
    // (single vertex/edge returned directly from RETURN clause)
    if (result.isElement() && result.getMetadata(PROJECTION_NAME_METADATA) != null) {
      // Return the element as a single value
      values.add(BoltStructureMapper.toPackStreamValue(result.getElement().orElse(null)));
    } else if (result.isElement()) {
      // A row backed by a record: its properties are read in one pass, not one walk of the record per field (issue #12582)
      // A field the map does not hold that names an attribute (@in, @out of an edge) is not a property the record stores:
      // the row answers it as it always did
      final Map<String, Object> properties = ResultInternal.propertiesOf(result);
      for (final String field : fields) {
        final Object value = properties.containsKey(field) || !field.startsWith("@") ? properties.get(field) : result.getProperty(field);
        values.add(BoltStructureMapper.toPackStreamValue(value));
      }
    } else {
      // Standard projection result - extract each field
      for (final String field : fields) {
        final Object value = result.getProperty(field);
        values.add(BoltStructureMapper.toPackStreamValue(value));
      }
    }

    return values;
  }

  /**
   * The parsed statement, read from the statement cache the execution that follows uses too, or {@code null} when the analysis
   * itself failed (a statement that does not parse, for one), which the caller runs as a write to be safe - except in READ access
   * mode, where it is run as a read so the engine reports what is wrong with it rather than a write refusal it may not deserve
   * (issue #11392). An empty query is a read.
   */
  private CypherStatement analyzeStatement(final String query) {
    if (query == null || query.isEmpty())
      return EMPTY_STATEMENT;

    try {
      return ((DatabaseInternal) database).getCypherStatementCache().getParameterized(query).statement().statement();
    } catch (final Exception e) {
      // Log at FINE level to avoid spam for complex but valid queries
      LogManager.instance().log(this, Level.FINE,
          "Query analysis failed for: " + (query.length() > 100 ? query.substring(0, 100) + "..." : query) +
              " - assuming write operation", e);
      return null;
    }
  }

  /**
   * The summary's query type, as Neo4j's planner answers it (issue #11972): {@code s} for a schema statement (index and constraint
   * DDL), {@code r} for a statement that writes nothing, and for a write {@code rw} when it returns columns and {@code w} when it
   * returns none. The columns are the ones announced to the client, which a zero-row result takes from the statement's RETURN
   * or YIELD, so a write whose MATCH found nothing is still {@code rw}.
   */
  private static String queryType(final BoltQueryStream stream) {
    if (stream.schemaOperation)
      return "s";
    if (!stream.writeOperation)
      return "r";
    return stream.fields != null && !stream.fields.isEmpty() ? "rw" : "w";
  }

  /**
   * Generate a bookmark for the current transaction. Strictly increasing across the server, so two transactions that finish in the
   * same millisecond (an auto-commit pair, which a client chains through {@code Session.lastBookmarks()}) never share one.
   */
  private static String generateBookmark() {
    // A lambda that captures nothing is one shared instance: no allocation per call, on the path of every completed statement
    return BOOKMARK_PREFIX + LAST_BOOKMARK.accumulateAndGet(System.currentTimeMillis(), (last, now) -> Math.max(last + 1, now));
  }

  /**
   * Build a Bolt plan map (matches the Plan / ProfilePlan structure expected by
   * {@code org.neo4j.driver.summary.ResultSummary#plan()} / {@code #profile()}).
   * The map has keys: {@code operatorType}, {@code identifiers}, {@code args},
   * and {@code children}. We do not currently produce a true operator tree from
   * the OpenCypher engine output: instead we synthesize a single root node and
   * embed the textual plan plus the column list under {@code args}, which is
   * what every Neo4j driver consumes verbatim.
   */
  private Map<String, Object> buildPlanMetadata(final ResultSet resultSet, final boolean profileMode) {
    if (resultSet == null)
      return null;

    final ExecutionPlan plan = resultSet.getExecutionPlan().orElse(null);
    if (plan == null)
      return null;

    final Map<String, Object> args = new LinkedHashMap<>();
    final String prettyPrint = plan.prettyPrint(0, 2);
    if (prettyPrint != null && !prettyPrint.isEmpty())
      args.put("string-representation", prettyPrint);

    if (profileMode) {
      // PROFILE plans expose per-step counters via ExecutionStep; surface a flat list
      // alongside the textual representation so DBaaS-style introspection still works.
      final List<ExecutionStep> steps = plan.getSteps();
      if (steps != null && !steps.isEmpty()) {
        final List<String> stepNames = new ArrayList<>(steps.size());
        for (final ExecutionStep step : steps)
          stepNames.add(step.getClass().getSimpleName());
        args.put("steps", stepNames);
      }
    }

    // Neo4j's plan is a tree whose root is ProduceResults, and that operator's Details argument names what the statement returns: tools read it
    // to learn the identifier of a query (issue #13874). The engine's own plan is the child, with the textual representation both carry.
    final Map<String, Object> engine = new LinkedHashMap<>();
    engine.put("operatorType", profileMode ? "ArcadeDB.OpenCypher.ProfilePlan" : "ArcadeDB.OpenCypher.Plan");
    engine.put("identifiers", List.<String>of());
    engine.put("args", new LinkedHashMap<>(args));
    engine.put("children", List.<Map<String, Object>>of());

    final Map<String, Object> root = new LinkedHashMap<>();
    root.put("operatorType", PRODUCE_RESULTS);
    // Placeholder: the caller overwrites this with the query's own column list once it is known (the map keeps
    // the key's position). The plan has to be captured before the EXPLAIN rows are drained, i.e. before the
    // columns can be read off the result set.
    root.put("identifiers", List.<String>of());
    root.put("args", args);
    root.put("children", List.of(engine));

    if (profileMode) {
      // ProfilePlan inherits Plan and adds dbHits/rows/pageCacheHits/etc. We do not yet
      // collect per-operator stats, so report 0 instead of leaving the fields absent —
      // some drivers (e.g. neo4j-go-driver) check field presence and would otherwise
      // surface "no profile" even though we returned one.
      for (final Map<String, Object> operator : List.of(root, engine)) {
        operator.put("dbHits", 0L);
        operator.put("rows", 0L);
        operator.put("pageCacheMisses", 0L);
        operator.put("pageCacheHits", 0L);
        operator.put("pageCacheHitRatio", 0.0d);
        operator.put("time", 0L);
      }
    }
    return root;
  }

  private static final String PRODUCE_RESULTS = "ProduceResults";

  /**
   * Puts the columns of the statement into its plan: the identifiers of every operator, and the {@code Details} of the root, the text
   * Neo4j writes there: the names separated by a comma, each in backticks when it is not a plain identifier ({@code `p.name`, `p.age`}).
   */
  @SuppressWarnings("unchecked")
  static void fillPlanColumns(final Map<String, Object> root, final List<String> columns) {
    root.put("identifiers", columns);
    final StringBuilder details = new StringBuilder();
    for (final String column : columns) {
      if (details.length() > 0)
        details.append(", ");
      details.append(column.matches("[A-Za-z_][A-Za-z0-9_]*") ? column : "`" + column.replace("`", "``") + "`");
    }
    ((Map<String, Object>) root.get("args")).put("Details", details.toString());
    for (final Map<String, Object> child : (List<Map<String, Object>>) root.get("children"))
      child.put("identifiers", columns);
  }

  /**
   * Drain (without sending) all remaining rows of the supplied result set so that
   * subsequent {@code hasNext()} returns false. Does not close: the existing PULL
   * completion path closes the result set after streaming. Used for EXPLAIN, where
   * the engine emits a synthetic row carrying the plan that the Bolt client should
   * not see as a record (Neo4j EXPLAIN returns zero records).
   */
  private void drainResultSet(final ResultSet resultSet) {
    if (resultSet == null)
      return;
    try {
      while (resultSet.hasNext())
        resultSet.next();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Failed to drain ResultSet for EXPLAIN", e);
    }
  }

  /**
   * Authenticate user with provided credentials.
   *
   * @param principal   the username
   * @param credentials the password
   *
   * @return true if authentication succeeded, false otherwise (failure already sent)
   *
   * @throws IOException if sending failure message fails
   */
  private boolean authenticateUser(final String principal, final String credentials) throws IOException {
    // A LOGON is accepted from READY too (re-authentication on a pooled connection without a LOGOFF), so the connection may
    // hold a principal already. It is dropped before the attempt and bound again only from a successful one: a refused attempt
    // to switch identity must leave NO identity in force, or the RESET a pool sends before reusing the connection would bring
    // it back to READY serving the previous user. "Authentication did not succeed" always means no principal and the bounded
    // pre-authentication read timeout armed, as LOGOFF leaves it.
    final boolean wasAuthenticated = user != null;
    if (wasAuthenticated)
      // The transaction of the connection ends before the principal changes
      rollbackExplicitTransaction();
    user = null;
    // Same for the GQL session parameters: an attempt to change identity, successful or not, starts from an empty session
    session.reset();

    ServerSecurityUser authenticated = null;
    if (principal != null && credentials != null)
      try {
        authenticated = server.getSecurity().authenticate(principal, credentials, databaseName);
      } catch (final ServerSecurityException e) {
        // refused: answered below with the same sanitized message as a missing user, to avoid information disclosure
      }

    if (authenticated == null) {
      if (wasAuthenticated)
        markUnauthenticated();
      sendFailure(BoltException.AUTHENTICATION_ERROR, principal == null || credentials == null ? "Missing credentials" : "Authentication failed");
      state = State.FAILED;
      return false;
    }

    user = authenticated;
    markAuthenticated();
    return true;
  }

  /**
   * Lifts the pre-authentication read timeout (issue #5978, mirroring RedisNetworkExecutor.markAuthenticated
   * from #5912): an authenticated BOLT client is expected to keep a long-lived, often idle connection open
   * between requests, so the bounded handshake/auth window armed by {@link #negotiateTransport()} must not
   * keep applying past a successful HELLO/LOGON.
   */
  private void markAuthenticated() {
    releasePreAuthTicket();
    applyReadLimits(false);
    try {
      socket.setSoTimeout(0);
    } catch (final SocketException e) {
      // setSoTimeout() only throws on an already-broken/closed socket: there is nothing left to hold open in
      // that case, so logging and moving on - rather than failing the whole authentication - is safe. The
      // connection dies on its next read/write either way.
      LogManager.instance().log(this, Level.FINE, "BOLT unable to lift the idle read timeout after authentication", e);
    }
  }

  /**
   * Bounds what the next messages are read against: the configured limits once the connection has authenticated, and the smaller
   * one of {@link BoltChunkedInput#PRE_AUTH_MAX_MESSAGE_SIZE} and them until it has - which is also what a LOGOFF takes it back to.
   * Both layers follow the same rule, the WebSocket frames under the chunked messages included.
   */
  private void applyReadLimits(final boolean preAuthentication) {
    if (input != null)
      input.setPreAuthentication(preAuthentication);
    if (webSocketInput != null)
      webSocketInput.setPreAuthentication(preAuthentication);
  }

  /**
   * (Re-)arms the bounded pre-authentication read timeout (issue #5978, mirroring
   * RedisNetworkExecutor.markUnauthenticated from #5912): a connection that authenticated once has its
   * timeout lifted to infinite by {@link #markAuthenticated()}. If it then sends LOGOFF, {@code user} goes
   * back to null - and without this, the infinite timeout would stay in place, breaking the invariant that
   * "unauthenticated" always implies the bounded handshake timeout applies.
   */
  /** Whether the connection has not authenticated yet: what it sends is under the control of a peer that proved nothing. */
  private boolean isPreAuthentication() {
    return preAuthTicket != null && preAuthTicket.isPreAuthentication();
  }

  /**
   * Logs what the peer sent wrong at WARNING, through the listener's bounded log while the connection has not authenticated
   * ({@link PreAuthConnectionGate.Ticket#logProtocolError}): a record per connection, let alone a stack trace, would let a peer
   * that proved nothing write the server log at the rate it can open connections. {@code message} is a format pattern.
   */
  private void logPeerError(final String message, final Object... args) {
    if (preAuthTicket != null)
      preAuthTicket.logProtocolError(this, message, args);
    else
      LogManager.instance().log(this, Level.WARNING, message, args);
  }

  private void markUnauthenticated() {
    applyReadLimits(true);
    final int handshakeTimeout = server.getConfiguration().getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
    try {
      socket.setSoTimeout(Math.max(handshakeTimeout, 0));
    } catch (final SocketException e) {
      // As in markAuthenticated(): setSoTimeout() only throws on an already-broken/closed socket, so there is
      // no live connection left for the un-restored timeout to matter on.
      LogManager.instance().log(this, Level.FINE, "BOLT unable to restore the idle read timeout after LOGOFF", e);
    }
  }

  /**
   * Send a SUCCESS response message.
   */
  private void sendSuccess(final Map<String, Object> metadata) throws IOException {
    final SuccessMessage success = new SuccessMessage(metadata);
    sendMessage(success);
  }

  /**
   * The text a FAILURE carries for a failure the ENGINE raised: the message, or, in production mode, the placeholder
   * every surface uses ({@link ArcadeDBServer#CONCEALED_ERROR_MESSAGE}), with the detail written to the server log. The
   * Neo4j status code beside it is what a driver acts on and stays. A duplicated key's message carries the stored key
   * values, and before issue #8749 Bolt sent it in every mode. Text this executor words itself (a protocol state, a
   * refused credential, a database name) does not go through here.
   */
  private String clientMessage(final String message, final Throwable cause) {
    return clientMessage(message, cause, null);
  }

  /**
   * {@link #clientMessage(String, Throwable)} for the failure of {@code statement}, the text a RUN handed the engine: the refusal of
   * that statement at compilation (a syntax error, an unknown function or procedure, an undefined variable) is answered in full in
   * every mode (issue #15765). It names the client's own text, which is what it needs to fix it.
   */
  private String clientMessage(final String message, final Throwable cause, final String statement) {
    return ErrorConcealment.clientMessage(ErrorConcealment.isConcealing(server, cause, statement), this, "BOLT", message, cause);
  }

  /** {@link #withLeaderRedirect(String, Throwable, HAServerPlugin)} against this server's cluster view. */
  private String withLeaderRedirect(final String text, final Throwable error) {
    return withLeaderRedirect(text, error, server.getHA());
  }

  /**
   * {@code text}, followed by where the leader is when {@code error} is a follower's refusal that names one - the
   * failure {@link #classifyExecutionError} answers with NotALeader (issue #9845). The status code tells a routing
   * driver to re-route; the address is what a direct ({@code bolt://}) client or an operator reading the log has to
   * act on, and before this both were dropped. The Bolt address from the routing table is named when the cluster
   * resolves one, else the address the refusal carries.
   * <p>
   * Appended to the text AFTER concealment, as the gRPC transport does: the address is one the cluster put there,
   * not engine detail, and it is the only thing that makes the refusal actionable.
   */
  static String withLeaderRedirect(final String text, final Throwable error, final HAServerPlugin ha) {
    final ServerIsNotTheLeaderException refusal = ServerIsNotTheLeaderException.redirectIn(error);
    if (refusal == null)
      return text;
    // One routing-table read: a concurrent election cannot make the address named here disagree with itself
    final HAServerPlugin.RoutingTable routing = ha != null ? ha.getRoutingTable(HAServerPlugin.ROUTING_PROTOCOL.BOLT) : null;
    final String boltLeader = routing != null ? routing.writer() : null;
    if (boltLeader != null && !boltLeader.isBlank())
      return text + ". Reconnect to the leader at '" + ServerIsNotTheLeaderException.wireSafe(boltLeader) + "' (Bolt address) and retry";
    // What the refusal carries is the leader's HTTP address (or its server name), not a Bolt endpoint: say so
    return text + ". " + refusal.leaderSentence() + " (HTTP address; use its Bolt port). Retry there";
  }

  /** {@link #clientMessage} for a failure the handler has already logged with its stack trace: nothing is logged twice. */
  private String loggedClientMessage(final String message) {
    return ErrorConcealment.loggedClientMessage(ErrorConcealment.isConcealing(server), message);
  }

  /** {@link #loggedClientMessage(String)} for the failure of {@code statement}: see {@link #clientMessage(String, Throwable, String)}. */
  private String loggedClientMessage(final String message, final Throwable cause, final String statement) {
    return ErrorConcealment.loggedClientMessage(ErrorConcealment.isConcealing(server, cause, statement), message);
  }

  /**
   * Send a FAILURE response message.
   */
  private void sendFailure(final String code, final String message) throws IOException {
    final FailureMessage failure = new FailureMessage(code, message);
    sendMessage(failure);
  }

  /**
   * Send the FAILURE for a caught {@code error}: {@code text}, followed by where the leader is when the error is a
   * follower's refusal that names one (issue #9845). Every arm that reports an exception whose code a {@code classify*}
   * method decided goes through here rather than through {@link #sendFailure}, so the code and the redirect cannot be
   * wired apart: a classifier that answers NotALeader without the address leaves a {@code bolt://} client nothing to
   * reconnect to. Before issue #9870 each of seven arms appended the redirect by hand, and a new arm could skip it.
   */
  private void sendExecutionFailure(final String code, final String failureText, final Throwable error) throws IOException {
    // A concealing server sends no engine text, the refusal's own sentence included
    final String text = ErrorConcealment.isConcealing(server) ?
        failureText :
        procedureCallFailedText(code, withUnavailableReason(uniquenessViolationText(code, failureText, error, database), error), error);
    sendFailure(code, withLeaderRedirect(text, error));
  }

  /**
   * {@code text}, or the text Neo4j with APOC puts on a failed call when {@code code} is ProcedureCallFailed, which clients decode
   * (issue #13560; the message of the guard stays the engine's on every other protocol). Decided by the code
   * {@link #classifyExecutionError} picked and not by the cause chain alone, so the title and the text cannot disagree: a chain
   * that carries a fired guard under a failure classified as something else - a conflict to retry, a follower's refusal, a
   * database that is not available - keeps the text of that failure, with its leader redirect or its reason.
   */
  static String procedureCallFailedText(final String code, final String text, final Throwable error) {
    if (!BoltErrorCodes.PROCEDURE_CALL_FAILED_ERROR.equals(code))
      return text;
    final ProcedureCallFailedException failedCall = CauseChain.find(error, ProcedureCallFailedException.class);
    return failedCall != null ? failedCall.getNeo4jMessage() : text;
  }

  /**
   * {@code text} preceded by the sentence Neo4j words a uniqueness violation with, when {@code code} is the one a duplicated key
   * is classified as (issue #13664): {@code Node(4) already exists with label `Person` and property `name` = 'Tim'}. Clients
   * classify a violation by that sentence - neomodel raises its UniqueProperty on "already exists with label" - since over Bolt the
   * message is the only thing telling a duplicate from the violation of another constraint. The engine's text follows in
   * parentheses, as it was. {@code text} alone when the index or the record holding the key can no longer be read: a constraint
   * whose build found duplicates has no index left to name.
   */
  static String uniquenessViolationText(final String code, final String text, final Throwable error, final Database database) {
    if (database == null || !BoltErrorCodes.CONSTRAINT_VIOLATION_ERROR.equals(code))
      return text;
    final DuplicatedKeyException duplicate = CauseChain.find(error, DuplicatedKeyException.class);
    final String sentence = duplicate != null ? alreadyExistsSentence(database, duplicate) : null;
    if (sentence == null)
      return text;
    return text == null || text.isEmpty() ? sentence : sentence + " (" + text + ")";
  }

  /** Neo4j's sentence for the duplicated key, or null when the index or the record holding the key cannot be read. */
  private static String alreadyExistsSentence(final Database database, final DuplicatedKeyException duplicate) {
    try {
      final Schema schema = database.getSchema();
      if (duplicate.getIndexName() == null || !schema.existsIndex(duplicate.getIndexName()))
        return null;
      final Index index = schema.getIndexByName(duplicate.getIndexName());
      final List<String> properties = index.getPropertyNames();
      final String typeName = index.getTypeName();
      if (properties == null || properties.isEmpty() || typeName == null)
        return null;
      final boolean relationship = schema.existsType(typeName) && schema.getType(typeName) instanceof EdgeType;

      final RID holder = duplicate.getCurrentIndexedRID();
      final Document holding = holder != null && holder.asDocument(true) instanceof Document document ? document : null;
      if (holding == null)
        return null;

      final StringBuilder sentence = new StringBuilder(64).append(relationship ? "Relationship(" : "Node(")
          .append(BoltStructureMapper.ridToId(holder)).append(") already exists with ").append(relationship ? "type" : "label")
          .append(" `").append(typeName).append("` and ").append(properties.size() == 1 ? "property" : "properties").append(' ');
      for (int i = 0; i < properties.size(); i++) {
        if (i > 0)
          sentence.append(", ");
        sentence.append('`').append(properties.get(i)).append("` = ");
        appendCypherValue(sentence, holding.get(properties.get(i)));
      }
      return sentence.toString();
    } catch (final RuntimeException e) {
      // the record is gone, or not readable by this user: the engine's text says what there is to say
      return null;
    }
  }

  /**
   * A value as Neo4j writes it in a message: a string in single quotes, a list in brackets, anything else as it prints. An array,
   * which is how a record can hold an indexed list, is written as the list it is.
   */
  static void appendCypherValue(final StringBuilder out, final Object value) {
    if (value instanceof String string)
      out.append('\'').append(string).append('\'');
    else if (value instanceof Collection<?> collection) {
      out.append('[');
      boolean first = true;
      for (final Object item : collection) {
        if (!first)
          out.append(", ");
        appendCypherValue(out, item);
        first = false;
      }
      out.append(']');
    } else if (value != null && value.getClass().isArray()) {
      out.append('[');
      final int length = Array.getLength(value);
      for (int i = 0; i < length; i++) {
        if (i > 0)
          out.append(", ");
        appendCypherValue(out, Array.get(value, i));
      }
      out.append(']');
    } else
      out.append(value);
  }

  /**
   * {@code text}, followed by why the database is not available when that is what refused the request (issue #10689). The
   * refusal is the server's own sentence - a restore replacing the database, a {@code close database} - and usually sits under a
   * wrapper ("Error executing Cypher command") that names the statement and not the reason, which left the client with
   * DatabaseUnavailable and nothing to say when it will clear.
   */
  private static String withUnavailableReason(final String text, final Throwable error) {
    if (error == null || ErrorCategory.of(error) != ErrorCategory.UNAVAILABLE)
      return text;
    final Throwable refusal = ErrorCategory.classifiedCause(error);
    final String reason = refusal != null ? refusal.getMessage() : null;
    if (reason == null)
      return text;
    return text == null ? reason : text.contains(reason) ? text : text + ": " + reason;
  }

  /**
   * What a FAILURE says about {@code error} (issue #11973): the failure its code is classified from, with that failure's own causes
   * ({@link ErrorConcealment#detailChain}), which is what the HTTP API answers as the {@code detail} of the same statement. A query
   * engine wraps every failure of a statement ("Error executing Cypher command: &lt;statement&gt;"), and the wrapper's message
   * only repeats the statement: the reason - a duplicated key, a constraint that exists, an index that does not - never reached a
   * driver. A parsing failure is the innermost one of the chain, the analysis failure a wrapper of the analyzer hides (issue
   * #11785). A failure no rule classifies is the whole chain, as HTTP answers it. {@code fallback} when there is no failure.
   */
  static String failureText(final Throwable error, final String fallback) {
    // The frame is picked where gRPC picks it too (ErrorConcealment.reasonOf, issue #14528), so the surfaces cannot drift apart
    return error == null ? fallback : ErrorConcealment.detailChain(ErrorConcealment.reasonOf(error));
  }

  /** The innermost {@link CommandParsingException} of the cause chain of {@code error}, or null when it has none. */
  static CommandParsingException innermostParsingFailure(final Throwable error) {
    return ErrorConcealment.innermostParsingFailure(error);
  }

  /**
   * Classify a query/transaction execution error into a Bolt status code.
   * <p>
   * The classification itself is {@link ErrorCategory}, the one place ArcadeDB's exception hierarchy is read, so
   * this transport answers the question the same way every other one does. It used to be a hand-written ladder
   * covering five of the ten categories, and issue #7123 - filed as "Bolt collapses every failure to
   * {@code Neo.DatabaseError.General.UnknownError}" - was closed by making the gRPC mapper exhaustive while
   * leaving this ladder as it was, so a {@code NOT_FOUND}, {@code SCHEMA} or {@code VALIDATION} failure still
   * reached a Neo4j driver as an unexplained server fault: non-retryable, logged as internal, and giving the
   * application no way to tell "you asked for something that does not exist" from "the database is broken"
   * (issue #7624).
   * <p>
   * What the category does <b>not</b> model, and this method still decides:
   * <ul>
   *   <li>a {@link TypeMismatchException} - a property read off a list (issue #11211), or its subtype
   *       {@link InvalidPropertyTypeException}: a map, or a list containing one, asked to be stored in a
   *       property. {@link ErrorCategory} folds it into {@link ErrorCategory#VALIDATION} with every other bad
   *       argument, and Neo4j has its own TypeError title for exactly that refusal, which is a client error
   *       however it was reached - by a map literal or by copying a value SQL had stored (issue #7729). Tested
   *       only once the category is known, so the {@link ErrorCategory#RETRY}-first precedence documented on
   *       {@link ErrorCategory#of} still decides a chain carrying both;</li>
   *   <li>a {@link ValidationException} of a constraint the schema declares (its
   *       {@link ValidationException.Kind#isDeclaredConstraint() kind}): Neo4j's ConstraintValidationFailed rather than the
   *       ArgumentError of a bad argument (issue #11314);</li>
   *   <li>a {@link ServerIsNotTheLeaderException} naming the leader - a write sent to a follower. Its
   *       {@link NeedRetryException} ancestry puts it in {@link ErrorCategory#RETRY}, whose
   *       DeadlockDetected a managed-transaction driver retries on the same follower until its budget runs out.
   *       Neo4j's NotALeader is what a routing driver re-routes on (issue #9845). A refusal naming no leader (raised
   *       mid-election) stays a retryable conflict, as on HTTP;</li>
   *   <li>which of Neo4j's parse-time titles a {@link ErrorCategory#PARSING} failure earns - delegated to
   *       {@link #classifyParsingError}, the same method the statement path calls when the parsing exception
   *       arrives unwrapped;</li>
   *   <li>{@link ErrorCategory#SERVER}, which keeps the caller's {@code defaultCode}: that is how the transaction
   *       path reports an unclassified failure as TransactionNotFound rather than as a generic database error.</li>
   * </ul>
   */
  static String classifyExecutionError(final Throwable error, final String defaultCode) {
    final ErrorCategory category = ErrorCategory.of(error);

    if (category == ErrorCategory.VALIDATION && CauseChain.contains(error, TypeMismatchException.class))
      return BoltErrorCodes.TYPE_ERROR;

    // CALL { ... } IN TRANSACTIONS in a BEGIN or managed transaction: Neo4j's TransactionStartFailed, where the category alone
    // says ArgumentError (issue #12161)
    if (category == ErrorCategory.VALIDATION && CauseChain.contains(error, ImplicitTransactionRequiredException.class))
      return BoltErrorCodes.TRANSACTION_START_FAILED_ERROR;

    // A value a constraint the schema declares refuses - NOT NULL, a MIN, a REGEXP, a property type: what Neo4j answers for a
    // violated property existence or type constraint, where the category alone says ArgumentError (issue #11314)
    if (category == ErrorCategory.VALIDATION && CauseChain.find(error, ValidationException.class) instanceof ValidationException refused
        && refused.getKind() != null && refused.getKind().isDeclaredConstraint())
      return BoltErrorCodes.CONSTRAINT_VIOLATION_ERROR;

    // A delete refused for what the database holds - a node that still has relationships (openCypher's DeleteConnectedNode): Neo4j's
    // ConstraintValidationFailed, where the category alone says ArgumentError (issue #11974)
    if (category == ErrorCategory.VALIDATION && CauseChain.contains(error, ObjectInUseException.class))
      return BoltErrorCodes.CONSTRAINT_VIOLATION_ERROR;

    // A guard of apoc.util.validate that fired: Neo4j's ProcedureCallFailed, where the category alone says ArgumentError
    // (issue #13560). Its text is procedureCallFailedText's, which keys on this code
    if (category == ErrorCategory.VALIDATION && CauseChain.contains(error, ProcedureCallFailedException.class))
      return BoltErrorCodes.PROCEDURE_CALL_FAILED_ERROR;

    // A LOAD CSV URL that cannot be opened or read: Neo4j's ExternalResourceFailed (issue #11974)
    if (category == ErrorCategory.VALIDATION && CauseChain.contains(error, ExternalResourceException.class))
      return BoltErrorCodes.EXTERNAL_RESOURCE_FAILED_ERROR;

    // A CALL of a procedure nothing answers: Neo4j's ProcedureNotFound, where the category alone says SyntaxError, the title of
    // a FUNCTION nothing answers (issue #11384)
    if (category == ErrorCategory.PARSING && CauseChain.contains(error, UnknownProcedureException.class))
      return BoltErrorCodes.PROCEDURE_NOT_FOUND_ERROR;

    // A follower's refusal of leader-only work that names the leader: a redirect, not a conflict to retry in place (#9845)
    // (redirectIn asks for the RETRY category itself, so a termination still wins)
    if (ServerIsNotTheLeaderException.redirectIn(error) != null)
      return BoltErrorCodes.NOT_A_LEADER_ERROR;

    return switch (category) {
      // A conflict a managed-transaction driver auto-retries (NeedRetryException: a page-version
      // ConcurrentModificationException, or a LockTimeoutException).
      case RETRY -> BoltErrorCodes.TRANSIENT_CONFLICT_ERROR;
      // A 64-bit overflow or a division by zero: the caller's values have no representable answer (issue #5602).
      case ARITHMETIC -> BoltErrorCodes.ARITHMETIC_ERROR;
      // A unique-index violation. Permanent: the identical write can never succeed on retry.
      case DUPLICATED_KEY -> BoltErrorCodes.CONSTRAINT_VIOLATION_ERROR;
      // A taken schema object name (issue #10153). It used to be SemanticError, which says the opposite (the schema does not
      // define it), or the generic DatabaseError for the ones the SQL statements refused themselves
      case ALREADY_EXISTS -> alreadyExistsCode(error);
      case NOT_FOUND -> BoltErrorCodes.ENTITY_NOT_FOUND_ERROR;
      // The caller named a type, bucket or property the schema does not define: a statement that parsed but means
      // nothing against this database, which is what Neo4j's SemanticError says.
      // A failed DROP INDEX or DROP CONSTRAINT is Neo4j's DatabaseError.Schema.*DropFailed instead (issue #13686).
      case SCHEMA -> schemaCode(error);
      case SECURITY -> BoltErrorCodes.FORBIDDEN_ERROR;
      case VALIDATION -> BoltErrorCodes.ARGUMENT_ERROR;
      // the innermost parsing failure of the chain: an analyzer that wraps the one it hit must not relabel it (issue #11785)
      case PARSING -> classifyParsingError(innermostParsingFailure(error));
      // A query/statement deadline, not the retryable LockTimeoutException contention RETRY already took. NOT
      // Transaction.Terminated, which means "explicitly killed by the user" and is excluded from driver retry
      // predicates for exactly that reason (issue #7123).
      case TIMEOUT -> BoltErrorCodes.TRANSACTION_TIMED_OUT_ERROR;
      // Stopped on request (issue #9689): the one Transaction.* title meaning "killed on purpose", which drivers never retry
      case TERMINATED -> BoltErrorCodes.TRANSACTION_TERMINATED_ERROR;
      // A database the server has and cannot serve now (issue #10553), reached here when it is lost under a statement rather than at
      // the selection of the database (classifyDatabaseSelectionError): the same title, so the driver reads one thing either way
      case UNAVAILABLE -> BoltErrorCodes.DATABASE_UNAVAILABLE_ERROR;
      // A name that is no database (issue #10795): the title classifyDatabaseSelectionError gives it at the selection
      case DATABASE_NOT_FOUND -> BoltErrorCodes.DATABASE_NOT_FOUND_ERROR;
      case SERVER -> defaultCode;
    };
  }

  /**
   * The code of a {@code SCHEMA} failure: a failed drop of an index or of a constraint is the DatabaseError Neo4j answers it with
   * (issue #13686), anything else the SemanticError of a statement that means nothing against the schema.
   */
  private static String schemaCode(final Throwable error) {
    if (CauseChain.contains(error, IndexDropFailedException.class))
      return BoltErrorCodes.INDEX_DROP_FAILED_ERROR;
    if (CauseChain.contains(error, ConstraintDropFailedException.class))
      return BoltErrorCodes.CONSTRAINT_DROP_FAILED_ERROR;
    return BoltErrorCodes.SEMANTIC_ERROR;
  }

  /**
   * Neo4j's title for a rule that exists already (issue #10153, #11392), decided as Neo4j 5 decides it (issue #13664):
   * <ul>
   *   <li>the name asked for holds the rule asked for: EquivalentSchemaRuleAlreadyExists;</li>
   *   <li>the name asked for holds another rule: IndexWithNameAlreadyExists / ConstraintWithNameAlreadyExists, by what holds it;</li>
   *   <li>the rule asked for holds another name: IndexAlreadyExists / ConstraintAlreadyExists, by what was asked for.</li>
   * </ul>
   * A name held by anything else - a type, a property - has no title of its own in Neo4j, which words it as an equivalent rule.
   */
  private static String alreadyExistsCode(final Throwable error) {
    final EquivalentIndexException equivalent = CauseChain.find(error, EquivalentIndexException.class);
    if (equivalent != null) {
      if (!equivalent.isUnderAnotherName())
        return BoltErrorCodes.SCHEMA_RULE_ALREADY_EXISTS_ERROR;
      return equivalent.getKind() == AlreadyExistsException.Kind.CONSTRAINT ?
          BoltErrorCodes.CONSTRAINT_DEFINITION_ALREADY_EXISTS_ERROR :
          BoltErrorCodes.INDEX_DEFINITION_ALREADY_EXISTS_ERROR;
    }
    final AlreadyExistsException taken = CauseChain.find(error, AlreadyExistsException.class);
    if (taken != null && taken.isEquivalent())
      return BoltErrorCodes.SCHEMA_RULE_ALREADY_EXISTS_ERROR;
    final AlreadyExistsException.Kind kind = taken != null ? taken.getKind() : null;
    if (kind == AlreadyExistsException.Kind.INDEX)
      return BoltErrorCodes.INDEX_ALREADY_EXISTS_ERROR;
    if (kind == AlreadyExistsException.Kind.CONSTRAINT)
      return BoltErrorCodes.CONSTRAINT_ALREADY_EXISTS_ERROR;
    return BoltErrorCodes.SCHEMA_RULE_ALREADY_EXISTS_ERROR;
  }

  /**
   * Whether the error (or any wrapped cause) is an arithmetic error. Walks the chain for the same reason
   * {@link #isRetryableConflict} does: the exception reaches here wrapped by the auto-commit transaction wrapper,
   * and carries the JDK {@code ArithmeticException} it came from as its own cause.
   */
  static boolean isArithmeticError(final Throwable error) {
    return CauseChain.contains(error, ArithmeticErrorException.class);
  }

  /**
   * Classify a query-parsing error into a Bolt status code. {@link CommandParameterMissingException} marks a
   * statement whose text is fine but whose {@code $parameter} the client never bound, and Neo4j gives that
   * its own ParameterMissing title - keep it distinct so a driver can tell "fix the query" from "send the
   * value". {@link CommandSemanticException} marks a statement that parsed correctly but violates a semantic
   * rule (e.g. an undefined variable), so it maps to Neo4j's SemanticError; every other
   * {@link CommandParsingException} is a genuine syntax error.
   * <p>
   * {@code null} is a legitimate argument and means syntax error. {@link ErrorCategory#PARSING} also covers the
   * Lucene {@code FullTextQueryParseException} (issue #7862), which is NOT a {@link CommandParsingException}, so
   * the {@code CauseChain.find} in {@link #classifyExecutionError} has nothing to refine the title with - and a
   * search expression the parser refused is a syntax error from a driver's point of view, which is the answer
   * that leaves.
   */
  static String classifyParsingError(final CommandParsingException error) {
    if (error instanceof CommandParameterMissingException)
      return BoltErrorCodes.PARAMETER_MISSING_ERROR;
    return error instanceof CommandSemanticException ? BoltErrorCodes.SEMANTIC_ERROR : BoltErrorCodes.SYNTAX_ERROR;
  }

  /**
   * Whether the error (or any wrapped cause) is one of ArcadeDB's optimistic-concurrency conflicts
   * ({@link NeedRetryException}), or a query the admission gate did not start because the server is busy
   * ({@link QueryAdmissionException}, issue #9518). Both are expected under load and retried by the driver, so callers
   * both classify them as transient and log them at a lower level: a busy server must not flood its own log.
   */
  static boolean isRetryableConflict(final Throwable error) {
    return CauseChain.contains(error, NeedRetryException.class) || CauseChain.contains(error, QueryAdmissionException.class);
  }

  /**
   * Send an IGNORED response message.
   */
  private void sendIgnored() throws IOException {
    sendMessage(new IgnoredMessage());
  }

  /**
   * Send a RECORD message.
   */
  private void sendRecord(final List<Object> data) throws IOException {
    final RecordMessage record = new RecordMessage(data);
    sendMessage(record, false);
  }

  /**
   * Send a message to the client.
   */
  private void sendMessage(final BoltMessage message) throws IOException {
    sendMessage(message, true);
  }

  /**
   * Send a message to the client. RECORDs are sent unflushed: the SUCCESS/FAILURE that ends the PULL flushes them all.
   */
  private void sendMessage(final BoltMessage message, final boolean flush) throws IOException {
    output.writeMessage(encode(message), flush);
  }

  /** The bytes of a message, before the chunked framing. */
  private byte[] encode(final BoltMessage message) throws IOException {
    if (debug) {
      LogManager.instance().log(this, Level.FINE, "BOLT >> %s", message);
    }

    final PackStreamWriter writer = new PackStreamWriter().boltMajorVersion(getMajorVersion(protocolVersion));
    message.writeTo(writer);
    return writer.toByteArray();
  }

  /**
   * Checks if the first 4 bytes look like an HTTP request method.
   * Neo4j Desktop and some clients may send HTTP/WebSocket requests to the Bolt port.
   */
  private static boolean isHttpRequest(final byte[] magic) {
    final String prefix = new String(magic, StandardCharsets.US_ASCII);
    return "GET ".equals(prefix) || "POST".equals(prefix) || "PUT ".equals(prefix)
        || "HEAD".equals(prefix) || "DELE".equals(prefix) || "OPTI".equals(prefix);
  }

  /**
   * Reads HTTP request headers from the socket after the first 4 bytes (method prefix) were already consumed.
   * Returns headers as a map with lowercased keys.
   */
  private Map<String, String> readHttpHeaders() throws IOException {
    final InputStream rawIn = socket.getInputStream();
    final Map<String, String> headers = new LinkedHashMap<>();
    final StringBuilder line = new StringBuilder();
    boolean firstLine = true;
    final int maxBytes = 8192;
    int bytesRead = 0;

    while (bytesRead < maxBytes) {
      final int b = rawIn.read();
      if (b == -1)
        break;
      bytesRead++;

      if (b == '\n') {
        final String l = line.toString().trim();
        line.setLength(0);

        if (l.isEmpty())
          break; // End of headers

        if (firstLine) {
          firstLine = false; // Skip request line (e.g., "/ HTTP/1.1")
        } else {
          final int colon = l.indexOf(':');
          if (colon > 0)
            headers.put(l.substring(0, colon).trim().toLowerCase(Locale.ROOT), l.substring(colon + 1).trim());
        }
      } else if (b != '\r') {
        line.append((char) b);
      }
    }

    return headers;
  }

  /**
   * Completes the WebSocket upgrade handshake. After this, the connection speaks WebSocket frames.
   * Echoes back Sec-WebSocket-Protocol if the client requested one (required by Neo4j Desktop).
   */
  private void completeWebSocketUpgrade(final Map<String, String> headers) throws IOException {
    final String key = headers.get("sec-websocket-key");
    if (key == null)
      throw new IOException("Missing Sec-WebSocket-Key header in WebSocket upgrade request");

    final String acceptKey = computeWebSocketAccept(key);
    final String protocol = headers.get("sec-websocket-protocol");

    final StringBuilder response = new StringBuilder();
    response.append("HTTP/1.1 101 Switching Protocols\r\n");
    response.append("Upgrade: websocket\r\n");
    response.append("Connection: Upgrade\r\n");
    response.append("Sec-WebSocket-Accept: ").append(acceptKey).append("\r\n");
    if (protocol != null && !protocol.isEmpty())
      response.append("Sec-WebSocket-Protocol: ").append(protocol).append("\r\n");
    response.append("\r\n");

    final OutputStream rawOut = socket.getOutputStream();
    rawOut.write(response.toString().getBytes(StandardCharsets.UTF_8));
    rawOut.flush();

    if (debug)
      LogManager.instance().log(this, Level.FINE, "BOLT WebSocket upgrade completed for %s (protocol=%s)",
          socket.getRemoteSocketAddress(), protocol != null ? protocol : "none");
  }

  /**
   * Computes the Sec-WebSocket-Accept value per RFC 6455.
   */
  private static String computeWebSocketAccept(final String key) {
    try {
      final MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
      final byte[] hash = sha1.digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.UTF_8));
      return Base64.getEncoder().encodeToString(hash);
    } catch (final NoSuchAlgorithmException e) {
      throw new RuntimeException("SHA-1 not available", e);
    }
  }

  /**
   * Responds to a plain HTTP request on the Bolt port with a JSON error.
   * Headers have already been read by {@link #readHttpHeaders()}.
   */
  private void handleHttpOnBoltPort() throws IOException {
    final String address = getBoltAddress(socket.getLocalPort());
    final String body = "{\"error\":\"This is a Bolt connector. Connect using bolt://" + address + "\"}";

    final String httpResponse = "HTTP/1.1 400 Bad Request\r\n"
        + "Content-Type: application/json\r\n"
        + "Content-Length: " + body.getBytes(StandardCharsets.UTF_8).length + "\r\n"
        + "Access-Control-Allow-Origin: *\r\n"
        + "Access-Control-Allow-Methods: GET, OPTIONS\r\n"
        + "Access-Control-Allow-Headers: *\r\n"
        + "Connection: close\r\n"
        + "\r\n"
        + body;

    output.writeRaw(httpResponse.getBytes(StandardCharsets.UTF_8));

    if (debug)
      LogManager.instance().log(this, Level.FINE,
          "HTTP request on BOLT port from %s, responded with Bolt endpoint info for %s",
          socket.getRemoteSocketAddress(), address);
  }

  /**
   * Returns a Bolt-compatible host:port address for the current connection.
   * Handles IPv6 by using "localhost" for loopback addresses and bracketing otherwise.
   */
  private String getBoltAddress(final int port) {
    final InetAddress addr = socket.getLocalAddress();
    final String hostAddress = addr.getHostAddress();
    if (addr.isLoopbackAddress())
      return "localhost:" + port;
    if (hostAddress.contains(":"))
      return "[" + hostAddress + "]:" + port;
    return hostAddress + ":" + port;
  }

  /**
   * Cleanup resources when connection closes.
   */
  private void cleanup() {
    try {
      try {
        closeAllStreams("connection close");
      } finally {
        rollbackExplicitTransaction();
      }
    } finally {
      // Database is managed by the server - just release our reference
      // DO NOT close the shared database instance
      database = null;

      try {
        socket.close();
      } catch (final Exception e) {
        // Ignore
      }

      // Notify listener that this connection is closed
      if (listener != null) {
        listener.removeConnection(this);
      }

      if (debug) {
        LogManager.instance().log(this, Level.FINE, "BOLT connection closed");
      }
    }
  }

  // Bolt version encoding: [unused(8)][range(8)][minor(8)][major(8)]

  static int getMajorVersion(final int version) {
    return version & 0xFF;
  }

  static int getMinorVersion(final int version) {
    return (version >> 8) & 0xFF;
  }

  static int getVersionRange(final int version) {
    return (version >> 16) & 0xFF;
  }

  /**
   * Select the highest-preference server version compatible with the client's proposals, or 0 if none match.
   * Client proposals are tried in order; for each, the range means the client supports minor versions from
   * (minor - range) up to minor inclusive for that major. A zero entry is trailing padding and stops the scan.
   * Pure function over {@link #SUPPORTED_VERSIONS} so the negotiation logic is exercised directly by tests.
   */
  static int selectVersion(final int[] clientVersions) {
    for (final int clientVersion : clientVersions) {
      if (clientVersion == 0)
        break;

      final int clientMajor = getMajorVersion(clientVersion);
      final int clientMinor = getMinorVersion(clientVersion);
      final int clientRange = getVersionRange(clientVersion);

      for (final int supportedVersion : SUPPORTED_VERSIONS) {
        final int serverMajor = getMajorVersion(supportedVersion);
        final int serverMinor = getMinorVersion(supportedVersion);

        if (clientMajor == serverMajor && serverMinor <= clientMinor && serverMinor >= clientMinor - clientRange)
          return supportedVersion;
      }
    }
    return 0;
  }

  /**
   * A Bolt 5.1+ HELLO carries no authentication - the driver authenticates with a separate LOGON.
   * Returns true only when the negotiated version is >= 5.1 and the HELLO omits all auth fields, so
   * such a HELLO is accepted (awaiting LOGON) instead of being rejected as "missing credentials".
   * Pre-5.1 keeps HELLO-embedded auth; an explicit scheme (incl. "none") is never a deferral.
   */
  static boolean deferAuthToLogon(final int protocolVersion, final String scheme, final String principal,
      final String credentials) {
    final int major = getMajorVersion(protocolVersion);
    final int minor = getMinorVersion(protocolVersion);
    // Lexicographic >= 5.1 so a higher major with minor 0 (e.g. a hypothetical 6.0) still defers,
    // rather than being excluded by an independent minor >= 1 test.
    final boolean atLeast51 = major > 5 || (major == 5 && minor >= 1);
    return atLeast51 && scheme == null && principal == null && credentials == null;
  }
}
