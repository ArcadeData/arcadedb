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
package com.arcadedb.redis;

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.*;
import com.arcadedb.database.Record;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ChannelBinaryServer;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.network.PreAuthConnectionGate;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;

import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.UnaryOperator;
import java.util.logging.Level;

public class RedisNetworkExecutor extends Thread {

  /**
   * Commands that skip the query admission gate and the list of running statements: the ones that touch no data, and the
   * ones on keys held in memory (database global variables or the connection's own map), which never reach a record, an
   * index or the query engine. A command that may read or write records (the H* family) is not here. The criterion for adding
   * one: it finishes in a bounded, small amount of work without the engine, so it can neither be worth listing nor need a
   * terminate. Anything that can touch a record, an index, a query or a lock must stay gated.
   */
  private static final Set<String> UNGATED_COMMANDS = Set.of("PING", "SELECT", "GET", "SET", "GETDEL", "EXISTS", "INCR",
      "INCRBY", "INCRBYFLOAT", "DECR", "DECRBY");

  private final    ArcadeDBServer      server;
  private final    ChannelBinaryServer channel;
  private volatile boolean             shutdown         = false;
  private          int                 posInBuffer      = 0;
  private final    StringBuilder       value            = new StringBuilder();
  /** The heap the reply in {@link #value} takes, given back once it is sent, see {@link #queueReply}. */
  private final    RedisReplyHeap      replyHeap        = new RedisReplyHeap("HMGET reply");
  private final    byte[]              buffer           = new byte[32 * 1024];
  private          int                 bytesRead        = 0;
  /** Replies written to the channel's buffer and not flushed yet, see {@link #queueReply}. */
  private          boolean             repliesPending   = false;
  private          byte[]              pendingReplies   = new byte[INITIAL_PENDING_REPLY_BYTES];
  private          int                 pendingReplyLength = 0;
  // bytes the batch being built has queued, to give a grown buffer back once batches stop needing it (see flushReplies)
  private          int                 batchReplyBytes  = 0;
  private final    byte[]              tokenBytes       = new byte[MAX_TOKEN_LENGTH];
  private final    ConcurrentMap<String, Object> defaultBucket = new ConcurrentHashMap<>();
  private          String              selectedDatabaseName = null;
  private          ServerSecurityUser  authenticatedUser    = null;
  private          RunningQuery.Client runningQueryClient   = null;
  /**
   * The listener's permit for a connection that has not authenticated yet, handed back the moment it does -
   * or when it goes away without ever doing so (issue #6412).
   */
  private final    PreAuthConnectionGate.Ticket preAuthTicket;
  private final    int                 maxMultiBulkDepth;
  private final    int                 maxMultiBulkLength;
  private final    int                 maxBulkLength;
  // what a connection is held to until it authenticates: the configured limit, or the smaller bound below
  private final    int                 maxMultiBulkLengthBeforeAuth;
  private final    int                 maxBulkLengthBeforeAuth;

  // A misconfigured protocol-limit setting is re-read (and re-validated) on every new connection, since the
  // value can change at runtime; this only bounds the WARNING about it to once per setting per JVM, so a busy
  // server churning through connections against a static bad value does not flood the log.
  private static final Set<GlobalConfiguration> WARNED_MISCONFIGURED_LIMITS = ConcurrentHashMap.newKeySet();

  // parseValueUntilLF() reads every RESP length/integer token (*, $, :) and simple-string reply value; all of
  // them are always short (a signed 64-bit decimal has at most 20 characters). Without a bound, a client that
  // never sends a terminating CRLF - e.g. "$" followed by megabytes of digits - grows this buffer unboundedly
  // and holds the thread before parseLength()/maxBulkLength/maxMultiBulkLength ever get a value to check,
  // since those only fire once a token has actually been parsed (issue #5895 review, round 6).
  private static final int MAX_TOKEN_LENGTH = 64;

  // The longest inline command line accepted, the bound Redis itself applies (PROTO_INLINE_MAX_SIZE): a client that sends
  // no LF is refused once this much has arrived (issue #10597)
  private static final int MAX_INLINE_LENGTH = 64 * 1024;

  // The bounds Redis itself applies to a client that has not authenticated yet (networking.c): a command of at most 10 words,
  // none longer than 16KB. AUTH and HELLO, the only commands such a client can run, fit well within them.
  private static final int MAX_MULTIBULK_LENGTH_BEFORE_AUTH = 10;
  private static final int MAX_BULK_LENGTH_BEFORE_AUTH      = 16 * 1024;

  /**
   * Bound of the buffer the replies of a batch are encoded into before they leave together: a larger reply is encoded into
   * its own array, and the buffer is written out when it would overflow, so one large value does not stay pinned.
   */
  private static final int MAX_PENDING_REPLY_BYTES = 256 * 1024;
  private static final int INITIAL_PENDING_REPLY_BYTES = 16 * 1024;

  /**
   * The key a command names and the map it lives in: the connection's own bucket, or the global-variable store of a database.
   */
  private record ResolvedKey(String key, ConcurrentMap<String, Object> space) {
  }

  public RedisNetworkExecutor(final ArcadeDBServer server, final Socket socket) throws IOException {
    this(server, socket, null);
  }

  public RedisNetworkExecutor(final ArcadeDBServer server, final Socket socket,
      final PreAuthConnectionGate.Ticket preAuthTicket) throws IOException {
    this.preAuthTicket = preAuthTicket;
    setName(Constants.PRODUCT + "-redis/" + socket.getInetAddress());
    this.server = server;
    this.channel = new ChannelBinaryServer(socket, server.getConfiguration());
    this.maxMultiBulkDepth = sanitizedLimit(server.getConfiguration(), GlobalConfiguration.REDIS_MAX_MULTIBULK_DEPTH, 2);
    this.maxMultiBulkLength = sanitizedLimit(server.getConfiguration(), GlobalConfiguration.REDIS_MAX_MULTIBULK_LENGTH, 1);
    this.maxBulkLength = sanitizedLimit(server.getConfiguration(), GlobalConfiguration.REDIS_MAX_BULK_LENGTH, 1);
    this.maxMultiBulkLengthBeforeAuth = Math.min(maxMultiBulkLength, MAX_MULTIBULK_LENGTH_BEFORE_AUTH);
    this.maxBulkLengthBeforeAuth = Math.min(maxBulkLength, MAX_BULK_LENGTH_BEFORE_AUTH);

    // Bound the pre-authentication window (issue #5912): without a read timeout, a client that opens a
    // connection and never completes AUTH/HELLO - or trickles bytes arbitrarily slowly - can hold this
    // connection thread open indefinitely. Lifted back to infinite once authentication succeeds (see
    // markAuthenticated), reusing the same setSoTimeout(NETWORK_SOCKET_TIMEOUT)-then-setSoTimeout(0) idiom
    // BoltNetworkExecutor.negotiateTransport() uses to bound its own TLS-detection window (review on #5965:
    // Bolt only bounds that window, not its own subsequent HELLO/LOGON auth phase, so this goes further -
    // it bounds the entire pre-auth phase here, through AUTH/HELLO itself). An authenticated RESP client is
    // expected to keep a long-lived, often idle connection open between commands, so the timeout must not
    // keep applying past that point.
    final int handshakeTimeout = server.getConfiguration().getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
    if (handshakeTimeout > 0)
      channel.socket.setSoTimeout(handshakeTimeout);

    // Initialize default database from configuration if set. The database access is authorized lazily,
    // once the connection has authenticated (see getAuthorizedDatabase), so here we only record the name.
    final String defaultDbName = server.getConfiguration().getValueAsString(GlobalConfiguration.REDIS_DEFAULT_DATABASE);
    if (defaultDbName != null && !defaultDbName.isEmpty()) {
      // A database an operator holds (a restore, a close database) is recorded too, so that getAuthorizedDatabase answers LOADING
      // for it: left out, an unprefixed SET wrote to the connection-local bucket, answered OK and lost the value (issue #10553). So
      // is one on disk that nothing opened yet, which its first command opens (issue #10567)
      if (server.isDatabaseOfServer(defaultDbName))
        this.selectedDatabaseName = defaultDbName;
      else
        LogManager.instance().log(this, Level.WARNING,
            "Redis wrapper: Default database '%s' not found, will use connection-local storage", defaultDbName);
    }
  }

  /**
   * Reads a protocol-limit setting, falling back to its built-in default (with a warning) if configured below
   * {@code floor}. A value that low would reject every command outright - e.g. {@code parseNext}'s depth check
   * is {@code depth >= maxMultiBulkDepth} (depth starts at 0 for the top-level array, so a flat command's single
   * argument is already parsed at depth 1), so a configured depth below 2 rejects even a flat {@code PING} - so
   * it is treated as a misconfiguration rather than an intentional (if impractical) lockdown. "Usable" here means
   * "a connection can still parse a command at all", not "usable for real traffic": the floor of 1 used for
   * {@code maxMultiBulkLength}/{@code maxBulkLength} still lets a configured value through that is far too low
   * for any real command (e.g. a 1-byte max bulk length rejects even the shortest command name) - that is an
   * intentionally low, if impractical, configuration rather than the 0-or-negative case this guards against.
   */
  // The setting arrives as a PARAMETER, so the SCOPE.SERVER guard test (ServerScopeSettingReadsCensusTest)
  // cannot see this read: it needs the GlobalConfiguration constant named at the read. This site, and any
  // future helper of the same shape, has to be checked by hand - reading through the ContextConfiguration here is
  // not something the build will keep true for you.
  static int sanitizedLimit(final ContextConfiguration configuration, final GlobalConfiguration setting,
      final int floor) {
    // Through the SERVER's configuration: every setting passed here is SCOPE.SERVER, and the GlobalConfiguration
    // enum carries only what a system property or an environment variable put there (issue #7233).
    final int configured = configuration.getValueAsInteger(setting);
    if (configured < floor) {
      final int fallback = ((Number) setting.getDefValue()).intValue();
      if (WARNED_MISCONFIGURED_LIMITS.add(setting))
        LogManager.instance().log(RedisNetworkExecutor.class, Level.WARNING,
            "Redis wrapper: '%s' is set to %d, below the minimum usable value (%d); falling back to the default (%d)",
            setting.getKey(), configured, floor, fallback);
      return fallback;
    }
    return configured;
  }

  @Override
  public void run() {
    ProtocolContext.set("redis");
    try {
      while (!shutdown) {
        try {
          executeCommand(parseNext());

          // Queued, not flushed: the replies of a pipelined batch leave together, when the next read would block (see fill())
          queueReply(value);

        } catch (final EOFException | SocketException e) {
          LogManager.instance().log(this, Level.FINE, "Redis wrapper: Error on reading request", e);
          close();
        } catch (final SocketTimeoutException e) {
          // No data received within the pre-authentication window (issue #5912): close instead of holding
          // the connection thread open indefinitely. Authenticated connections never reach here - their
          // read timeout is lifted to infinite in markAuthenticated().
          LogManager.instance().log(this, Level.FINE, "Redis wrapper: closing idle unauthenticated connection %s", channel.socket.getRemoteSocketAddress());
          close();
        } catch (final RedisProtocolLimitException e) {
          // The message violates a configured protocol limit (issue #5895): the stream position can no
          // longer be trusted, so report the error and close rather than trying to resync and continue.
          // Before authentication through the listener's bounded log: a peer that has proved nothing must not be able to write
          // the server log at the rate it can open connections
          if (preAuthTicket != null)
            preAuthTicket.logProtocolError(this, "Redis wrapper: %s, closing connection", e.getMessage());
          else
            LogManager.instance().log(this, Level.WARNING, "Redis wrapper: %s, closing connection", e.getMessage());
          try {
            value.setLength(0);
            // respErrorMessage() strips embedded \r/\n: the malformed-length message embeds the raw
            // client-supplied token verbatim, and a bare \n (no preceding \r) survives parseValueUntilLF()
            // uncaught, so without this an adversarial token could break a RESP reply across two lines.
            value.append("-ERR ").append(respErrorMessage(e));
            appendCrLf();
            replyToClient(value);
          } catch (final IOException ignored) {
            // the connection is already gone; nothing left to notify
          }
          close();
        } catch (final IOException e) {
          // The stream position, or the replies queued for the client, can no longer be trusted: a write that failed half way
          // dropped replies the client is waiting for, so going on would leave it waiting forever. Close instead
          LogManager.instance().log(this, Level.SEVERE, "Redis wrapper: Error on reading request or sending replies, closing connection", e);
          close();
        }
      }
    } finally {
      ProtocolContext.clear();
      // Whatever ended the loop, the listener's permit must go back: a connection that dies without ever
      // authenticating would otherwise keep its slot for the life of the server (issue #6412).
      releasePreAuthTicket();
      // a reply the connection was building when it ended is gone with it, and so is what it was charged
      replyHeap.close();
    }
  }

  public void replyToClient(final StringBuilder response) throws IOException {
    queueReply(response);
    flushReplies();
  }

  /**
   * Writes a reply to the channel's buffer without flushing it. A client that pipelines sends many commands in one write, and
   * flushing each reply on its own cost one system call per command: at 16 commands per batch that was most of the time a
   * command took. The replies go out when the input runs dry ({@link #fill()}), which is exactly when the client is waiting
   * for them, and in the order the commands arrived. Those are the only flush points with {@link #replyToClient}: a new code
   * path that can block after queuing a reply (other than by reading) must flush first, or the client waits for nothing.
   * <p>
   * The reply is gone from the builder when this returns, or fails: the heap it was charged is given back, and the array a large reply
   * grew the builder to with it, so a connection that once read a large value does not hold that array for the rest of its life.
   */
  private void queueReply(final StringBuilder response) throws IOException {
    try {
      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance().log(this, Level.FINE, "Redis wrapper: Sending response back to the client '%s'...", response);

      final int chars = response.length();
      // Encoded straight into the connection's output buffer when every char is ASCII, the common case; the channel's own
      // buffer holds 8KB, so writing through it flushed every second 4KB reply and undid the batching for larger values
      if (chars <= MAX_PENDING_REPLY_BYTES) {
        if (pendingReplyLength + chars > pendingReplies.length) {
          if (pendingReplyLength + chars > MAX_PENDING_REPLY_BYTES)
            writePendingReplies();
          if (pendingReplyLength + chars > pendingReplies.length)
            pendingReplies = Arrays.copyOf(pendingReplies,
                Math.min(MAX_PENDING_REPLY_BYTES, Math.max(pendingReplyLength + chars, pendingReplies.length * 2)));
        }
        final int length = RedisBinaryCodec.encodeAscii(response, pendingReplies, pendingReplyLength);
        if (length >= 0)
          pendingReplyLength += length;
        else
          writeReplyBytes(RedisBinaryCodec.encode(response));
      } else
        writeReplyBytes(RedisBinaryCodec.encode(response));

      batchReplyBytes += chars;
      repliesPending = true;
    } finally {
      response.setLength(0);
      if (response.capacity() > MAX_PENDING_REPLY_BYTES)
        response.trimToSize();
      replyHeap.close();
    }
  }

  /** A reply that does not go through the output buffer: what the buffer holds goes first, to keep the order. */
  private void writeReplyBytes(final byte[] reply) throws IOException {
    writePendingReplies();
    channel.outStream.write(reply);
  }

  private void writePendingReplies() throws IOException {
    if (pendingReplyLength > 0) {
      channel.outStream.write(pendingReplies, 0, pendingReplyLength);
      pendingReplyLength = 0;
    }
  }

  private void flushReplies() throws IOException {
    if (repliesPending) {
      repliesPending = false;
      writePendingReplies();
      channel.flush();
      // A buffer one large batch grew is given back when a batch uses less than a quarter of it, so an idle connection does
      // not keep up to MAX_PENDING_REPLY_BYTES; a connection that keeps sending large batches keeps it, without reallocating
      if (pendingReplies.length > INITIAL_PENDING_REPLY_BYTES && batchReplyBytes < pendingReplies.length / 4)
        pendingReplies = new byte[INITIAL_PENDING_REPLY_BYTES];
      batchReplyBytes = 0;
    }
  }

  public void close() {
    shutdown = true;
    releasePreAuthTicket();
    if (channel != null)
      channel.close();
  }

  /**
   * Hands the listener's pre-authentication permit back. Idempotent, so authenticating and then closing -
   * the normal life of a connection - releases exactly one permit.
   */
  private void releasePreAuthTicket() {
    if (preAuthTicket != null)
      preAuthTicket.release();
  }

  private void executeCommand(final Object command) throws IOException {
    value.setLength(0);

    if (command instanceof List) {
      final List<Object> list = (List<Object>) command;
      if (list.isEmpty())
        return;

      final Object cmd = list.getFirst();
      if (!(cmd instanceof String)) {
        // cmd can be null here (issue #5911: a RESP2 null bulk string, $-1, is now a legal array element),
        // so guard the diagnostic itself rather than calling getClass() on a possibly-null reference.
        // FINE, not SEVERE: a pre-auth client controls how often this fires, one record per few bytes sent (issue #10597)
        LogManager.instance().log(this, Level.FINE, "Redis wrapper: Invalid command[0] %s (type=%s)", command,
            cmd == null ? "null" : cmd.getClass());
        // Answered, not dropped: with no reply the client waited forever (issue #10845). The array was read whole, so the
        // framing is intact and the connection goes on (Redis closes it after the reply; keeping it is the more lenient choice).
        // Inside an array parseNext yields only a String, an Integer (':'), a List ('*') or null ($-1)
        value.append(cmd == null ?
            "-ERR Protocol error: the command name is a null bulk string" :
            "-ERR Protocol error: expected '$', got '" + (cmd instanceof List ? '*' : ':') + "'");
        appendCrLf();
        return;
      }

      final String cmdString = ((String) cmd).toUpperCase(Locale.ENGLISH);

      // A RESP2 null bulk string ($-1) is only meaningful as an "absent" value; no real command handler
      // below is written to expect one as an argument (issue #5911 made it reachable here at all, since the
      // $ branch used to desync instead of returning null). Reject it uniformly, with a clean protocol
      // error, rather than letting whichever handler happens to touch it first crash with a raw
      // NullPointerException it wasn't written to expect - e.g. defaultBucket is a ConcurrentHashMap, whose
      // put/get reject a null key or value outright, so "SET key $-1" or "GET $-1" would otherwise NPE deep
      // inside setVariable/getVariable instead of getting a clear, single reply.
      // Every argument must be a bulk string, as the command name must (issue #10845): an integer (':') or a nested array ('*'),
      // even one holding a $-1, reached the handler's (String) cast and was answered with the ClassCastException text (issue
      // #11450). Inside an array parseNext yields only a String, an Integer, a List or null, so the reply names the marker the
      // same way the command-name check does.
      // A key and a stored value keep their bytes (issues #9057, #10752); every other argument is parsed as text, where an escaped
      // byte would be a lone surrogate, so it gets the replacement character instead. RedisArguments is the table that says which
      // is which: sanitizing a key made two binary keys that differ only in an invalid byte one key
      final int[] opaque = RedisArguments.opaquePositions(cmdString);
      for (int i = 1; i < list.size(); i++) {
        final Object arg = list.get(i);
        if (arg == null) {
          value.append("-ERR Protocol error: unexpected null bulk string argument");
          appendCrLf();
          return;
        }
        if (!(arg instanceof String str)) {
          value.append("-ERR Protocol error: expected '$', got '").append(arg instanceof List ? '*' : ':').append('\'');
          appendCrLf();
          return;
        }
        if (!RedisArguments.isOpaque(opaque, i))
          list.set(i, RedisBinaryCodec.sanitize(str));
      }

      // Redis maps commands directly to engine operations rather than going through
      // Database.query/command, so the engine-boundary span never fires for it. Open one here so
      // Redis is traced like the other protocols (protocol=redis comes from ProtocolContext, set in
      // run()). No query language applies to a native Redis command, so language is null. No-op
      // unless the tracing plugin is active.
      // A command that may wait (for the admission gate, a lock, the disk) must not hold back the replies queued before it:
      // the client may be waiting for those already
      if (!UNGATED_COMMANDS.contains(cmdString))
        flushReplies();

      QueryAdmissionGate.Ticket admission = null;
      RunningQuery runningQuery = null;
      final QueryTracer.Span span = QueryTracer.Holder.begin(selectedDatabaseName, null, "command", cmdString);
      try {

        // AUTH and HELLO are the only commands accepted before authentication (HELLO must still carry a
        // valid AUTH option, otherwise it is rejected with NOAUTH). Every other command is rejected with
        // NOAUTH until the connection has provided valid ArcadeDB credentials, mirroring the Postgres and
        // MongoDB wire-protocol wrappers.
        if ("AUTH".equals(cmdString)) {
          auth(list);
          appendCrLf();
          return;
        }

        if ("HELLO".equals(cmdString)) {
          hello(list);
          appendCrLf();
          return;
        }

        if (authenticatedUser != null) {
          try {
            // The live principal: a user deleted, re-passworded or stripped of a grant since AUTH must not keep the
            // access it had when it authenticated.
            authenticatedUser = server.getSecurity().revalidate(authenticatedUser);
          } catch (final ServerSecurityException e) {
            markUnauthenticated();
          }
        }

        if (authenticatedUser == null) {
          value.append("-NOAUTH Authentication required.");
          appendCrLf();
          return;
        }

        RedisCommandArity.checkWire(cmdString, list.size());

        // Waits for the query admission gate (issue #9518) like the requests of every other protocol. PING and SELECT touch no
        // data and must stay answerable on a server busy with queries. Neither do the commands on keys held in memory: each
        // is one map access, done before a listing could show it or a terminate reach it, and holding them behind the gate
        // cost more than the command itself - with more connections than slots, every one of them parked and woke up on
        // the gate's lock, three quarters of the time a GET took under 50 clients
        if (!UNGATED_COMMANDS.contains(cmdString)) {
          admission = QueryAdmissionGate.getInstance().admit();
          // Listed by "list queries" / SHOW TRANSACTIONS and stopped by a terminate, over the same window as the slot
          // (issue #9689). The command line is put together only if somebody lists it
          runningQuery = server.getRunningQueries().register(selectedDatabaseName, authenticatedUser.getName(), "redis", null, null,
              runningQueryClient());
          runningQuery.setStatement("redis", () -> describe(list));
        }

        switch (cmdString) {
          case "DECR":
            decrBy(list);
            break;

          case "DECRBY":
            decrBy(list);
            break;

          case "GET":
            get(list);
            break;

          case "GETDEL":
            getDel(list);
            break;

          case "EXISTS":
            exists(list);
            break;

          case "HDEL":
            hDel(list);
            break;

          case "HEXISTS":
            hExists(list);
            break;

          case "HGET":
            hGet(list);
            break;

          case "HMGET":
            hMGet(list);
            break;

          case "HSET":
          case "HMSET": // HMSET IS DEPRECATED IN FAVOUR OF HSET
            hSet(list);
            break;

          case "INCR":
            incrBy(list, false);
            break;

          case "INCRBY":
            incrBy(list, false);
            break;

          case "INCRBYFLOAT":
            incrBy(list, true);
            break;

          case "PING":
            ping(list);
            break;

          case "SELECT":
            select(list);
            break;

          case "SET":
            set(list);
            break;

          default:
            // What Redis answers, with the ERR kind a client branches on: "-Command not found" made "Command" the kind (#11783)
            value.append("-ERR unknown command '").append(errorEcho((String) cmd)).append('\'');
        }

      } catch (final Exception e) {
        // the span is failed (issue #11638) before it is closed below: the client gets its error reply, the trace the error status
        span.error(e);
        // what the command wrote before it failed is not a reply: the client gets the error alone (HMGET writes its entries as it
        // reads them)
        value.setLength(0);
        value.append('-');
        value.append(respErrorPrefix(e));
        value.append(' ');
        value.append(respClientMessage(e));
      } finally {
        span.close();
        try {
          if (admission != null)
            admission.close();
        } finally {
          // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
          if (runningQuery != null)
            runningQuery.close();
        }
      }

      appendCrLf();

    } else
      // A top-level simple string, integer or bulk string is not a command. Logged with no reply, the client waited forever
      // and every such message wrote a SEVERE record (issue #10597)
      throw new RedisProtocolLimitException("Protocol error: a command must be a RESP array or an inline command");
  }

  /** Who this connection is, for the listing of running statements: the same for every command, so built once. */
  private RunningQuery.Client runningQueryClient() {
    if (runningQueryClient == null)
      runningQueryClient = RunningQuery.Client.of(getName(), channel.socket.getRemoteSocketAddress());
    return runningQueryClient;
  }

  /** The command line as a client would type it, for the listing of running statements (issue #9689). */
  private static String describe(final List<Object> command) {
    final StringBuilder text = new StringBuilder();
    for (final Object part : command) {
      if (!text.isEmpty())
        text.append(' ');
      text.append(part instanceof String ? (String) part : String.valueOf(part));
      // The listing shows a bounded prefix anyway: a command carrying a large value is not copied whole
      if (text.length() > RunningQuery.MAX_TEXT_LENGTH * 2)
        break;
    }
    return text.toString();
  }

  /**
   * The kind word a RESP error reply opens with (issue #5628). Errors used to go out as a bare {@code -<message>},
   * which carries no kind at all: a client had nothing to branch on, and an optimistic-concurrency conflict - the
   * one failure worth repeating the command for - looked exactly like a permanent one.
   * <p>
   * A {@link RedisException} carrying an explicit kind (see {@link RedisException#withKind}) wins first - that
   * covers the kinds {@link ErrorCategory} has no concept of at all, such as {@code WRONGPASS}, {@code NOAUTH} and
   * {@code NOPROTO} (issue #6560). Everything else falls back to {@link ErrorCategory} so every wire protocol
   * answers the question the same way. RESP has no vocabulary for the client-error categories Postgres and Bolt
   * distinguish, so they all keep Redis' generic {@code ERR}.
   * <p>
   * {@code TRYAGAIN} is the closest RESP2 offers, but in real Redis it is a cluster-mode error, so several client
   * libraries will not auto-retry on it. The retry hint is therefore weaker here than Postgres' {@code 40001} or
   * Bolt's transient status - it is the best signal the protocol has, not an equivalent one.
   */
  static String respErrorPrefix(final Throwable error) {
    if (error instanceof RedisException redisException && redisException.getKind() != null)
      return redisException.getKind();

    // A follower refusing leader-only work, naming the leader (issue #9845): what Redis answers a write sent to a
    // replica, and what a Sentinel-aware client reconnects to the master on. TRYAGAIN would have it retry the replica.
    if (ServerIsNotTheLeaderException.redirectIn(error) != null)
      return "READONLY";

    return switch (ErrorCategory.of(error)) {
      case RETRY -> "TRYAGAIN";
      case SECURITY -> "NOPERM";
      // A database the server has and cannot serve now (a restore holds its name, close database closed it, issue #10553). What
      // Redis answers while it holds a dataset it cannot serve yet, and the kind the common clients (go-redis, redis-py, Lettuce)
      // already treat as "later". TRYAGAIN is a cluster-mode reply that several clients do not retry, and says "run it again".
      case UNAVAILABLE -> "LOADING";
      default -> "ERR";
    };
  }

  /**
   * The text of the error reply for {@code error}. A {@link RedisException} is RESP text this executor words itself
   * ("wrong number of arguments", "value is not an integer or out of range", WRONGPASS...), and a
   * {@link ServerSecurityException} is the server's refusal of the principal: both are bounded, carry no stored data
   * and are what the client needs, so they go out in every mode. Anything else is the ENGINE's text - for a duplicated
   * key, the stored key values - and production mode conceals it behind {@link ArcadeDBServer#CONCEALED_ERROR_MESSAGE},
   * writing the detail to the server log instead, as every other surface does (issue #8749). The kind word before it
   * ({@link #respErrorPrefix}) is what a client branches on and stays.
   */
  private String respClientMessage(final Exception error) {
    final String message = respErrorMessage(error);
    if (error instanceof RedisException || error instanceof ServerSecurityException)
      return message;
    return withLeaderRedirect(ErrorConcealment.clientMessage(ErrorConcealment.isConcealing(server), this, "Redis", message, error),
        error);
  }

  /**
   * {@code text}, followed by the leader's address when {@code error} is a follower's refusal that names one - the
   * failure {@link #respErrorPrefix} answers with {@code READONLY} (issue #9845). Appended after concealment, as the
   * gRPC transport does: it is an address the cluster put there, not engine detail, and the only thing that makes the
   * refusal actionable.
   */
  static String withLeaderRedirect(final String text, final Throwable error) {
    // A RESP simple error is one line: leaderSentence strips the address's control characters, line breaks included
    return ServerIsNotTheLeaderException.withLeaderSentence(text, error);
  }

  /**
   * A RESP simple error is one line, so an embedded CR or LF would end the reply early and leave the remainder to
   * be read as the start of the next one.
   */
  static String respErrorMessage(final Throwable error) {
    final String message = error.getMessage();
    if (message == null || message.isEmpty())
      return error.getClass().getSimpleName();
    return message.replace('\r', ' ').replace('\n', ' ');
  }

  /**
   * DECR/DECRBY. The read, the subtraction and the write are ONE atomic operation on the key - see
   * {@link #computeVariable} for why a get followed by a set is not good enough here (issue #7776).
   */
  private void decrBy(final List<Object> list) {
    final String k = (String) list.get(1);
    final long by = list.size() > 2 ? RedisCounterOperations.parseInteger((String) list.get(2)) : 1L;

    final long newValue = ((Number) computeVariable(k, RedisCounterOperations.decrementBy(by))).longValue();

    value.append(":");
    value.append(newValue);
  }

  private void exists(final List<Object> list) {
    int total = 0;
    for (int i = 1; i < list.size(); i++)
      total += containsVariable((String) list.get(i)) ? 1 : 0;

    respondValue(total, false);
  }

  private void get(final List<Object> list) {
    final String k = (String) list.get(1);
    final Object v = getVariable(k);
    respondValue(v, true);
  }

  private void getDel(final List<Object> list) {
    final String k = (String) list.get(1);
    final Object v = removeVariable(k);
    respondValue(v, true);
  }

  private void hDel(final List<Object> list) {
    final String bucketName = (String) list.get(1);

    final int pos = bucketName.indexOf(".");
    final int[] deleted = {0};

    // HDEL <db>.<rid> may stand alone (the record is named by the bucket); every other form needs at least one key, and the
    // table can only express the lower bound of 2
    if (list.size() < 3 && (pos < 0 || !bucketName.startsWith("#", pos + 1)))
      throw RedisCommandArity.wrongArity("HDEL");

    if (pos < 0) {
      // Transient mode: delete from globalVariables atomically. A key that is a RID deletes that record of the database
      // named by the bucket, the shape HGET/HMGET/HEXISTS read it with (#9056).
      final DatabaseInternal database = getAuthorizedDatabase(bucketName);
      // Records first, variables last, and the variables only once the records are committed: a RID that fails (permission,
      // rollback) must not leave the variables of the same command removed behind an error reply. Every RID is parsed up
      // front for the same reason. A key that merely starts with '#' but is not a RID is a variable name.
      final Set<RID> rids = new LinkedHashSet<>();
      final List<String> variables = new ArrayList<>();
      for (int i = 2; i < list.size(); i++) {
        final String key = (String) list.get(i);
        if (RedisRecords.isRid(key))
          rids.add(RedisRecords.parseRid(key));
        else
          variables.add(key);
      }
      // before the records go: a refusal of the variables must not leave the command half done
      if (!variables.isEmpty())
        database.getGlobalVariableStore().checkMayWrite();
      if (!rids.isEmpty())
        database.transaction(() -> {
          // counted locally and published once: a transaction retried after a conflict must not add its discarded attempt
          int removed = 0;
          for (final RID rid : rids)
            removed += RedisRecords.deleteByRid(database, rid) ? 1 : 0;
          deleted[0] = removed;
        });
      // the two phases are not one atomic unit: variable removal cannot fail, but it is not undone with the records
      for (final String variable : variables)
        // the key as the client sent it, as GETDEL removes it (issue #10790)
        if (database.getGlobalVariableStore().remove(variable) != null)
          deleted[0]++;
    } else {
      // Persistent mode: delete from database
      final String databaseName = bucketName.substring(0, pos);
      final String keyType = bucketName.substring(pos + 1);

      final DatabaseInternal database = getAuthorizedDatabase(databaseName);

      if (keyType.startsWith("#")) {
        // The RID of the bucket argument, plus every RID among the keys: each record is deleted once (#9056)
        final Set<RID> rids = new LinkedHashSet<>();
        rids.add(RedisRecords.parseRid(keyType));
        for (int i = 2; i < list.size(); i++) {
          final String key = (String) list.get(i);
          if (RedisRecords.isRid(key))
            rids.add(RedisRecords.parseRid(key));
        }
        database.transaction(() -> {
          int removed = 0;
          for (final RID rid : rids)
            removed += RedisRecords.deleteByRid(database, rid) ? 1 : 0;
          deleted[0] = removed;
        });
      } else {
        // one unit of work like the RID form above and the query language: a failure on key k undoes keys 1..k-1 and a conflict is
        // retried, where one implicit commit per key left the first keys deleted behind an error reply (#9837). The count is
        // published once, so a retried attempt does not add its discarded count
        database.transaction(() -> {
          int removed = 0;
          for (int i = 2; i < list.size(); i++)
            removed += RedisRecords.deleteByKey(database, keyType, (String) list.get(i)) ? 1 : 0;
          deleted[0] = removed;
        });
      }
    }
    value.append(":");
    value.append(deleted[0]);
  }

  private void hExists(final List<Object> list) {
    final String bucketName = (String) list.get(1);
    final String key = (String) list.get(2);

    // Check for transient mode: no dot in bucketName and key doesn't start with #
    final int pos = bucketName.indexOf(".");
    if (pos < 0 && !key.startsWith("#")) {
      // Transient mode
      final String transientValue = getTransientValue(bucketName, key);
      respondValue(transientValue != null ? 1 : 0, false);
    } else {
      // Persistent mode
      final Record record = getRecord(bucketName, key);
      respondValue(record != null ? 1 : 0, false);
    }
  }

  private void hGet(final List<Object> list) {
    final String bucketName = (String) list.get(1);
    final String key = (String) list.get(2);

    // Check for transient mode: no dot in bucketName and key doesn't start with #
    final int pos = bucketName.indexOf(".");
    if (pos < 0 && !key.startsWith("#")) {
      // Transient mode
      final String transientValue = getTransientValue(bucketName, key);
      respondValue(transientValue, true);
    } else {
      // Persistent mode
      final Record record = getRecord(bucketName, key);
      respondValue(record != null ? record.toJSON(true) : null, true);
    }
  }

  /**
   * One entry per key, in order, a key with nothing behind it (or a RID with no record, issue #9055) keeping its place as a null
   * entry. Each entry is written straight into the reply as it is read, without a copy of it kept beside, and is charged to
   * {@link #replyHeap}, which refuses the command once the reply does not fit the budget the queries share, instead of building it.
   * <p>
   * The header can go first, since it is the number of keys. A key that fails after some entries were written leaves a reply shorter
   * than its header: {@link #executeCommand} drops what a failed command wrote, so the client gets the error alone, as it did when
   * every key was resolved before the header was written (issue #9055).
   */
  private void hMGet(final List<Object> list) {
    final String bucketName = (String) list.get(1);
    final List<Object> keys = list.subList(2, list.size());

    value.append("*");
    value.append(keys.size());

    // Check for transient mode: no dot in bucketName
    final int pos = bucketName.indexOf(".");
    if (pos < 0) {
      Database database = null;
      for (final Object keyObj : keys) {
        final int before = value.length();
        final String key = keyObj.toString();
        appendCrLf();
        if (key.startsWith("#")) {
          // BY RID - persistent mode
          if (database == null)
            database = getAuthorizedDatabase(bucketName);
          final Record record = RedisRecords.lookupByRid(database, RedisRecords.parseRid(key));
          respondValue(record != null ? record.toJSON(true) : null, true);
        } else
          respondValue(getTransientValue(bucketName, key), true);
        replyHeap.add(value.length() - before);
      }
    } else {
      // Persistent mode: get records from database, by the index the bucket names. A key that is not there is a null entry
      final String databaseName = bucketName.substring(0, pos);
      final String keyType = bucketName.substring(pos + 1);

      final DatabaseInternal database = getAuthorizedDatabase(databaseName);

      for (final Object key : keys) {
        final int before = value.length();
        appendCrLf();
        final Identifiable found = RedisIndexKeys.lookup(database, keyType, key.toString());
        respondValue(found != null ? found.asDocument().toJSON(true) : null, true);
        replyHeap.add(value.length() - before);
      }
    }
    replyHeap.flush();
  }

  private void hSet(final List<Object> list) {
    final String databaseName = (String) list.get(1);
    final String secondArg = (String) list.get(2);

    // Check if transient mode: second argument is JSON (starts with '{')
    if (secondArg.startsWith("{")) {
      // Transient mode: store JSON objects in globalVariables. Every element is parsed and validated BEFORE the first is written:
      // the store is a plain map that no transaction undoes, so a malformed element k used to leave elements 1..k-1
      // stored behind an error reply (#9837). The same order as the RID parsing of hDel's transient branch. The stores that follow
      // cannot fail, but they are still one put at a time: a concurrent reader may see some of the elements and not the others
      final DatabaseInternal database = getAuthorizedDatabase(databaseName);
      final GlobalVariableStore store = database.getGlobalVariableStore();
      store.checkMayWrite();
      final int count = list.size() - 2;
      // By id: the last one of an id repeated is the one that stays, and the only one that takes room
      final Map<String, String> values = LinkedHashMap.newLinkedHashMap(count);
      for (int i = 0; i < count; i++) {
        final JSONObject json = new JSONObject((String) list.get(i + 2));
        if (!json.has("id")) {
          throw new RedisException("JSON object must have an 'id' field for transient storage");
        }
        values.put(json.get("id").toString(), json.toString());
      }
      // the room for all of them, so the command does not stop half way
      long growth = 0;
      for (final Map.Entry<String, String> entry : values.entrySet())
        growth += store.growthOf(entry.getKey(), entry.getValue());
      store.requireRoom(values.keySet().iterator().next(), growth);
      for (final Map.Entry<String, String> entry : values.entrySet())
        store.put(entry.getKey(), entry.getValue());
      value.append(":");
      value.append(count);
    } else {
      // Persistent mode: store documents in database type
      // the table minimum of 3 is the transient JSON form; the persistent form also needs a type and one document
      if (list.size() < 4)
        throw RedisCommandArity.wrongArity((String) list.get(0));
      final String typeName = secondArg;
      final Database database = getAuthorizedDatabase(databaseName);
      // Counted into a local inside the block and published only once it has returned, so a retried attempt does not carry the
      // rolled-back one's count (issue #8037). The reply is the number of records stored: a create a BeforeRecordCreateListener
      // vetoed is not one (issue #9974)
      final int[] count = { 0 };
      database.transaction(() -> {
        int created = 0;
        for (int i = 3; i < list.size(); i++) {
          final JSONObject v = new JSONObject((String) list.get(i));

          final DocumentType type = database.getSchema().getType(typeName);

          final MutableDocument document;

          if (type instanceof LocalVertexType)
            document = database.newVertex(typeName);
          else if (type instanceof LocalEdgeType edgeType)
            document = new MutableEdge(database, edgeType, null);
          else
            document = database.newDocument(typeName);

          document.fromJSON(v);
          if (document.saveReportingVeto())
            created++;
        }
        count[0] = created;
      });
      value.append(":");
      value.append(count[0]);
    }
  }

  private void incrBy(final List<Object> list, final boolean decimal) {
    final String k = (String) list.get(1);

    // The read, the addition and the write are ONE atomic operation on the key - see computeVariable() for why a
    // get followed by a set is not good enough here (issue #7776). The arity check in executeCommand guarantees the
    // amount of INCRBY/INCRBYFLOAT is present, and INCR has none.
    if (decimal) {
      final String text = (String) computeVariable(k, RedisCounterOperations.incrementByFloat((String) list.get(2)));
      value.append("$");
      value.append(RedisBinaryCodec.encodedLength(text));
      appendCrLf();
      value.append(text);
    } else {
      final long by = list.size() > 2 ? RedisCounterOperations.parseInteger((String) list.get(2)) : 1L;
      final long newValue = ((Number) computeVariable(k, RedisCounterOperations.incrementBy(by))).longValue();
      value.append(":");
      value.append(newValue);
    }
  }

  /**
   * NX/XX must be a single atomic check-and-set: {@code SET k v NX} is the primitive a distributed-lock client
   * builds on, and evaluating "does k exist" and "write k" as two separate calls would let two racing clients both
   * observe "absent" and both believe they acquired the lock. {@link #setVariableIfAbsent} / {@link
   * #setVariableIfPresent} route to a single atomic map operation ({@code putIfAbsent} / {@code computeIfPresent} on the
   * connection's bucket or on the database's global-variable store) instead of a get-then-set pair.
   */
  private void set(final List<Object> list) {
    final String k = (String) list.get(1);
    final String v = (String) list.get(2);

    boolean nx = false;
    boolean xx = false;
    boolean get = false;
    for (int i = 3; i < list.size(); i++) {
      final String opt = ((String) list.get(i)).toUpperCase(Locale.ROOT);
      switch (opt) {
      case "NX":
        if (xx) throw new RedisException("syntax error");
        nx = true;
        break;
      case "XX":
        if (nx) throw new RedisException("syntax error");
        xx = true;
        break;
      case "GET":
        get = true;
        break;
      case "EX":
      case "PX":
      case "EXAT":
      case "PXAT":
      case "KEEPTTL":
        throw new RedisException("unsupported SET option '" + opt + "': ArcadeDB transient keys have no expiry");
      default:
        throw new RedisException("syntax error");
      }
    }

    final Object previous;
    final boolean applied;
    if (nx) {
      previous = setVariableIfAbsent(k, v);
      applied = previous == null;
    } else if (xx) {
      previous = setVariableIfPresent(k, v);
      applied = previous != null;
    } else {
      previous = setVariable(k, v);
      applied = true;
    }

    if (get) {
      // Real Redis returns the pre-existing value for GET regardless of whether NX/XX vetoed the write.
      respondValue(previous, true);
      return;
    }

    if (!applied) {
      value.append("$-1");
      return;
    }

    value.append("+");
    value.append("OK");
  }

  private void ping(final List<Object> list) {
    if (list.size() > 1)
      // The argument is echoed back verbatim, which can contain "\r\n" (issue #6942): a simple-string
      // reply is CRLF-terminated, so that payload would split into two frames and desync the connection.
      // The bulk-string encoding is length-prefixed and carries the CRLF as payload instead.
      respondValue((String) list.get(1), true);
    else {
      value.append("+");
      value.append("PONG");
    }
  }

  /**
   * Authenticates the connection against ArcadeDB's server security. Only the two-argument form
   * {@code AUTH <username> <password>} is supported: ArcadeDB has no anonymous "default" user, so the
   * single-argument Redis form is rejected. On success the authenticated principal is retained for the
   * life of the connection and bound into {@link DatabaseContext} on every database access, so the
   * engine's per-user permission gates enforce for Redis callers exactly as they do for the HTTP,
   * Postgres and MongoDB transports.
   */
  private void auth(final List<Object> list) {
    final String userName;
    final String password;
    if (list.size() == 3) {
      userName = (String) list.get(1);
      password = (String) list.get(2);
    } else if (list.size() == 2) {
      // Single-argument AUTH targets Redis' "default" user, which ArcadeDB does not model.
      markUnauthenticated();
      throw RedisException.withKind("WRONGPASS", "ArcadeDB requires the 'AUTH <username> <password>' form");
    } else
      // ERR is already respErrorPrefix()'s default kind, so the message no longer needs to repeat it.
      throw new RedisException("wrong number of arguments for 'auth' command");

    try {
      markAuthenticated(server.getSecurity().authenticate(userName, password, null));
      value.append("+OK");
    } catch (final ServerSecurityException e) {
      markUnauthenticated();
      throw RedisException.withKind("WRONGPASS", "invalid username-password pair or user is disabled");
    }
  }

  /**
   * Marks the connection authenticated and lifts the pre-authentication idle read timeout (issue #5912):
   * unlike the bounded handshake window enforced before authentication, an authenticated RESP client is
   * expected to keep a long-lived, often idle connection open between commands.
   */
  private void markAuthenticated(final ServerSecurityUser user) {
    this.authenticatedUser = user;
    releasePreAuthTicket();
    try {
      channel.socket.setSoTimeout(0);
    } catch (final SocketException e) {
      // setSoTimeout() only throws on an already-broken/closed socket (review on #5965): there is nothing
      // left to hold open in that case, so logging and moving on - rather than failing the whole
      // authentication - is safe. The connection dies on its next read/write either way.
      LogManager.instance().log(this, Level.FINE, "Redis wrapper: unable to lift the idle read timeout after authentication", e);
    }
  }

  /**
   * Marks the connection unauthenticated and (re-)arms the bounded pre-authentication idle read timeout
   * (issue #5912 follow-up, review on #5965): a connection that authenticated once has its timeout lifted
   * to infinite by {@link #markAuthenticated}. If it then fails a subsequent AUTH/HELLO re-authentication
   * attempt on the same connection, {@code authenticatedUser} goes back to null - and without this, the
   * infinite timeout would stay in place, breaking the invariant that "unauthenticated" always implies the
   * bounded handshake timeout applies.
   */
  private void markUnauthenticated() {
    this.authenticatedUser = null;
    final int handshakeTimeout = server.getConfiguration().getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
    try {
      channel.socket.setSoTimeout(Math.max(handshakeTimeout, 0));
    } catch (final SocketException e) {
      // As in markAuthenticated(): setSoTimeout() only throws on an already-broken/closed socket, so there
      // is no live connection left for the un-restored timeout to matter on - the "unauthenticated implies
      // bounded timeout" invariant this method exists for has nothing left to protect in that case.
      LogManager.instance().log(this, Level.FINE, "Redis wrapper: unable to restore the idle read timeout after failed authentication", e);
    }
  }

  /**
   * Handles the {@code HELLO [protover [AUTH username password] [SETNAME clientname]]} handshake. Modern Redis clients use it
   * to authenticate and negotiate the protocol version in a single round-trip. Only the AUTH-carrying
   * form is accepted before authentication; a plain HELLO on an unauthenticated connection is rejected
   * with NOAUTH, matching Redis' own behaviour. Both RESP2 and RESP3 protocol versions are accepted but
   * the reply is always encoded as a RESP2 map (a flat array of key/value pairs).
   * <p>
   * The words are read as Redis reads them (issue #11783), and the whole command is checked before anything is done, so a
   * malformed HELLO authenticates nobody: a protover that is not a 64-bit integer is refused as one, an integer other than 2 or 3
   * with {@code NOPROTO}, and every word after it must be an {@code AUTH username password} or a {@code SETNAME clientname}
   * option; any other word, or an option missing its values, is refused with {@code Syntax error in HELLO option '<word>'}. The
   * client name is checked as Redis checks it and otherwise not used: this server has no {@code CLIENT} command to read it back,
   * but the clients that send it (redis-py, Lettuce, go-redis) must not be refused for it.
   */
  private void hello(final List<Object> list) {
    int idx = 1;

    // Optional protocol version.
    if (list.size() > idx) {
      final long proto = parseProtocolVersion((String) list.get(idx));
      if (proto < 2 || proto > 3)
        throw RedisException.withKind("NOPROTO", "unsupported protocol version");
      idx++;
    }

    String userName = null;
    String password = null;
    for (; idx < list.size(); idx++) {
      final String option = (String) list.get(idx);
      final int moreArgs = list.size() - 1 - idx;
      if ("AUTH".equalsIgnoreCase(option) && moreArgs >= 2) {
        userName = (String) list.get(idx + 1);
        password = (String) list.get(idx + 2);
        idx += 2;
      } else if ("SETNAME".equalsIgnoreCase(option) && moreArgs >= 1) {
        checkClientName((String) list.get(idx + 1));
        idx++;
      } else
        // ERR is already respErrorPrefix()'s default kind. The word is the client's own input, echoed on one line
        throw new RedisException("Syntax error in HELLO option '" + errorEcho(option) + "'");
    }

    if (userName != null) {
      try {
        markAuthenticated(server.getSecurity().authenticate(userName, password, null));
      } catch (final ServerSecurityException e) {
        markUnauthenticated();
        throw RedisException.withKind("WRONGPASS", "invalid username-password pair or user is disabled");
      }
    }

    if (authenticatedUser == null)
      throw RedisException.withKind("NOAUTH",
          "HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");

    // RESP2 map reply: a flat array of alternating key/value elements (7 pairs = 14 elements).
    value.append("*14");
    appendHelloEntry("server", Constants.PRODUCT.toLowerCase(Locale.ENGLISH));
    appendHelloEntry("version", Constants.getVersion());
    appendHelloEntry("proto", 2L);
    appendHelloEntry("id", threadId());
    appendHelloEntry("mode", "standalone");
    appendHelloEntry("role", "master");
    // "modules" maps to an empty array.
    appendCrLf();
    respondValue("modules", true);
    appendCrLf();
    value.append("*0");
  }

  /**
   * The protocol version of a HELLO, as Redis reads it: a signed 64-bit integer, or the error Redis answers for anything else.
   * {@code NumberUtils.isIntegerNumber} took the empty string, a lone minus sign and a digit string beyond the int range, and
   * {@code Integer.parseInt} then answered them with the text of its {@code NumberFormatException}; a word that was no number
   * was skipped and read as an option (issue #11783).
   */
  private static long parseProtocolVersion(final String text) {
    final long version;
    try {
      version = Long.parseLong(text);
    } catch (final NumberFormatException e) {
      throw new RedisException("Protocol version is not an integer or out of range");
    }
    // Redis' string2ll takes the canonical form only: parseLong also takes "+3", "03" and non-ASCII digits
    if (!Long.toString(version).equals(text))
      throw new RedisException("Protocol version is not an integer or out of range");
    return version;
  }

  /**
   * A word of the client echoed in an error reply, as Redis echoes it: at most 128 characters, and a line break, which would end
   * the one-line RESP error and start a reply the client never asked for, turned into a space.
   */
  static String errorEcho(final String word) {
    final String bounded = word.length() > 128 ? word.substring(0, 128) : word;
    return bounded.replace('\r', ' ').replace('\n', ' ');
  }

  /** Refuses the client name Redis refuses:an empty one is allowed, a space, a newline or another special character is not. */
  private static void checkClientName(final String name) {
    for (int i = 0; i < name.length(); i++) {
      final char c = name.charAt(i);
      if (c < '!' || c > '~')
        throw new RedisException("Client names cannot contain spaces, newlines or special characters.");
    }
  }

  private void appendHelloEntry(final String key, final Object entryValue) {
    appendCrLf();
    respondValue(key, true);
    appendCrLf();
    respondValue(entryValue, !(entryValue instanceof Number));
  }

  private void select(final List<Object> list) {
    final String dbName = (String) list.get(1);
    // A database an operator holds (a restore, a close database) is not registered but exists: getAuthorizedDatabase below answers it
    // as unavailable, not as a name that is no database (issue #10553). One on disk that nothing opened yet is opened (issue #10567)
    if (!server.isDatabaseOfServer(dbName))
      throw new RedisException("Database '" + dbName + "' not found");

    // Authorize access (and bind the principal) before switching the connection's current database.
    getAuthorizedDatabase(dbName);
    this.selectedDatabaseName = dbName;
    value.append("+");
    value.append("OK");
  }

  /**
   * Resolves a database by name, enforcing that the authenticated user is allowed to access it and
   * binding the user into {@link DatabaseContext} so the engine's per-user permission gates enforce for
   * the subsequent record/index operations. Every command that touches a database MUST resolve it
   * through this method rather than calling {@code server.getDatabaseForOperator(...)} directly, which sees past the marks an operator puts
   * on a name (a restore in progress, a {@code close database}): this method resolves through {@code getDatabaseForClient}.
   */
  private DatabaseInternal getAuthorizedDatabase(final String databaseName) {
    if (authenticatedUser == null)
      throw RedisException.withKind("NOAUTH", "Authentication required.");

    if (!authenticatedUser.canAccessToDatabase(databaseName))
      throw RedisException.withKind("NOPERM", "this user has no permissions to access the database '" + databaseName + "'");

    final DatabaseInternal database;
    try {
      database = (DatabaseInternal) server.getDatabaseForClient(databaseName);
    } catch (final DatabaseNotFoundException e) {
      // A connection can hold the name of a database that was dropped since its SELECT (issue #10794): the answer SELECT gives a name
      // that is no database, in this executor's own bounded words, not the engine's sentence, which names the server's directory and
      // production mode conceals
      throw new RedisException("Database '" + databaseName + "' not found");
    }
    final SecurityDatabaseUser user = authenticatedUser.getDatabaseUser(database);

    if (Thread.currentThread() != this) {
      // not on the connection's own thread: the shortcut below would bind another thread's context
      DatabaseContext.INSTANCE.init(database).setCurrentUser(user);
      return database;
    }

    // This thread serves this connection alone (RedisNetworkListener starts one RedisNetworkExecutor, a Thread, per accepted
    // socket; a pooled model would have to drop this shortcut), so the context the previous command bound is still the thread's: when it
    // holds just the idle transaction of this very database instance, re-binding the user is all init() would do that
    // matters. init() rolls that transaction back and builds a new one, which was one command in ten's worth of time
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context != null && context.transactions.size() == 1) {
      final TransactionContext idle = context.transactions.getFirst();
      if (!idle.isActive() && idle.getDatabase() == database.getWrappedDatabaseInstance()) {
        context.setCurrentUser(user);
        return database;
      }
    }
    DatabaseContext.INSTANCE.init(database).setCurrentUser(user);
    return database;
  }

  /**
   * Resolves the key space and actual key from a potentially prefixed key.
   * Priority: key prefix (dbname.key) > SELECT > default config > connection-local bucket.
   * <p>
   * A database's key space is its global-variable store, read and written by the client's key as it is
   * ({@link DatabaseInternal#getGlobalVariableStore()}, issue #10790): the SQL accessors strip a leading {@code $} and refuse
   * the names SQL reserves, which made {@code $k} the key {@code k} and refused {@code parent}, {@code depth}... A key SQL can name
   * stays visible to it as {@code $key}.
   *
   * @param key the key which may contain a database prefix (e.g., "mydb.mykey")
   */
  private ResolvedKey resolveKey(final String key) {
    // Check for database prefix (dbname.key)
    final int dotPos = key.indexOf('.');
    if (dotPos > 0) {
      final String dbName = key.substring(0, dotPos);
      // Whether the prefix names a database of this server, open or not: one an operator holds (issue #10553), and one on disk that
      // nothing opened yet (issue #10567), which getAuthorizedDatabase opens, or refuses while a snapshot install has it pending.
      // Taken for part of a plain key, the client's value went to the connection-local bucket, answered OK, and was lost for the
      // database
      if (server.isDatabaseOfServer(dbName))
        // A real database prefix: authorize access (throws if not permitted) and bind the principal.
        return new ResolvedKey(key.substring(dotPos + 1), getAuthorizedDatabase(dbName).getGlobalVariableStore());
      // Not a database prefix, treat as regular key.
    }

    // Use selected database (from SELECT command or default config)
    if (selectedDatabaseName != null)
      return new ResolvedKey(key, getAuthorizedDatabase(selectedDatabaseName).getGlobalVariableStore());

    return new ResolvedKey(key, defaultBucket);
  }

  private Object getVariable(final String key) {
    final ResolvedKey resolved = resolveKey(key);
    return resolved.space().get(resolved.key());
  }

  /**
   * @return the previous value of the key, or null if it had none
   */
  private Object setVariable(final String key, final Object value) {
    final ResolvedKey resolved = resolveKey(key);
    return resolved.space().put(resolved.key(), value);
  }

  /**
   * Atomic check-and-set: writes {@code value} only if the key is currently absent.
   *
   * @return the existing value if the key was already set (left untouched), or null if it was absent (now set)
   */
  private Object setVariableIfAbsent(final String key, final Object value) {
    final ResolvedKey resolved = resolveKey(key);
    return resolved.space().putIfAbsent(resolved.key(), value);
  }

  /**
   * Atomic check-and-set: writes {@code value} only if the key is currently present.
   *
   * @return the previous value if the key was set (now replaced), or null if it was absent (left untouched)
   */
  private Object setVariableIfPresent(final String key, final Object value) {
    final ResolvedKey resolved = resolveKey(key);
    final Object[] previous = new Object[1];
    resolved.space().computeIfPresent(resolved.key(), (k, current) -> {
      previous[0] = current;
      return value;
    });
    return previous[0];
  }

  /**
   * Atomic read-modify-write on one key: {@code remapping} sees the current value (or {@code null} when the key is
   * absent) and its result is stored, all as a single operation on the map underneath (issue #7776).
   * <p>
   * This is what INCR/DECR need and what {@link #getVariable} followed by {@link #setVariable} cannot give them:
   * real Redis' single-threaded command loop makes INCR atomic, a counter is the single most common thing INCR is
   * used for, and {@code RedisNetworkExecutor} is a thread per connection with no lock between them - so two
   * connections incrementing one key interleaved their read and their write and lost updates, replying a plausible
   * {@code :<n>} to each. It is the read-modify-write sibling of the check-and-set pair {@link #setVariableIfAbsent}
   * / {@link #setVariableIfPresent} that SET NX/XX already had.
   * <p>
   * {@code remapping} runs while the map holds that key's bin, so it must stay short and must not touch the
   * keyspace again. Throwing out of it - which is how a value INCR cannot operate on is refused - leaves the key
   * unchanged and propagates to the caller.
   *
   * @return the value {@code remapping} returned, i.e. the key's new value
   */
  private Object computeVariable(final String key, final UnaryOperator<Object> remapping) {
    final ResolvedKey resolved = resolveKey(key);
    return resolved.space().compute(resolved.key(), (k, current) -> remapping.apply(current));
  }

  private Object removeVariable(final String key) {
    final ResolvedKey resolved = resolveKey(key);
    return resolved.space().remove(resolved.key());
  }

  private boolean containsVariable(final String key) {
    final ResolvedKey resolved = resolveKey(key);
    return resolved.space().containsKey(resolved.key());
  }

  private Object parseNext() throws IOException {
    return parseNext(0);
  }

  /**
   * Parses the next RESP value from the wire. {@code depth} counts RESP array nesting: a RESP array
   * element can itself be an array, so without a bound a maliciously deep, unauthenticated client payload
   * recurses once per nesting level and overflows the connection thread's JVM stack (issue #5895). The
   * array element count and the bulk-string byte length are bounded the same way, so a single
   * client-declared length like {@code *2000000000\r\n} or {@code $2000000000\r\n} cannot start a parse
   * loop (or a buffer growth) that runs for as long as the client is willing to trickle bytes.
   */
  private Object parseNext(final int depth) throws IOException {
    // depth starts at 0 for the top-level call, so ">=" (not ">") admits exactly maxMultiBulkDepth nested
    // levels (0 .. maxMultiBulkDepth-1) before rejecting - matching the setting's documented default.
    if (depth >= maxMultiBulkDepth)
      throw new RedisProtocolLimitException("Protocol error: RESP array nesting exceeds the maximum allowed depth (" + maxMultiBulkDepth + ")");

    final byte b = readNext();

    if (b == '+')
      // SIMPLE STRING
      return parseValueUntilLF();
    else if (b == ':')
      // INTEGER
      return parseIntUntilLF("integer");
    else if (b == '$') {
      // BULK STRING
      final int size = parseIntUntilLF("bulk length");
      if (size < 0)
        // RESP2 null bulk string ($-1): the header IS the complete, self-terminated token - unlike a
        // present bulk string, there is no trailing CRLF to skip (issue #5911). Mirrors the null/empty
        // array short-circuit below; skipping it here avoided consuming the next token's leading byte.
        // Deliberately treats every negative size as null, not just -1: RESP2 only defines -1, but nothing
        // else about "negative" is meaningful either, and rejecting e.g. $-2 would need its own protocol-
        // error branch for no behavioral benefit over just treating it the same as the one negative value
        // that is defined.
        return null;
      final int bulkLimit = authenticatedUser != null ? maxBulkLength : maxBulkLengthBeforeAuth;
      if (size > bulkLimit)
        throw lengthRefused("bulk", size, bulkLimit, bulkLimit < maxBulkLength);

      final String value = parseChars(size);
      skipLF();
      return value;
    } else if (b == '*') {
      // ARRAY
      final int arraySize = parseIntUntilLF("multibulk length");
      if (arraySize <= 0)
        // RESP2 null array (*-1) or an explicit empty array (*0): nothing to read.
        return new ArrayList<>();
      final int multiBulkLimit = authenticatedUser != null ? maxMultiBulkLength : maxMultiBulkLengthBeforeAuth;
      if (arraySize > multiBulkLimit)
        throw lengthRefused("multibulk", arraySize, multiBulkLimit, multiBulkLimit < maxMultiBulkLength);

      final List<Object> array = new ArrayList<>();
      for (int i = 0; i < arraySize; ++i)
        array.add(parseNext(depth + 1));
      return array;
    } else if (depth == 0)
      // Not a RESP type marker at the start of a command: the inline form RESP defines (a line of space-separated
      // words), which is what nc, telnet and health probes send. Answering it is the only way to resynchronize, since
      // a line is the one framing such a client gives (issue #10597). Stricter than Redis, which reads anything but '*'
      // as inline: a top-level '+', ':' or '$' value is parsed as RESP and refused by executeCommand with a close
      return parseInlineCommand(b);
    else
      // Inside an array RESP has no framing to resynchronize to: logging and reading on wrote two SEVERE records per
      // byte, for as long as the client kept writing (issue #10597)
      throw new RedisProtocolLimitException("Protocol error: expected '$', got '" + printable(b) + "'");
  }

  /**
   * The refusal of a declared length above {@code limit}, in the words Redis gives; {@code beforeAuth} when the limit is the one
   * of a connection that has not authenticated yet, which is lower than the configured one.
   */
  private static RedisProtocolLimitException lengthRefused(final String what, final long declared, final int limit,
      final boolean beforeAuth) {
    return new RedisProtocolLimitException(
        "Protocol error: invalid " + what + " length " + declared + " (maximum allowed is " + limit + (beforeAuth ?
            " before authentication" :
            "") + ")");
  }

  /**
   * Reads an inline command: everything up to LF (a trailing CR is dropped), split into arguments the way Redis splits
   * them, quotes included. The line is bounded like Redis bounds it, so a client that never sends LF is refused once
   * {@link #MAX_INLINE_LENGTH} bytes have arrived instead of being buffered for as long as it keeps writing, and its
   * arguments are bounded by {@code maxMultiBulkLength} like a RESP array's. A blank line, or a line cut short by a
   * shutdown, is an empty command, which gets no reply.
   */
  private List<Object> parseInlineCommand(final byte first) throws IOException {
    byte[] line = new byte[64];
    int length = 0;
    byte b = first;
    while (b != '\n' && !shutdown) {
      if (length >= MAX_INLINE_LENGTH)
        throw new RedisProtocolLimitException("Protocol error: too big inline request");
      if (length == line.length)
        line = Arrays.copyOf(line, Math.min(MAX_INLINE_LENGTH, line.length * 2));
      line[length++] = b;
      b = readNext();
    }
    if (shutdown)
      // closed mid-line: what was read is a truncated command, never to be executed
      return new ArrayList<>();
    if (length > 0 && line[length - 1] == '\r')
      --length;
    final List<Object> args = splitInlineArguments(line, length);
    // the bound on a command's arguments holds for the inline form too, not only for a RESP array
    final int multiBulkLimit = authenticatedUser != null ? maxMultiBulkLength : maxMultiBulkLengthBeforeAuth;
    if (args.size() > multiBulkLimit)
      throw lengthRefused("multibulk", args.size(), multiBulkLimit, multiBulkLimit < maxMultiBulkLength);
    // An HTTP request sent to this port (a browser form posting cross-protocol) would otherwise be read line by line as
    // commands: refused at its first line, as Redis refuses it
    if (!args.isEmpty() && args.getFirst() instanceof String name && (name.equalsIgnoreCase("POST") || name.equalsIgnoreCase(
        "HOST:")))
      throw new RedisProtocolLimitException("Protocol error: possible cross-protocol request ('" + name + "'), refused");
    return args;
  }

  /**
   * Splits an inline command into its arguments with the rules of Redis' {@code sdssplitargs}: words separated by
   * blanks, a double-quoted word with the {@code \n \r \t \b \a \xHH} escapes, a single-quoted word with {@code \'}.
   * A closing quote must end the word.
   */
  static List<Object> splitInlineArguments(final byte[] line, final int length) throws RedisProtocolLimitException {
    final List<Object> args = new ArrayList<>();
    final byte[] current = new byte[length];
    int i = 0;
    while (true) {
      while (i < length && isInlineBlank(line[i]))
        ++i;
      if (i >= length)
        return args;

      int n = 0;
      boolean inDoubleQuotes = false;
      boolean inSingleQuotes = false;
      boolean done = false;
      while (!done) {
        if (inDoubleQuotes) {
          if (i >= length)
            throw new RedisProtocolLimitException("Protocol error: unbalanced quotes in request");
          final byte c = line[i];
          if (c == '\\' && i + 3 < length && line[i + 1] == 'x' && hexDigit(line[i + 2]) >= 0 && hexDigit(line[i + 3]) >= 0) {
            current[n++] = (byte) (hexDigit(line[i + 2]) * 16 + hexDigit(line[i + 3]));
            i += 3;
          } else if (c == '\\' && i + 1 < length) {
            ++i;
            current[n++] = switch (line[i]) {
              case 'n' -> '\n';
              case 'r' -> '\r';
              case 't' -> '\t';
              case 'b' -> '\b';
              case 'a' -> 7;
              default -> line[i];
            };
          } else if (c == '"') {
            if (i + 1 < length && !isInlineBlank(line[i + 1]))
              throw new RedisProtocolLimitException("Protocol error: unbalanced quotes in request");
            done = true;
          } else
            current[n++] = c;
        } else if (inSingleQuotes) {
          if (i >= length)
            throw new RedisProtocolLimitException("Protocol error: unbalanced quotes in request");
          final byte c = line[i];
          if (c == '\\' && i + 1 < length && line[i + 1] == '\'') {
            ++i;
            current[n++] = '\'';
          } else if (c == '\'') {
            if (i + 1 < length && !isInlineBlank(line[i + 1]))
              throw new RedisProtocolLimitException("Protocol error: unbalanced quotes in request");
            done = true;
          } else
            current[n++] = c;
        } else if (i >= length || isInlineBlank(line[i]))
          done = true;
        else if (line[i] == '"')
          inDoubleQuotes = true;
        else if (line[i] == '\'')
          inSingleQuotes = true;
        else
          current[n++] = line[i];

        if (i < length)
          ++i;
      }
      args.add(RedisBinaryCodec.decode(current, n));
    }
  }

  private static boolean isInlineBlank(final byte b) {
    return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == 0x0B || b == '\f';
  }

  private static int hexDigit(final byte b) {
    if (b >= '0' && b <= '9')
      return b - '0';
    if (b >= 'a' && b <= 'f')
      return b - 'a' + 10;
    if (b >= 'A' && b <= 'F')
      return b - 'A' + 10;
    return -1;
  }

  /** A client byte as it can appear in an error reply: printable ASCII as is, anything else as {@code \xHH}. */
  private static String printable(final byte b) {
    return b >= 0x20 && b < 0x7F ? String.valueOf((char) b) : String.format("\\x%02x", b & 0xFF);
  }

  /**
   * Parses a RESP length/integer token as a plain {@code int}, wrapping a malformed (non-numeric) value in
   * {@link RedisProtocolLimitException} instead of letting {@link NumberFormatException} escape uncaught: a
   * bare {@code NumberFormatException} is not an {@link IOException}, so it would kill the connection thread
   * outright rather than getting the same clean {@code -ERR Protocol error} reply and close that {@link #run()}
   * already gives every other malformed-input case.
   */
  private int parseLength(final String raw, final String what) throws RedisProtocolLimitException {
    try {
      return Integer.parseInt(raw);
    } catch (final NumberFormatException e) {
      throw new RedisProtocolLimitException("Protocol error: invalid " + what + " '" + raw + "'");
    }
  }

  /**
   * Reads a RESP length or integer token up to its CRLF and parses it without building a String: a command carries one per
   * argument plus one for the array, so this ran {@code StringBuilder}, {@code toString()} and {@code parseInt} several
   * times per command. The limits and the answers are those of {@link #parseValueUntilLF()} followed by
   * {@link #parseLength}: anything but an optional sign and up to 9 digits goes through {@code Integer.parseInt}, so a
   * malformed or out-of-range token is refused exactly as before, naming its text.
   */
  private int parseIntUntilLF(final String what) throws IOException {
    final int length = readTokenUntilLF();
    int i = 0;
    final boolean negative = length > 0 && tokenBytes[0] == '-';
    if (length > 0 && (negative || tokenBytes[0] == '+'))
      i = 1;
    // up to 9 digits cannot overflow an int
    if (i < length && length - i <= 9) {
      int result = 0;
      for (; i < length; i++) {
        final int digit = tokenBytes[i] - '0';
        if (digit < 0 || digit > 9)
          break;
        result = result * 10 + digit;
      }
      if (i == length)
        return negative ? -result : result;
    }
    return parseLength(new String(tokenBytes, 0, length, StandardCharsets.ISO_8859_1), what);
  }

  /**
   * Consumes the CRLF that ends a bulk string. Anything else means the declared length did not match what was sent, so the
   * stream position can no longer be trusted: refused like every other malformed message (issue #10597).
   */
  private void skipLF() throws IOException {
    final byte b = readNext();
    if (b != '\r')
      throw new RedisProtocolLimitException("Protocol error: expected CRLF after the bulk string, got '" + printable(b) + "'");
    final byte b2 = readNext();
    if (b2 != '\n')
      throw new RedisProtocolLimitException("Protocol error: expected CRLF after the bulk string, got CR then '" + printable(b2) + "'");
  }

  private String parseValueUntilLF() throws IOException {
    return new String(tokenBytes, 0, readTokenUntilLF(), StandardCharsets.ISO_8859_1);
  }

  /**
   * Reads a RESP token up to its CRLF into {@link #tokenBytes} and returns its length: the one reader of simple strings and of
   * length/integer tokens, so the {@link #MAX_TOKEN_LENGTH} bound and the handling of a stray byte after CR cannot drift
   * apart between them.
   */
  private int readTokenUntilLF() throws IOException {
    int length = 0;
    boolean slashR = false;
    while (!shutdown) {
      final byte b = readNext();
      if (!slashR) {
        if (b == '\r')
          slashR = true;
        else {
          if (length >= MAX_TOKEN_LENGTH)
            throw new RedisProtocolLimitException(
                "Protocol error: token exceeds the maximum allowed length (" + MAX_TOKEN_LENGTH + ") without a terminating CRLF");
          tokenBytes[length++] = b;
        }
      } else {
        if (b == '\n')
          break;
        // A CR inside a token is never valid RESP. Logging each following byte and reading on had no bound: the
        // MAX_TOKEN_LENGTH check only counts the bytes before the CR (issue #10597)
        throw new RedisProtocolLimitException("Protocol error: expected CRLF, got CR then '" + printable(b) + "'");
      }
    }
    return length;
  }

  private void respondValue(final Object v, final boolean forceString) {
    if (v == null)
      value.append("$-1");
    else if (!forceString && v instanceof Number) {
      value.append(":");
      value.append(v);
    } else {
      // The RESP bulk-length header is a byte count, not a char count (issue #5907 fallout): a multi-byte
      // UTF-8 character (e.g. accented Latin, CJK, emoji) is 1 String char but more than 1 byte once
      // replyToClient() encodes the whole reply, so v.toString().length() under-declares the length for any
      // non-ASCII value and desyncs the client exactly like a truncated bulk string would.
      // TODO(perf): this encodes `text` to bytes here just to measure its length, then replyToClient()
      // encodes the whole accumulated `value` StringBuilder (including this same text) to bytes again right
      // after - a double UTF-8 encode per non-numeric reply, noticeable for a value near maxBulkLength.
      // Avoiding it cleanly needs `value`'s reply-building to move off a single shared StringBuilder of
      // chars onto something byte-oriented, which is a larger change than this correctness fix warrants.
      final String text = v.toString();
      value.append("$");
      value.append(RedisBinaryCodec.encodedLength(text));
      appendCrLf();
      value.append(text);
    }
  }

  private void appendCrLf() {
    value.append("\r\n");
  }

  /**
   * Reads {@code size} raw bytes and decodes them once with the same charset {@link #replyToClient} encodes
   * with, instead of the previous per-byte {@code (char) b} widening (issue #5907): that widening
   * sign-extended any byte {@code >= 0x80} into the wrong UTF-16 code unit rather than decoding it, mangling
   * every non-ASCII bulk string. Reading into a right-sized {@code byte[]} first - rather than building a
   * {@link StringBuilder} one UTF-16 char at a time and copying it via {@code toString()} - also keeps the
   * transient cost close to the wire size instead of roughly double it. {@code size} is assumed
   * non-negative: the RESP2 null bulk string ({@code $-1}) is handled by the caller before this is reached.
   * <p>
   * {@code size} is what the client declared, not what it has sent: the array starts at the size of the read buffer at most and
   * doubles, once more bytes have arrived, up to {@code size}, so the memory held follows the bytes received. A value that fits
   * the read buffer, the common case, is still read into one array of its own size.
   */
  private String parseChars(final int size) throws IOException {
    byte[] bytes = new byte[Math.min(size, buffer.length)];
    int read = 0;
    // copied a buffer at a time rather than a byte at a time: a 100-byte value used to be 100 calls
    while (read < size && !shutdown) {
      if (posInBuffer >= bytesRead)
        fill();
      if (read == bytes.length)
        // after the read above, so the bigger array is only made for bytes that are there to go in it
        bytes = Arrays.copyOf(bytes, (int) Math.min(size, 2L * bytes.length));
      final int chunk = Math.min(bytes.length - read, bytesRead - posInBuffer);
      System.arraycopy(buffer, posInBuffer, bytes, read, chunk);
      posInBuffer += chunk;
      read += chunk;
    }

    return RedisBinaryCodec.decode(bytes, read);
  }

  private byte readNext() throws IOException {
    if (posInBuffer >= bytesRead)
      fill();
    return buffer[posInBuffer++];
  }

  /**
   * Reads the next bytes the client sent, waiting for them. The replies queued so far are flushed first: the client may be
   * waiting for them before it sends anything more, so a read must never block with replies still held back.
   */
  private void fill() throws IOException {
    flushReplies();

    posInBuffer = 0;
    do {
      bytesRead = channel.inStream.read(buffer);
    } while (bytesRead == 0);

    if (bytesRead == -1)
      throw new EOFException();
  }

  /**
   * Gets a record by RID or index.
   * Formats:
   * - bucketName = database, key = #rid -> get by RID
   * - bucketName = database.indexName, key = value -> get by index
   *
   * @return the record, or null if not found
   * @throws RedisException if key is not a RID when bucketName has no dot
   */
  private Record getRecord(final String bucketName, final String key) {
    final Record record;
    final int pos = bucketName.indexOf(".");
    if (pos < 0) {
      final Database database = getAuthorizedDatabase(bucketName);

      if (key.startsWith("#")) {
        // BY RID: null when there is no such record, as HMGET answers it (#10765)
        record = RedisRecords.lookupByRid(database, RedisRecords.parseRid(key));
      } else {
        throw new RedisException(
            "Retrieving a record by RID, the key must be as #<bucket-id>:<bucket-position>. Example: #13:432");
      }
    } else {
      // BY INDEX
      final String databaseName = bucketName.substring(0, pos);
      final String keyType = bucketName.substring(pos + 1);

      final DatabaseInternal database = getAuthorizedDatabase(databaseName);

      // "not found" only for a key that is not there: never for one a concurrent CREATE or DROP INDEX hid (#9811)
      final Identifiable found = RedisIndexKeys.lookup(database, keyType, key);
      record = found != null ? found.asDocument() : null;
    }
    return record;
  }

  /**
   * Gets a transient value from globalVariables.
   * Used when bucketName has no dot and key doesn't start with #.
   */
  private String getTransientValue(final String databaseName, final String key) {
    final DatabaseInternal database = getAuthorizedDatabase(databaseName);
    final Object value = database.getGlobalVariableStore().get(key);
    return value != null ? value.toString() : null;
  }
}
