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
package com.arcadedb.redis.query;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.GlobalVariableStore;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.RetryScope;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.Record;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.redis.RedisCommandArity;
import com.arcadedb.redis.RedisCounterOperations;
import com.arcadedb.redis.RedisException;
import com.arcadedb.redis.RedisIndexKeys;
import com.arcadedb.redis.RedisRecords;
import com.arcadedb.redis.RedisReplyHeap;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CollectionUtils;

import java.util.*;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Query engine for executing Redis commands via the HTTP API.
 * Supports Redis commands in text format (e.g., "GET key", "SET key value").
 * <p>
 * Supported commands:
 * <ul>
 *   <li>RAM commands (in-memory bucket): PING, SET, GET, GETDEL, EXISTS, INCR, INCRBY, INCRBYFLOAT, DECR, DECRBY</li>
 *   <li>Persistent commands (database operations): HSET, HGET, HMGET, HEXISTS, HDEL</li>
 *   <li>Transaction commands: MULTI, EXEC, DISCARD</li>
 * </ul>
 * <p>
 * Multiple commands can be executed using:
 * <ul>
 *   <li>MULTI/EXEC transaction blocks (official Redis syntax)</li>
 *   <li>Newline-separated commands (batch execution)</li>
 * </ul>
 *
 * @see <a href="https://github.com/ArcadeData/arcadedb/issues/1010">Issue #1010</a>
 */
public class RedisQueryEngine implements QueryEngine {
  public static final String ENGINE_NAME = "redis";

  private final DatabaseInternal database;

  // Pattern to parse Redis commands - handles quoted strings and JSON
  // Batch separator: any line break, as the executor has always split on (String.split("\\R")).
  private static final Pattern LINE_SEPARATOR = Pattern.compile("\\R");
  private static final Pattern COMMAND_PATTERN = Pattern.compile("(\\{[^{}]*(?:\\{[^{}]*\\}[^{}]*)*\\})|\"([^\"]*)\"|'([^']*)'|(\\S+)");
  private static final String RAM_OVERLAY_ATTACHMENT = "redis.ramOverlay";
  // The RESP kind of the one RedisException that is not the caller's mistake: a transient condition of the server (issue #14112)
  private static final String RETRYABLE_KIND = "TRYAGAIN";
  /** The commands that take a value from the shared RAM map and so keep a {@link RamSlot} across retries. */
  private static final Set<String> RAM_SLOT_COMMANDS = Set.of("INCR", "INCRBY", "INCRBYFLOAT", "DECR", "DECRBY", "GETDEL");

  protected RedisQueryEngine(final DatabaseInternal database) {
    this.database = database;
  }

  @Override
  public String getLanguage() {
    return ENGINE_NAME;
  }

  /**
   * Classifies what {@link #executeRedisCommand(String)} will actually run. A newline-separated batch runs EVERY
   * line, so it is analyzed line by line with the same split and the same skipped lines as the executor, and the
   * answers are folded: idempotent only if every command is, operation types the union of all of them - the way
   * {@code SQLScriptQueryEngine.analyze} folds a script. Classifying the whole text by its first verb declared a
   * batch opening with a read idempotent and read-only however many writes followed it, which defeated both the
   * query endpoint's refusal of writes and the streaming gate that reads this answer (issue #8247).
   * <p>
   * MULTI, EXEC and DISCARD are classified like any other verb outside the read list, so a transaction block is
   * never idempotent: a block only exists to contain writes, and one that holds only reads loses nothing by being
   * sent to the command endpoint.
   */
  @Override
  public AnalyzedQuery analyze(final String query) {
    final String[] lines = splitBatch(query);
    if (lines.length <= 1) {
      // Single command: the executor runs the text as-is, without the batch's comment skipping.
      final List<String> parts = parseCommand(query);
      if (parts.isEmpty())
        return analyzed(true, CollectionUtils.singletonSet(OperationType.READ));
      final String cmd = parts.getFirst().toUpperCase(Locale.ENGLISH);
      return analyzed(isIdempotentCommand(cmd), detectRedisOperationTypes(cmd));
    }

    boolean idempotent = true;
    final Set<OperationType> ops = EnumSet.noneOf(OperationType.class);
    for (final String line : lines) {
      final String trimmed = line.trim();
      if (isSkippedBatchLine(trimmed))
        continue;
      final List<String> parts = parseCommand(trimmed);
      if (parts.isEmpty())
        continue;
      final String cmd = parts.getFirst().toUpperCase(Locale.ENGLISH);
      idempotent &= isIdempotentCommand(cmd);
      ops.addAll(detectRedisOperationTypes(cmd));
    }
    if (ops.isEmpty())
      ops.add(OperationType.READ);

    return analyzed(idempotent, Collections.unmodifiableSet(ops));
  }

  private static AnalyzedQuery analyzed(final boolean isIdempotent, final Set<OperationType> ops) {
    return new AnalyzedQuery() {
      @Override
      public boolean isIdempotent() {
        return isIdempotent;
      }

      @Override
      public boolean isDDL() {
        return false;
      }

      @Override
      public Set<OperationType> getOperationTypes() {
        return ops;
      }
    };
  }

  /**
   * Splits the text into the lines the executor runs. Shared by {@link #analyze(String)} and
   * {@link #executeRedisCommand(String)} so the analysis cannot drift from what is executed: more than one element
   * means batch execution.
   */
  private static String[] splitBatch(final String query) {
    return LINE_SEPARATOR.split(query);
  }

  /**
   * A batch line the executor does not run: blank, or a {@code #} / {@code //} comment. Only applies in batch
   * mode; a single-line command is run as written.
   */
  private static boolean isSkippedBatchLine(final String trimmed) {
    return trimmed.isEmpty() || trimmed.startsWith("#") || trimmed.startsWith("//");
  }

  private static boolean isIdempotentCommand(final String cmd) {
    return switch (cmd) {
      case "GET", "EXISTS", "HGET", "HEXISTS", "HMGET", "PING" -> true;
      default -> false;
    };
  }

  private static Set<OperationType> detectRedisOperationTypes(final String cmd) {
    return switch (cmd) {
      case "GET", "EXISTS", "HGET", "HEXISTS", "HMGET", "PING" -> CollectionUtils.singletonSet(OperationType.READ);
      case "SET", "HSET", "HMSET" -> Set.of(OperationType.CREATE, OperationType.UPDATE);
      case "INCR", "INCRBY", "INCRBYFLOAT", "DECR", "DECRBY" -> CollectionUtils.singletonSet(OperationType.UPDATE);
      case "GETDEL", "HDEL" -> CollectionUtils.singletonSet(OperationType.DELETE);
      default -> Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    };
  }

  @Override
  public ResultSet query(final String query, final ContextConfiguration configuration, final Map<String, Object> parameters) {
    checkIdempotent(query);
    return executeRedisCommand(query);
  }

  @Override
  public ResultSet query(final String query, final ContextConfiguration configuration, final Object... parameters) {
    checkIdempotent(query);
    return executeRedisCommand(query);
  }

  @Override
  public ResultSet command(final String query, final ContextConfiguration configuration, final Map<String, Object> parameters) {
    return executeRedisCommand(query);
  }

  @Override
  public ResultSet command(final String query, final ContextConfiguration configuration, final Object... parameters) {
    return executeRedisCommand(query);
  }

  private void checkIdempotent(final String query) {
    final AnalyzedQuery analyzed = analyze(query);
    if (!analyzed.isIdempotent())
      throw new CommandParsingException("Non-idempotent Redis command cannot be executed on the query endpoint. Use the command endpoint instead");
  }

  private ResultSet executeRedisCommand(final String query) {
    // What the answers of HMGET take is accounted to the budget the queries share for as long as they are held: the result set owns
    // the heap and gives it back when it is closed, and a command that fails gives it back here
    final RedisReplyHeap heap = new RedisReplyHeap("HMGET reply");
    boolean answered = false;
    try {
      // Check if this is a multi-command query (contains newlines). Same split as analyze(), which must see
      // exactly the commands that run here (issue #8247).
      final String[] lines = splitBatch(query);
      final ResultSet resultSet;
      if (lines.length > 1)
        resultSet = executeMultipleCommands(lines, heap);
      else
        // Single command execution
        resultSet = executeSingleCommand(query, heap);
      answered = true;
      return resultSet;
    } catch (final RedisException e) {
      // The refusals this module raises are the CALLER's mistakes: "value is not an integer or out of range", "value is not a valid
      // float", "increment or decrement would overflow", a composite index key that is not a JSON array. The RESP wire of the same
      // server answers them with the Redis error reply, so the HTTP surface must answer them as the client errors they are instead of
      // a 500 "Internal error" that every monitoring counts as an availability problem (issue #14112). Translated the one way this
      // engine translates every such refusal (the argument count, a malformed RID), so the exception a caller reads does not depend
      // on which check refused the command.
      // The one exception is the refusal that carries the RESP kind TRYAGAIN (RedisIndexKeys.lookup: the index is being created,
      // rebuilt or dropped, issue #9811). The command is right and the same one succeeds a moment later, so it is the retryable
      // refusal the wire already makes of it: a 503 the client sends again, not a 400 it must never repeat.
      if (RETRYABLE_KIND.equals(e.getKind()))
        throw new NeedRetryException(e.getMessage(), e);
      throw badRequest(e);
    } catch (final CommandParsingException | SchemaException e) {
      // a missing index is the caller's mistake (issue #11384): neither a server error logged SEVERE nor a command that cannot be read
      throw e;
    } catch (final QueryHeapBudgetExceededException | HeapLimitExceededException e) {
      // The answer did not fit the heap budget the queries share: refused as such (HTTP 503 while other queries hold it), not as a
      // command that could not be read, and not logged as an error of the server
      throw e;
    } catch (final SecurityException e) {
      // The refusal of the user: answered as such, as every other surface does
      throw e;
    } catch (final NeedRetryException | DuplicatedKeyException e) {
      // Unwrapped rather than folded into the branch below: a conflict a write command's own
      // `database.transaction(...)` (or the HTTP auto-commit wrapper around this whole call) is set up to
      // retry is not "an error executing the Redis command" the way a malformed command is. Wrapping it into
      // CommandParsingException here - as every other exception is, below - defeated retrying at BOTH levels:
      // neither `LocalDatabase.transaction`'s own `catch (NeedRetryException | DuplicatedKeyException)` nor
      // DatabaseAbstractHandler's identical one recognizes the wrapped type, so an MVCC conflict that a second
      // attempt would have committed was answered as a hard failure on the first, whichever level the
      // transaction that took the conflict belonged to (found while fixing issue #8037's retry-duplication bug
      // in this same class).
      throw e;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error executing Redis command: " + query, e);
      throw new CommandParsingException("Error executing Redis command", e);
    } finally {
      if (!answered)
        heap.close();
    }
  }

  /**
   * Executes a batch: every line, in order. A command outside a MULTI block runs on its own, the commands between
   * MULTI and EXEC run as one atomic transaction, and the commands between MULTI and DISCARD are dropped. The reply
   * is one entry per command that ran, in batch order, so a batch with no DISCARD answers exactly one entry per
   * command line. A batch whose only content is a discarded block answers {@code "OK"}, as DISCARD does.
   * <p>
   * The whole batch is planned before anything runs, so a malformed one (EXEC or DISCARD without MULTI, nested MULTI,
   * MULTI without EXEC) is refused before any of its commands has had an effect. Returning from the middle of the
   * loop at the first EXEC or DISCARD silently dropped every line after it, ran the commands before MULTI inside the
   * transaction, and let an EXEC with no MULTI commit the prefix (issue #8297).
   */
  private ResultSet executeMultipleCommands(final String[] lines, final RedisReplyHeap heap) {
    // A String is a command run on its own, a List<String> the commands of a block that EXEC commits.
    final List<Object> plan = new ArrayList<>(lines.length);
    List<String> block = null;
    boolean discarded = false;

    for (final String line : lines) {
      final String trimmed = line.trim();
      if (isSkippedBatchLine(trimmed))
        continue; // Skip empty lines and comments (analyze() skips the same ones)

      final String upperCmd = trimmed.toUpperCase(Locale.ENGLISH);
      switch (upperCmd) {
      case "MULTI" -> {
        if (block != null)
          throw new CommandParsingException("MULTI calls can not be nested");
        block = new ArrayList<>();
      }
      case "EXEC" -> {
        if (block == null)
          throw new CommandParsingException("EXEC without MULTI");
        plan.add(block);
        block = null;
      }
      case "DISCARD" -> {
        if (block == null)
          throw new CommandParsingException("DISCARD without MULTI");
        block = null;
        discarded = true;
      }
      default -> {
        if (block != null)
          block.add(trimmed);
        else
          plan.add(trimmed);
      }
      }
    }

    if (block != null)
      throw new CommandParsingException("MULTI without EXEC - transaction not committed");

    if (plan.isEmpty() && discarded)
      return createResultSet("OK", heap);

    final List<Object> results = new ArrayList<>();
    int position = 0;
    for (final Object step : plan) {
      if (step instanceof String command)
        results.add(executeSingleCommandInternal(command, looseSlot(position, command), heap));
      else {
        @SuppressWarnings("unchecked")
        final List<String> commands = (List<String>) step;
        results.addAll(executeTransaction(commands, heap));
      }
      position++;
    }
    return createResultSet(results, heap);
  }

  /**
   * Executes commands in a database transaction and returns one reply per command. The persistent commands (HSET/HDEL)
   * write to the transaction. The RAM commands (SET/GET/GETDEL/INCR/DECR and their variants) work on {@code database}'s
   * global-variables map, which a rollback never touches, so they follow the rules of {@link #ramOverlay()} and
   * {@link RamSlot} instead (issue #8254): a SET is published only when the transaction commits, and an INCR/DECR/GETDEL
   * is applied atomically once, the retry of a conflicting block reusing what its first attempt reserved.
   */
  private List<Object> executeTransaction(final List<String> commands, final RedisReplyHeap heap) {
    // Filled fresh on every attempt and published only once the block has returned, the way
    // MCPToolUtils.collectInTransaction does: `database.transaction(...)` retries the block up to
    // arcadedb.txRetries times on an MVCC conflict, rolling the failed attempt back first, and an accumulator
    // declared outside the block is never reset between attempts - so a single retry publishes the discarded
    // attempt's replies alongside the committed ones (issue #8037). A one-element array rather than
    // MCPToolUtils's own JSONArray[1] holder, because List<Object> is generic and JSONArray is not - the
    // unchecked array-creation warning is suppressed rather than left to accumulate as noise, since nothing
    // else touches this array before the single assignment below.
    @SuppressWarnings("unchecked")
    final List<Object>[] committed = new List[1];

    // One slot per command, taken from the RetryScope of the transaction() call below or, when this block joined an outer
    // transaction, of the call that owns it (the HTTP command endpoint, which re-parses the batch and calls in again on a
    // retry): the slots outlive the attempts, so a retry answers with the value the first attempt already took from the
    // shared map instead of taking another (issue #9322).
    database.transaction(() -> {
      final RetryScope scope = retryScope();
      final List<Object> attemptResults = new ArrayList<>(commands.size());
      for (int i = 0; i < commands.size(); i++) {
        final String command = commands.get(i);
        attemptResults.add(executeSingleCommandInternal(command, slotFor(scope, i, command), heap));
      }
      committed[0] = attemptResults;
    });

    return committed[0];
  }

  /**
   * The RAM writes made while a transaction is active (issue #8254), attached to that transaction: reads made in the
   * same transaction see them, {@link #publishTo} copies them to the global-variables map from the transaction's
   * after-commit callback, and a rollback drops the transaction's attachments and callbacks together, so a write
   * made by an attempt that did not commit is never published. Only absolute values are kept: a SET, and a
   * GETDEL/INCR/DECR on a key this transaction already SET. Keyed to the transaction that really commits - a
   * MULTI/EXEC block's own, the one the HTTP command endpoint wraps the request in, or one the application opened -
   * not to whether one was already active when the block began, which left the block under the HTTP wrapper
   * writing straight through.
   */
  private static final class RamOverlay {
    private final Map<String, Object> values  = new HashMap<>();
    // What every buffered write adds to the global variables, and their sum: asked for when the command runs, not at commit
    private final Map<String, Long>   growths = new HashMap<>();
    private       long                pending;

    boolean hasKey(final String key) {
      return values.containsKey(key);
    }

    Object get(final String key) {
      return values.get(key);
    }

    void set(final GlobalVariableStore store, final String key, final Object value) {
      final long growth = value != null ? store.growthOf(key, value) : 0L;
      final Long previous = growths.get(key);
      final long total = pending - (previous != null ? previous : 0L) + growth;
      if (total > pending)
        store.requireRoom(key, total);
      pending = total;
      growths.put(key, growth);
      values.put(key, value);
    }

    void publishTo(final DatabaseInternal database) {
      final GlobalVariableStore store = database.getGlobalVariableStore();
      for (final Map.Entry<String, Object> entry : values.entrySet())
        // a buffered null is GETDEL's delete
        store.publishAccepted(entry.getKey(), entry.getValue());
    }
  }

  /**
   * The value an INCR/DECR/GETDEL at one position of a MULTI/EXEC block took from the shared map (issue #8254).
   * Those commands answer with a value the caller acts on - a sequence number, a claimed token - so they are applied
   * atomically to the shared map when they run, as in Redis: buffering them in the transaction and replaying the
   * increment at commit let two concurrent callers receive the same number. A retry of the block reuses the value
   * reserved here instead of applying the command again. A block that finally fails does not give it back, the
   * way a database sequence does not: giving it back could hand the same number to a later caller.
   */
  private static final class RamSlot {
    private boolean reserved;
    private Object  value;

    Object reserve(final Object value) {
      this.reserved = true;
      this.value = value;
      return value;
    }
  }


  /**
   * @return the state that survives the attempts of the retried transaction call this request runs under, or null when
   * none is running. A rollback drops a transaction's attachments, so what an INCR/GETDEL took from the shared map
   * cannot live there (issue #9322).
   */
  private RetryScope retryScope() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null ? context.getRetryScope() : null;
  }

  /**
   * The slot of a command run outside a MULTI/EXEC block: kept across the retries of the request, null when none. It is
   * keyed by the command text, so a retry that reaches this position with a different command gets a fresh slot and the
   * effect of that command is applied again instead of answering with another command's value.
   */
  private RamSlot looseSlot(final int index, final String command) {
    return slotFor(retryScope(), index, command);
  }

  /**
   * The slot of a command, or null for one that never applies a non-rollbackable effect (GET, SET, HSET, ...): only
   * INCR/DECR/GETDEL take values from the shared map, so only they need to remember them across a retry. Which commands
   * need one depends on the command text alone, so every attempt of a retry allocates the same positions.
   */
  private static RamSlot slotFor(final RetryScope scope, final int index, final String command) {
    if (scope == null)
      return null;
    // The command name is taken with the same tokenization parseCommand uses (any whitespace separates, a name may be
    // quoted), or a command the parser accepts would be run without a slot and applied again by a retry
    final Matcher matcher = COMMAND_PATTERN.matcher(command.trim());
    if (!matcher.find())
      return null;
    final String name = matcher.group(2) != null ? matcher.group(2) : matcher.group(3) != null ? matcher.group(3) : matcher.group(4);
    if (name == null)
      return null;
    final String upper = name.toUpperCase(Locale.ENGLISH);
    if (RAM_SLOT_COMMANDS.contains(upper))
      // keyed by the position in the block as well as the text: a command without a slot (a SET) that turns up before this
      // one on a retry shifts it, and the reserved reply of the earlier attempt is then not reused for another input
      return scope.nextSlot(index + "#" + command, RamSlot::new);
    return null;
  }

  /**
   * @return the RAM overlay of the active transaction, created and bound to its commit on first use, or null when no
   * transaction is active and a RAM command applies to the global-variables map directly
   */
  private RamOverlay ramOverlay() {
    if (!database.isTransactionActive())
      return null;
    final TransactionContext tx = database.getTransaction();
    RamOverlay overlay = (RamOverlay) tx.getAttachment(RAM_OVERLAY_ATTACHMENT);
    if (overlay == null) {
      final RamOverlay created = new RamOverlay();
      tx.setAttachment(RAM_OVERLAY_ATTACHMENT, created);
      tx.addAfterCommitCallback(() -> created.publishTo(database));
      overlay = created;
    }
    return overlay;
  }

  /**
   * Executes a single command and returns a ResultSet.
   */
  private ResultSet executeSingleCommand(final String query, final RedisReplyHeap heap) {
    final Object result = executeSingleCommandInternal(query, looseSlot(0, query), heap);
    return createResultSet(result, heap);
  }

  /**
   * @param slot the command's {@link RamSlot} inside a MULTI/EXEC block, null outside one
   * @param heap what the answer takes is charged to it, see {@link #hMGet}
   */
  private Object executeSingleCommandInternal(final String query, final RamSlot slot, final RedisReplyHeap heap) {
    final List<String> parts = parseCommand(query);
    if (parts.isEmpty()) {
      throw new CommandParsingException("Empty Redis command");
    }

    final String cmd = parts.getFirst().toUpperCase(Locale.ENGLISH);
    // the table the RESP wire path uses (#9161): a surplus argument is no longer an amount, a missing one no longer defaults, and
    // a hash command takes the count of the form it is written in (#11783)
    try {
      RedisCommandArity.checkQueryLanguage(cmd, parts);
    } catch (final RedisException e) {
      throw badRequest(e);
    }
    return switch (cmd) {
      case "PING" -> ping(parts);
      case "SET" -> set(parts);
      case "GET" -> get(parts);
      case "GETDEL" -> getDel(parts, slot);
      case "EXISTS" -> exists(parts);
      case "INCR" -> incrBy(parts, false, slot);
      case "INCRBY" -> incrBy(parts, false, slot);
      case "INCRBYFLOAT" -> incrBy(parts, true, slot);
      case "DECR" -> decrBy(parts, slot);
      case "DECRBY" -> decrBy(parts, slot);
      case "HSET", "HMSET" -> hSet(parts);
      case "HGET" -> hGet(parts);
      case "HMGET" -> hMGet(parts, heap);
      case "HEXISTS" -> hExists(parts);
      case "HDEL" -> hDel(parts);
      default -> throw new CommandParsingException("Command not found: " + cmd);
    };
  }

  /**
   * A RID argument, refused as a bad request when it is not one, like any other malformed argument: only the parse is converted,
   * so a failure of the lookup that follows still reaches the caller as what it is.
   */
  private static RID parseRid(final String text) {
    try {
      return RedisRecords.parseRid(text);
    } catch (final RedisException e) {
      throw badRequest(e);
    }
  }

  /**
   * A command the caller got wrong (argument count, malformed RID, an amount that is not a number) is a client error, as the
   * per-command checks of this engine always were: a {@link RedisException} would be answered as an internal error (HTTP 500).
   * <p>
   * Every {@link RedisException} that leaves this engine is answered this way, except the one of the kind {@link #RETRYABLE_KIND},
   * so only a refusal of what the caller sent may be raised as one on a path this engine reaches. A fault of the server must be
   * another exception, or it would be answered as a 400.
   */
  private static CommandParsingException badRequest(final RedisException e) {
    return new CommandParsingException(e.getMessage(), e);
  }

  private List<String> parseCommand(final String command) {
    final List<String> parts = new ArrayList<>();
    final Matcher matcher = COMMAND_PATTERN.matcher(command.trim());

    while (matcher.find()) {
      if (matcher.group(1) != null) {
        parts.add(matcher.group(1)); // JSON object
      } else if (matcher.group(2) != null) {
        parts.add(matcher.group(2)); // Double-quoted string
      } else if (matcher.group(3) != null) {
        parts.add(matcher.group(3)); // Single-quoted string
      } else if (matcher.group(4) != null) {
        parts.add(matcher.group(4)); // Unquoted token
      }
    }

    return parts;
  }

  /**
   * The result set owns {@code heap}, what its answer was charged: it is given back when the result set is closed.
   */
  private ResultSet createResultSet(final Object result, final RedisReplyHeap heap) {
    if (result == null)
      return new HeapHoldingResultSet(Collections.emptyIterator(), heap);

    if (result instanceof Record record) {
      // Return documents directly (consistent with SQL/OpenCypher result format)
      final ResultInternal resultInternal = new ResultInternal(record);
      return new HeapHoldingResultSet(Collections.singleton((Result) resultInternal).iterator(), heap);
    }

    final ResultInternal resultInternal = new ResultInternal();
    resultInternal.setProperty("value", result);
    return new HeapHoldingResultSet(Collections.singleton((Result) resultInternal).iterator(), heap);
  }

  /**
   * The answer of a command, holding the heap it was charged until it is closed: the answers of the commands of a batch are held
   * together, and so are they while the response is built from them.
   */
  private static final class HeapHoldingResultSet extends IteratorResultSet {
    private final RedisReplyHeap heap;

    HeapHoldingResultSet(final Iterator<?> iterator, final RedisReplyHeap heap) {
      super(iterator);
      this.heap = heap;
    }

    @Override
    public void close() {
      heap.close();
    }
  }

  // --- RAM Commands (default bucket) ---

  private String ping(final List<String> parts) {
    return parts.size() > 1 ? parts.get(1) : "PONG";
  }

  /**
   * Reads a RAM key: the active transaction's own write first (a buffered null is GETDEL's delete, not "absent"). Every RAM command
   * names the key as the client wrote it, through the store of the global variables rather than the SQL accessors (issue #10790):
   * those strip a leading {@code $} and refuse the names SQL reserves, so {@code $seq} was the key {@code seq} and {@code parent}
   * could not be written. The RESP wire path stores its keys the same way, so the two surfaces name a key by the same string.
   */
  private Object readRamVariable(final String key, final RamOverlay overlay) {
    if (overlay != null && overlay.hasKey(key))
      return overlay.get(key);
    return database.getGlobalVariableStore().get(key);
  }

  /**
   * INCR/DECR on a RAM key. On a key the active transaction already SET, the base is that transaction's own value and
   * the result stays in its overlay. Otherwise it is one atomic {@code compute} on the shared map - the
   * primitive #8248 gave the wire path, because a read followed by a write lets two concurrent INCR calls read the
   * same starting value - applied once per {@link RamSlot}.
   */
  private Object computeRamVariable(final String key, final UnaryOperator<Object> remapping, final RamSlot slot) {
    final GlobalVariableStore store = database.getGlobalVariableStore();
    store.checkMayWrite();
    if (slot != null && slot.reserved)
      return slot.value;
    final RamOverlay overlay = ramOverlay();
    if (overlay != null && overlay.hasKey(key)) {
      final Object newValue = remapping.apply(overlay.get(key));
      overlay.set(store, key, newValue);
      return newValue;
    }
    final Object newValue = store.compute(key, (k, current) -> remapping.apply(current));
    return slot != null ? slot.reserve(newValue) : newValue;
  }

  private String set(final List<String> parts) {
    final String key = parts.get(1);
    final String value = parts.get(2);
    final GlobalVariableStore store = database.getGlobalVariableStore();
    store.checkMayWrite();
    final RamOverlay overlay = ramOverlay();
    if (overlay != null)
      overlay.set(store, key, value);
    else
      store.put(key, value);
    return "OK";
  }

  private Object get(final List<String> parts) {
    return readRamVariable(parts.get(1), ramOverlay());
  }

  /** See {@link #computeRamVariable} for when GETDEL stays in the transaction and when it claims from the shared map. */
  private Object getDel(final List<String> parts, final RamSlot slot) {
    final String key = parts.get(1);
    final GlobalVariableStore store = database.getGlobalVariableStore();
    store.checkMayWrite();
    if (slot != null && slot.reserved)
      return slot.value;
    final RamOverlay overlay = ramOverlay();
    if (overlay != null && overlay.hasKey(key)) {
      final Object previous = overlay.get(key);
      overlay.set(store, key, null);
      return previous;
    }
    // remove atomically returns the previous value - the same reason GETDEL needs it that INCR needs compute (issue #8248): two
    // concurrent GETDEL calls on the same key must not both read it.
    final Object previous = store.remove(key);
    return slot != null ? slot.reserve(previous) : previous;
  }

  private int exists(final List<String> parts) {
    final RamOverlay overlay = ramOverlay();
    int count = 0;
    for (int i = 1; i < parts.size(); i++) {
      if (readRamVariable(parts.get(i), overlay) != null) {
        count++;
      }
    }
    return count;
  }

  /**
   * #8271: THE ARITHMETIC AND VALIDATION ARE THE SAME REMAPPING {@code RedisNetworkExecutor} (THE RESP WIRE
   * PATH) USES, so the two surfaces cannot answer this command differently again - a 64-bit increment, a checked
   * add that refuses to overflow silently, and real Redis' own error text. See {@link #computeRamVariable} for
   * atomicity.
   */
  private Object incrBy(final List<String> parts, final boolean decimal, final RamSlot slot) {
    final String key = parts.get(1);

    if (decimal) {
      // the decimal TEXT, as on the wire (#9058): a Double would lose digits and turn a huge result into Infinity
      return computeRamVariable(key, RedisCounterOperations.incrementByFloat(parts.size() > 2 ? parts.get(2) : "1"), slot);
    }

    final long increment = parts.size() > 2 ? RedisCounterOperations.parseInteger(parts.get(2)) : 1L;
    return (Number) computeRamVariable(key, RedisCounterOperations.incrementBy(increment), slot);
  }

  /** See {@link #incrBy}. */
  private Number decrBy(final List<String> parts, final RamSlot slot) {
    final String key = parts.get(1);
    final long decrement = parts.size() > 2 ? RedisCounterOperations.parseInteger(parts.get(2)) : 1L;

    return (Number) computeRamVariable(key, RedisCounterOperations.decrementBy(decrement), slot);
  }

  // --- Persistent Commands (database operations) ---

  /**
   * HSET command: Creates documents in the database.
   * Syntax: HSET <type> <json> [json ...]
   * Example: HSET Person {"name":"John","age":30}
   */
  private int hSet(final List<String> parts) {
    if (parts.size() < 3) {
      throw new CommandParsingException("HSET requires type and JSON: HSET <type> <json> [json ...]");
    }
    final String typeName = parts.get(1);

    // Counted into a local inside the block and published only once the block has returned, the same way
    // executeTransaction() now does: a holder incremented directly retries under `database.transaction(...)`
    // still carries the rolled-back attempt's count into the one that finally commits (issue #8037).
    final int[] count = {0};

    database.transaction(() -> {
      int created = 0;
      for (int i = 2; i < parts.size(); i++) {
        final JSONObject json = new JSONObject(parts.get(i));
        final DocumentType type = database.getSchema().getType(typeName);

        final MutableDocument document;
        if (type instanceof LocalVertexType) {
          document = database.newVertex(typeName);
        } else if (type instanceof LocalEdgeType edgeType) {
          document = new MutableEdge(database, edgeType, null);
        } else {
          document = database.newDocument(typeName);
        }

        document.fromJSON(json);
        // the reply is the number of records stored: a create a BeforeRecordCreateListener vetoed is not one (issue #9974)
        if (document.saveReportingVeto())
          created++;
      }
      count[0] = created;
    });

    return count[0];
  }

  /**
   * HGET command: Retrieves a document from the database.
   * Syntax: HGET <index> <key>  - retrieves by index
   *         HGET <rid>         - retrieves by RID
   * Examples:
   *   HGET Person[id] 1
   *   HGET #10:5
   */
  private Object hGet(final List<String> parts) {
    if (parts.size() < 2) {
      throw new CommandParsingException("HGET requires index and key: HGET <index> <key> or HGET <rid>");
    }

    final String firstArg = parts.get(1);

    // Check if it's a RID: no record is a null answer, as on the RESP wire path (#10765)
    if (firstArg.startsWith("#"))
      return RedisRecords.lookupByRid(database, parseRid(firstArg));

    // It's an index lookup
    if (parts.size() < 3) {
      throw new CommandParsingException("HGET requires index and key: HGET <index> <key>");
    }

    final String indexName = firstArg;
    final String key = parts.get(2);

    return getRecordByIndex(indexName, key);
  }

  /**
   * HMGET command: Retrieves multiple documents from the database.
   * Syntax: HMGET <index> <key> [key ...]
   *         HMGET <rid> [rid ...]
   * <p>
   * One entry per key: what each entry takes is charged to {@code heap}, the budget the queries share, while the answer is built,
   * which refuses it once it does not fit instead of building it. The charge stays until the result set that holds the answer is closed.
   */
  private List<Object> hMGet(final List<String> parts, final RedisReplyHeap heap) {
    if (parts.size() < 2) {
      throw new CommandParsingException("HMGET requires index/rids and keys: HMGET <index> <key> [key ...] or HMGET <rid> [rid ...]");
    }

    final String firstArg = parts.get(1);
    final List<Object> results = new ArrayList<>();

    // Check if it's RID mode
    if (firstArg.startsWith("#")) {
      for (int i = 1; i < parts.size(); i++) {
        final String rid = parts.get(i);
        if (!rid.startsWith("#")) {
          throw new CommandParsingException("All arguments must be RIDs when first argument is a RID");
        }
        final Record record = RedisRecords.lookupByRid(database, parseRid(rid));
        results.add(record);
        heap.add(HeapEstimator.estimate(record) + HeapEstimator.REFERENCE_BYTES);
      }
    } else {
      // It's an index lookup
      if (parts.size() < 3) {
        throw new CommandParsingException("HMGET requires index and keys: HMGET <index> <key> [key ...]");
      }

      final String indexName = firstArg;
      for (int i = 2; i < parts.size(); i++) {
        final Record record = getRecordByIndex(indexName, parts.get(i));
        results.add(record);
        heap.add(HeapEstimator.estimate(record) + HeapEstimator.REFERENCE_BYTES);
      }
    }
    heap.flush();

    return results;
  }

  /**
   * HEXISTS command: Checks if a document exists in the database.
   * Syntax: HEXISTS <index> <key>
   *         HEXISTS <rid>
   */
  private int hExists(final List<String> parts) {
    if (parts.size() < 2) {
      throw new CommandParsingException("HEXISTS requires index and key: HEXISTS <index> <key> or HEXISTS <rid>");
    }

    final String firstArg = parts.get(1);

    // Check if it's a RID. Only "not found" answers 0: a refused or failed lookup used to be answered 0 too, by a catch of every
    // exception (#10765)
    if (firstArg.startsWith("#"))
      return RedisRecords.lookupByRid(database, parseRid(firstArg)) != null ? 1 : 0;

    // It's an index lookup
    if (parts.size() < 3) {
      throw new CommandParsingException("HEXISTS requires index and key: HEXISTS <index> <key>");
    }

    final String indexName = firstArg;
    final String key = parts.get(2);

    final Record record = getRecordByIndex(indexName, key);
    return record != null ? 1 : 0;
  }

  /**
   * HDEL command: Deletes documents from the database. The forms both surfaces serve answer as on the RESP wire path (#9161).
   * Syntax: HDEL <index> <key> [key ...]
   *         HDEL <rid> [rid ...]
   * Every RID is parsed before anything is deleted, a record that is not there is skipped and not counted, and any other
   * failure of a delete (a vetoing listener, a permission, a conflict) reaches the caller instead of being read as "not found".
   */
  private int hDel(final List<String> parts) {
    if (parts.size() < 2)
      throw badRequest(RedisCommandArity.wrongArity("HDEL"));

    final String firstArg = parts.get(1);
    // Same reasoning as hSet() above: counted into a local inside the block, published only once the block has
    // returned (issue #8037).
    final int[] deleted = {0};

    if (firstArg.startsWith("#")) {
      final Set<RID> rids = new LinkedHashSet<>();
      for (int i = 1; i < parts.size(); i++) {
        final String rid = parts.get(i);
        if (!rid.startsWith("#"))
          throw new CommandParsingException("All arguments must be RIDs when first argument is a RID");
        rids.add(parseRid(rid));
      }
      database.transaction(() -> {
        int removed = 0;
        for (final RID rid : rids)
          removed += RedisRecords.deleteByRid(database, rid) ? 1 : 0;
        deleted[0] = removed;
      });
    } else {
      // It's an index lookup
      if (parts.size() < 3)
        throw badRequest(RedisCommandArity.wrongArity("HDEL"));

      // a missing schema object, not a command that cannot be read (issue #11384)
      if (!database.getSchema().existsIndex(firstArg))
        throw new SchemaException("Index '" + firstArg + "' not found");
      database.transaction(() -> {
        int removed = 0;
        for (int i = 2; i < parts.size(); i++)
          removed += RedisRecords.deleteByKey(database, firstArg, parts.get(i)) ? 1 : 0;
        deleted[0] = removed;
      });
    }

    return deleted[0];
  }

  private Record getRecordByIndex(final String indexName, final String key) {
    final Identifiable found = RedisIndexKeys.lookup(database, indexName, key);
    return found != null ? found.asDocument() : null;
  }

}
