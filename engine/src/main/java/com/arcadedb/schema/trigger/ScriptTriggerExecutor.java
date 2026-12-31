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
package com.arcadedb.schema.trigger;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.exception.PartialResultTimeoutException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.polyglot.GraalPolyglotEngine;
import com.arcadedb.query.polyglot.HostClassLookupFilter;
import com.arcadedb.query.polyglot.PolyglotEngineManager;
import com.arcadedb.query.sql.executor.StatementDeadlineScope;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.CreatorScope;
import com.arcadedb.schema.Trigger;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;

/**
 * Executor for JavaScript-based trigger actions using GraalVM Polyglot.
 * Uses a shared GraalVM Engine instance from PolyglotEngineManager for optimal performance.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ScriptTriggerExecutor implements TriggerExecutor {
  /**
   * Host classes a trigger script may resolve through {@code Java.type(...)}. Entries are matched literally by
   * {@link HostClassLookupFilter}: {@code pkg.*} is that package alone and {@code pkg.**} includes subpackages.
   * <p>
   * {@code java.lang.*} is deliberately absent: it let a trigger reach
   * {@code Java.type("java.lang.Runtime").getRuntime().exec(...)} / {@code ProcessBuilder} / {@code System.exit} and
   * obtain OS command execution with only UPDATE_SCHEMA privileges (GHSA-x9f9-r4m8-9xc2). {@code allowCreateProcess(false)}
   * does not stop that, because {@code exec()} is a host method call reached through HostAccess and not GraalVM's guest
   * process API. JavaScript has native String/Math/Number, so dropping {@code java.lang.*} rarely affects real triggers.
   * <p>
   * {@code java.util} is restricted to its own level ({@code java.util.*}) plus the three subpackages made of pure
   * value types and functional interfaces. The recursive {@code java.util.**} would readmit {@code java.util.zip},
   * {@code java.util.jar}, {@code java.util.logging} and {@code java.util.concurrent}: the regex-matched
   * {@code "java.util.*"} used to do exactly that and handed a trigger an arbitrary host-file-read primitive through
   * {@code ZipFile}/{@code JarFile} (GHSA-wx28-2265-f788). The I/O-capable classes that live directly in
   * {@code java.util} - {@code Formatter}, {@code Scanner}, {@code Timer}, {@code ServiceLoader} - are rejected by
   * {@link HostClassLookupFilter#DENIED}, which is enforced on top of this list.
   */
  public static final List<String> ALLOWED_PACKAGES = List.of(//
      "java.util.*",                                        //
      "java.util.function.**",                              //
      "java.util.stream.**",                                //
      "java.util.regex.**",                                 //
      "java.time.**",                                       //
      "java.math.**");

  /** How many trigger scripts the current thread is running, one inside the other, whichever the triggers. */
  private static final ThreadLocal<int[]> SCRIPT_DEPTH = ThreadLocal.withInitial(() -> new int[1]);

  private final     String              triggerName;
  private final     String              script;
  /** The trigger the script is the body of, null when it runs on its own: its creator is read at every run. */
  private final     Trigger             trigger;
  /**
   * Serializes the runs of the script: the context is shared by every firing of the trigger, on any thread, so the
   * bindings of a run have to be set, used and removed before another run can touch them. Reentrant, because a script
   * that writes a record of its own type fires the trigger again on the same thread. Taken through {@link #lockRun}.
   */
  private final     ReentrantLock       runLock    = new ReentrantLock();
  /** Guards the build and the close of the context, never held while a script runs, so a close does not wait for it. */
  private final     Object              engineLock = new Object();
  private volatile  GraalPolyglotEngine scriptEngine;

  public ScriptTriggerExecutor(final Trigger trigger) {
    this(trigger.getName(), trigger.getActionCode(), trigger);
  }

  /** A script that is the body of no trigger of a schema, so it has no creator. */
  public ScriptTriggerExecutor(final String triggerName, final String script) {
    this(triggerName, script, null);
  }

  private ScriptTriggerExecutor(final String triggerName, final String script, final Trigger trigger) {
    this.triggerName = triggerName;
    this.script = script;
    this.trigger = trigger;
  }

  /**
   * Refuses a script that does not parse, where the trigger is created (issue #12904): accepted, it failed every later write
   * on the type. Compiled without being run, in a context built like the one the trigger fires in.
   * <p>
   * The context is built for this one check and closed with it: the trigger's own is created lazily, on the thread of its
   * first firing. That is paid once per CREATE TRIGGER, a DDL statement, on the shared GraalVM engine that keeps the compiled
   * code, and never on a write path.
   * <p>
   * Only a syntax error refuses the trigger. A check that could not be made at all (the context cannot be built, the
   * JavaScript language is not installed in this runtime) is not the caller's mistake and says nothing about the script, so
   * the trigger is accepted as it was before the check existed, and fails when it fires if the cause is still there.
   *
   * @throws CommandParsingException when the script has a syntax error
   */
  public static void checkSyntax(final Database database, final String triggerName, final String script) {
    try (final GraalPolyglotEngine engine = GraalPolyglotEngine.newBuilder(database,
            PolyglotEngineManager.getInstance().getSharedEngine())
        .setLanguage("js")
        .setAllowedPackages(ALLOWED_PACKAGES)
        .build()) {
      engine.parse(script);
    } catch (final PolyglotException e) {
      if (e.isSyntaxError())
        throw new CommandParsingException(
            "JavaScript trigger '" + triggerName + "' does not parse: " + GraalPolyglotEngine.endUserMessage(e, true), e);
      LogManager.instance().log(ScriptTriggerExecutor.class, Level.WARNING,
          "The syntax of JavaScript trigger '%s' could not be checked, the trigger is accepted unchecked: %s", e, triggerName,
          GraalPolyglotEngine.endUserMessage(e, true));
    } catch (final IllegalArgumentException | IllegalStateException e) {
      // What GraalVM raises for a language that is not installed, or an engine already closed
      LogManager.instance().log(ScriptTriggerExecutor.class, Level.WARNING,
          "The syntax of JavaScript trigger '%s' could not be checked, the trigger is accepted unchecked: %s", e, triggerName,
          e.getMessage());
    }
  }

  @Override
  public boolean execute(final Database database, final Record record, final Record oldRecord) {
    final int outerNesting = UserCodeNesting.enter(database, "JavaScript trigger", triggerName);
    try {
      return executeNested(database, record, oldRecord);
    } finally {
      UserCodeNesting.exit(outerNesting);
    }
  }

  private boolean executeNested(final Database database, final Record record, final Record oldRecord) {
    try {
      // Context variables of this run only
      final Object scriptRecord = TriggerRecordProxy.of(record);
      final Object scriptOldRecord = oldRecord == null ? null : TriggerRecordProxy.of(oldRecord);
      final Map<String, Object> bindings = oldRecord == null ?
          Map.of("record", scriptRecord, "$record", scriptRecord) :
          Map.of("record", scriptRecord, "$record", scriptRecord, "oldRecord", scriptOldRecord, "$oldRecord", scriptOldRecord);

      final Value result = runAsCreator(database, bindings, record, oldRecord);

      // If script returns a boolean false, abort the operation
      if (result != null && result.isBoolean() && !result.asBoolean()) {
        return false;
      }

      return true;
    } catch (final PartialResultTimeoutException e) {
      // The rows produced so far can be answered without the rest, a trigger cannot be left half run: the statement fails
      throw new TimeoutException(e.getMessage(), e);
    } catch (final QueryTerminatedException | TimeoutException | UserCodeNesting.UserCodeNestingException e) {
      // Stopped on request or by the deadline of the statement, or nested too deep: not a fault of the trigger
      throw e;
    } catch (final PolyglotException e) {
      rethrowNestingRefusal(e);
      throw failure(e);
    } catch (final Exception e) {
      LogManager.instance().log(this, TriggerFailures.logLevel(e), "Error executing JavaScript trigger '%s': %s", e,
          triggerName, e.getMessage());
      throw new TriggerExecutionException("JavaScript trigger '" + triggerName + "' failed: " + e.getMessage(), e);
    }
  }

  /**
   * The failure of the script, carrying as its cause what failed rather than the {@link PolyglotException} around it, so every
   * protocol classifies a trigger failure as what its body hit. The classification is the one a script command has
   * ({@link GraalPolyglotEngine#isRaisedByGuest}):
   * <ul>
   * <li>a Java exception a host call raised (a statement the script ran on a type that does not exist) is that exception.
   * GraalVM does not chain it as the cause of the polyglot one, which holds the guest stack and rides along as suppressed;</li>
   * <li>an error the script itself threw or ran into - {@code throw new Error(...)}, the documented way for a trigger to refuse
   * a write, or a {@code TypeError} - is the trigger refusing the write, a {@link ValidationException}. The engine cannot tell
   * a deliberate {@code throw} from a mistake in the script, and either way the write is refused with the script's message;</li>
   * <li>a script that does not parse is not a refusal: {@code CREATE TRIGGER} refuses one (issue #12904), so it is a trigger
   * that was stored before that check or accepted unchecked, a broken definition the writer can do nothing about. It stays a
   * server fault, and so does anything else (an internal error of the language, a cancellation, an exit, exhausted
   * resources).</li>
   * </ul>
   */
  private TriggerExecutionException failure(final PolyglotException e) {
    final String message = "JavaScript trigger '" + triggerName + "' failed: " + GraalPolyglotEngine.endUserMessage(e, true);
    final Throwable cause;
    if (e.isHostException())
      cause = e.asHostException();
    else if (GraalPolyglotEngine.isRaisedByGuest(e) && !e.isSyntaxError())
      cause = new ValidationException(message, e);
    else
      cause = e;
    LogManager.instance().log(this, TriggerFailures.logLevel(cause), "Error executing %s", e, message);
    final TriggerExecutionException failure = new TriggerExecutionException(message, cause);
    if (e.isHostException())
      failure.addSuppressed(e);
    return failure;
  }

  /**
   * The refusal of a function or trigger nested too deep, raised by a statement the script ran, reaches here as the host exception
   * of a {@link PolyglotException}. It is the caller's mistake, not a failure of this script: it goes on as itself.
   */
  private static void rethrowNestingRefusal(final PolyglotException e) {
    if (e.isHostException() && e.asHostException() instanceof UserCodeNesting.UserCodeNestingException refusal)
      throw refusal;
  }

  /**
   * A BEFORE READ trigger has no record to bind - see {@link TriggerExecutor#executeBeforeRead}. The identity is
   * bound instead, so the script can still address WHICH record is being read; {@code record}/{@code $record} are
   * deliberately not set, so a script that expects them fails visibly instead of silently seeing nothing.
   */
  @Override
  public boolean executeBeforeRead(final Database database, final RID rid) {
    final int outerNesting = UserCodeNesting.enter(database, "JavaScript trigger", triggerName);
    try {
      return executeBeforeReadNested(database, rid);
    } finally {
      UserCodeNesting.exit(outerNesting);
    }
  }

  private boolean executeBeforeReadNested(final Database database, final RID rid) {
    try {
      final Value result = runAsCreator(database, Map.of("rid", rid, "$rid", rid), null, null);

      return result == null || !result.isBoolean() || result.asBoolean();
    } catch (final PartialResultTimeoutException e) {
      // The rows produced so far can be answered without the rest, a trigger cannot be left half run: the statement fails
      throw new TimeoutException(e.getMessage(), e);
    } catch (final QueryTerminatedException | TimeoutException | UserCodeNesting.UserCodeNestingException e) {
      // Stopped on request or by the deadline of the statement, or nested too deep: not a fault of the trigger
      throw e;
    } catch (final PolyglotException e) {
      rethrowNestingRefusal(e);
      throw failure(e);
    } catch (final Exception e) {
      LogManager.instance().log(this, TriggerFailures.logLevel(e), "Error executing JavaScript trigger '%s': %s", e,
          triggerName, e.getMessage());
      throw new TriggerExecutionException("JavaScript trigger '" + triggerName + "' failed: " + e.getMessage(), e);
    }
  }

  /** Runs the script as the creator of the trigger, whoever fired it, see {@link CreatorScope}. */
  private Value runAsCreator(final Database database, final Map<String, Object> bindings, final Record record, final Record oldRecord)
      throws IOException {
    try (final CreatorScope scope = CreatorScope.openForTrigger(database, trigger != null ? trigger.getCreator() : null, triggerName,
        true)) {
      scope.checkMayReceive(record);
      scope.checkMayReceive(oldRecord);
      return run(database, bindings);
    }
  }

  /**
   * Evaluates the script with {@code bindings} visible to it and to nobody else: they are bound, the script runs and they
   * are taken off again (what they displaced is put back, a nested firing on the same thread relies on it) within one
   * hold of {@link #runLock}.
   */
  private Value run(final Database database, final Map<String, Object> bindings) throws IOException {
    final int[] depth = SCRIPT_DEPTH.get();
    lockRun(database, depth[0] > 0);
    depth[0]++;
    try {
      final GraalPolyglotEngine engine = engine(database);
      final Map<String, Value> displaced = engine.setAttributes(bindings);
      try {
        // Interrupted if the statement firing the trigger is terminated (issue #9689) or its deadline passes
        return engine.runTerminable(RunningQuery.current(), "the trigger", StatementDeadlineScope.current(), () -> engine.eval(script));
      } finally {
        try {
          engine.restoreAttributes(displaced);
        } catch (final RuntimeException e) {
          LogManager.instance().log(this, Level.WARNING, "Error removing the bindings of trigger '%s': %s", e, triggerName,
              e.getMessage());
        }
      }
    } finally {
      depth[0]--;
      runLock.unlock();
    }
  }

  /**
   * Takes {@link #runLock}, never waiting past the deadline or the termination of the statement firing the trigger. A thread that is
   * running no trigger script otherwise waits for as long as it takes. One that is already
   * inside a script holds the lock of that one, which the holder of this lock may be waiting for in turn (two triggers
   * writing to each other's types): it waits no longer than a commit waits for its locks
   * ({@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT}, 0 or less for no limit), then fails and lets go.
   */
  private void lockRun(final Database database, final boolean nested) {
    // Free, or already held by this thread
    if (runLock.tryLock())
      return;

    final long timeout = nested ? database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT) : 0;
    final WorkGuard guard = WorkGuard.forCommandDeadline(StatementDeadlineScope.current());
    if (timeout <= 0) {
      guard.lock(runLock);
      return;
    }

    try {
      if (!guard.tryLock(runLock, timeout))
        throw new LockTimeoutException(
            "Timeout of " + timeout + "ms waiting for the script of trigger '" + triggerName + "', busy with another firing");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new LockTimeoutException("Interrupted while waiting for the script of trigger '" + triggerName + "'", e);
    }
  }

  /**
   * The script context, created on the first firing (lazy initialization) over the shared GraalVM Engine of
   * {@link PolyglotEngineManager}, for better performance. Built once, whatever the number of threads firing the trigger.
   */
  private GraalPolyglotEngine engine(final Database database) {
    GraalPolyglotEngine engine = scriptEngine;
    if (engine == null) {
      synchronized (engineLock) {
        engine = scriptEngine;
        if (engine == null) {
          engine = GraalPolyglotEngine.newBuilder(database, PolyglotEngineManager.getInstance().getSharedEngine())
              .setLanguage("js")
              .setAllowedPackages(ALLOWED_PACKAGES)
              .build();
          scriptEngine = engine;
        }
      }
    }
    return engine;
  }

  @Override
  public void close() {
    final GraalPolyglotEngine engine;
    synchronized (engineLock) {
      engine = scriptEngine;
      scriptEngine = null;
    }
    if (engine != null) {
      try {
        // Cancels a script still running on the context: closing does not wait for it
        engine.close();
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Error closing script engine for trigger '%s'", e, triggerName);
      }
    }
    // Note: The shared Engine is managed by PolyglotEngineManager and should not be closed here
  }
}
