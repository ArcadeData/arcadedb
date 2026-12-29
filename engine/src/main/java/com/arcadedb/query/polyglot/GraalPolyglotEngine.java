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
package com.arcadedb.query.polyglot;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.database.DataEncryption;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.FileManager;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.polyglot.PolyglotFunctionDefinition;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.QueryEngineManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.security.SecurityUser;
import com.arcadedb.utility.DedicatedThreadPool;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.io.IOAccess;

import java.io.Closeable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.File;
import java.io.Flushable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.Reader;
import java.io.Writer;
import java.nio.channels.Channel;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;

/**
 * Polyglot script engine based on GraalVM.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class GraalPolyglotEngine implements AutoCloseable {
  public final         Database            database;
  public final         String              language;
  /**
   * Classes a script may resolve via {@code Java.type(...)}. Entries are literal patterns, see
   * {@link HostClassLookupFilter}. An empty list disables host-class lookup entirely.
   */
  public final         List<String>        allowedPackages;
  /**
   * Extra deny patterns, added on top of {@link HostClassLookupFilter#DENIED} which is always enforced. Deny always
   * wins over {@link #allowedPackages}.
   */
  public final         List<String>        restrictedPackages;
  public final         Context             context;
  private static volatile Set<String>      supportedLanguages;

  /** How long a termination waits for a guest program to unwind before giving up on it (issue #9689). */
  private static final Duration   TERMINATION_INTERRUPT_GRACE = Duration.ofSeconds(5);
  /** How long after an interrupt that did not end the work the next one is sent. */
  private static final long       DEADLINE_INTERRUPT_RETRY_MS = 200;

  /**
   * Host-access policy for scripts. It starts from {@link HostAccess#ALL} (so the bound {@code database} object's public
   * API is usable from a script) but denies the reflection surface that would let a script escape the {@code allowedPackages}
   * whitelist by walking from an already-bound Java object to arbitrary classes - e.g.
   * {@code database.getClass().getClassLoader().loadClass("java.io.File")} (GHSA-48qw-824m-86pr). Denying
   * {@link Class}, {@link ClassLoader} and the {@link java.lang.reflect} member types (with their subclasses) closes every
   * step of that chain - {@code Class.getClassLoader()}, {@code Class.forName()}, {@code Class.getDeclaredConstructor()},
   * {@code ClassLoader.loadClass()} and {@code Method/Constructor/Field} reflective invocation - while leaving normal host
   * method calls on bound objects untouched. Explicit {@code Java.type(...)} lookups remain governed by
   * {@code allowHostClassLookup}/{@code allowedPackages}.
   * <p>
   * It also denies the objects that hold the live, node-local security state of the request (issue #8420):
   * {@code database.getContext()} is public API and hands out the thread's {@link DatabaseContext.DatabaseContextTL},
   * whose {@code getCurrentUser()} returns the real user and whose {@code setCurrentUser()} replaces it, and the user
   * types have public mutators of their cached permissions ({@code addGroup()}, {@code updateDatabaseConfiguration()},
   * ...). A script could change the effective permissions of the request it runs in, on one node only, with nothing
   * persisted or replicated. Denied as whole types rather than method by method, so any other path that returns one of
   * these objects to a script ends at the same wall, and at no cost to the Java callers that authorize every request
   * through them: a {@link HostAccess} only governs what a guest language can reach.
   * <p>
   * A script works with the records, the schema, the transactions and the statements of its database, through
   * {@code database.command(...)} and {@code database.query(...)}. The rest of what the bound objects hand out is for host
   * code: the query engine instances and their registry, the process, thread and executor handles of the JVM, and the file
   * handles of the host and of the database files. They are denied as whole types too, so a method that returns one of
   * them to a script, whichever object it is called on, leaves the script with a value it cannot call anything on. The
   * data, channel and stream interfaces of the file handles are denied with them: a member that one of those interfaces
   * declares too stays callable when only the class is denied. For the same reason the members that {@link Appendable},
   * {@link Readable}, {@link Flushable}, {@link Closeable} and {@link AutoCloseable} declare themselves are denied, but
   * not their subtypes: a type that declares its own {@code close()} or {@code append()}, like a database, a result set or
   * a string builder, keeps it.
   * <p>
   * The configuration of the database, its record listeners and the internals of the transaction are for host code too: a setting is
   * changed with {@code ALTER DATABASE}, an event is handled with a trigger, and a transaction is driven through the database. What a
   * script passes as a callback is called while the call it is passed to runs, or as the user who ran the script: a type whose
   * instances the database keeps and calls on its own later is not one a script can implement ({@link #notFromAScript}).
   */
  private static final HostAccess SANDBOXED_HOST_ACCESS = notFromAScript(HostAccess.newBuilder(HostAccess.ALL)//
      .denyAccess(Class.class)//
      .denyAccess(ClassLoader.class)//
      .denyAccess(java.lang.reflect.AccessibleObject.class)//
      .denyAccess(java.lang.reflect.Member.class)//
      .denyAccess(DatabaseContext.DatabaseContextTL.class)//
      .denyAccess(TransactionContext.class)//
      .denyAccess(ContextConfiguration.class)//
      .denyAccess(RecordEvents.class)//
      .denyAccess(SecurityDatabaseUser.class)//
      .denyAccess(SecurityUser.class)//
      // USERS BELONG TO THE SERVER, NOT TO THE DATABASE A SCRIPT WORKS WITH
      .denyAccess(SecurityManager.class)//
      // QUERY ENGINES: A SCRIPT RUNS STATEMENTS THROUGH database.command()/query(), NEVER THROUGH AN ENGINE INSTANCE
      .denyAccess(QueryEngine.class)//
      .denyAccess(QueryEngine.QueryEngineFactory.class)//
      .denyAccess(QueryEngineManager.class)//
      .denyAccess(DedicatedThreadPool.class)//
      // PROCESS, THREAD AND EXECUTOR HANDLES OF THE JVM
      .denyAccess(Runtime.class)//
      .denyAccess(Process.class)//
      .denyAccess(ProcessBuilder.class)//
      .denyAccess(ProcessHandle.class)//
      .denyAccess(Thread.class)//
      .denyAccess(ThreadGroup.class)//
      .denyAccess(Executor.class)//
      // FILE HANDLES OF THE HOST AND OF THE DATABASE FILES
      .denyAccess(File.class)//
      .denyAccess(Path.class)//
      .denyAccess(RandomAccessFile.class)//
      .denyAccess(FileManager.class)//
      .denyAccess(ComponentFile.class)//
      // THE INTERFACES AND THE STREAMS A HANDLE ALSO ANSWERS THROUGH: A MEMBER THAT AN INTERFACE DECLARES TOO IS STILL CALLABLE
      // THROUGH IT WHEN ONLY THE CLASS IS DENIED
      .denyAccess(DataInput.class)//
      .denyAccess(DataOutput.class)//
      .denyAccess(Channel.class)//
      .denyAccess(InputStream.class)//
      .denyAccess(OutputStream.class)//
      .denyAccess(Reader.class)//
      .denyAccess(Writer.class)//
      // THE ROOT INTERFACES OF THE HANDLES: ONLY THE MEMBERS THEY DECLARE THEMSELVES, NOT THEIR SUBTYPES
      .denyAccess(Appendable.class, false)//
      .denyAccess(Readable.class, false)//
      .denyAccess(Flushable.class, false)//
      .denyAccess(Closeable.class, false)//
      .denyAccess(AutoCloseable.class, false)//
      // A PROXY THAT STANDS FOR A JAVA OBJECT (THE RECORD OF A TRIGGER) REACHES A HOST METHOD AS THAT OBJECT, NEVER AS THE PROXY
      .targetTypeMapping(Value.class, Object.class, GraalPolyglotEngine::isHostBackedProxy,
          GraalPolyglotEngine::hostObjectOfProxy, HostAccess.TargetMappingPrecedence.HIGHEST), //
      FunctionLibraryDefinition.class, FunctionDefinition.class, PolyglotFunctionDefinition.class, DataEncryption.class,
      GraphEngine.EdgeWriteListener.class).build();

  /** Refuses to turn a value of a script into an instance of {@code types}. The instances the database hands to a script are accepted. */
  private static HostAccess.Builder notFromAScript(final HostAccess.Builder builder, final Class<?>... types) {
    for (final Class<?> type : types)
      builder.targetTypeMapping(Value.class, type, value -> !value.isNull() && !value.isHostObject(), value -> {
        throw new ClassCastException("A script cannot implement " + type.getSimpleName());
      }, HostAccess.TargetMappingPrecedence.HIGHEST);
    return builder;
  }

  private static boolean isHostBackedProxy(final Value value) {
    return value.isProxyObject() && value.asProxyObject() instanceof HostBackedProxy;
  }

  private static Object hostObjectOfProxy(final Value value) {
    return ((HostBackedProxy) value.asProxyObject()).hostObject();
  }

  private GraalPolyglotEngine(final Database database, final Engine engine, final String language, final OutputStream output,
      final List<String> allowedPackages, final List<String> restrictedPackages, final long maxExecutionTimeMs) {
    this.database = database;
    this.language = language;
    this.allowedPackages = allowedPackages == null ? Collections.emptyList() : allowedPackages;
    this.restrictedPackages = restrictedPackages;

    // No ResourceLimits here, and none is available: GraalVM CE's only limit is statementLimit(), which is
    // CUMULATIVE over the life of a context and permanently cancels it once reached, so on a context that serves
    // every command of a database it would eventually kill the engine on a legitimate workload. A per-execution
    // context would let it back in, but the engine deliberately shares one so registerFunctions()' declarations
    // survive across commands. The CPU bound is therefore enforced by PolyglotQueryEngine's timeout (which now
    // cancels through Context.interrupt(), not only Thread.interrupt()); there is no allocation bound, because
    // GraalVM CE exposes none (issue #6759).

    //final HostAccess hostAccess = HostAccess.newBuilder(HostAccess.ALL).targetTypeMapping(Double.class, Float.class, null, x -> x.floatValue()).build();

    final Context.Builder builder = Context.newBuilder().engine(engine).//
        //resourceLimits(limits).//
            allowHostAccess(SANDBOXED_HOST_ACCESS).//
            // IOAccess.NONE: deny built-in file/URL access so a script cannot use load(path|url) to read
            // host files or perform SSRF (e.g. fetching cloud metadata), which IOAccess.ALL permitted even
            // when host-class lookup was locked down (GHSA-vwjc-v7x7-cm6g / GHSA-48qw hardening).
            allowIO(IOAccess.NONE).//
            allowNativeAccess(false).//
            allowCreateProcess(false).//
            allowEnvironmentAccess(EnvironmentAccess.NONE).//
            allowCreateThread(false).//
            // PolyglotAccess.NONE: no cross-language eval, so a script cannot pivot into another GraalVM
            // language that might be on the classpath to escape this language's sandbox.
            allowPolyglotAccess(PolyglotAccess.NONE).//
            // Java.type(...) resolution goes through HostClassLookupFilter: allow-list entries are matched
            // LITERALLY (pkg.* = that package only, pkg.** = recursive, anything else = exact class name) and an
            // unconditional deny-list rejects the process/reflection/IO/thread class families. Matching each entry
            // with String.matches() compiled it as a regex, so "java.util.*" also admitted java.util.zip.ZipFile
            // and java.util.jar.JarFile - a complete arbitrary host-file-read primitive (GHSA-wx28-2265-f788).
            allowHostClassLookup(new HostClassLookupFilter(this.allowedPackages, this.restrictedPackages));

    if (output != null)
      builder.out(output);
    else {
      // IGNORE THE OUTPUT
      builder.out(new OutputStream() {
        @Override
        public void write(final int b) {
        }
      });
    }

    context = builder.build();

    Value bindings = context.getBindings(language);

    bindings.putMember("database", database);

    bindings = context.getPolyglotBindings();
    bindings.putMember("database", database);
  }

  public static Builder newBuilder(final Database database, final Engine sharedEngine) {
    return new Builder(database, sharedEngine);
  }

  @Override
  public void close() {
    try {
      context.close(true);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error on closing script context", e);
    }
  }

  public static Set<String> getSupportedLanguages() {
    Set<String> result = supportedLanguages;
    if (result == null) {
      synchronized (GraalPolyglotEngine.class) {
        result = supportedLanguages;
        if (result == null) {
          try {
            // Touching the shared Engine here loads Truffle and every GraalVM language jar on the
            // classpath. Done lazily so a server that never uses polyglot does not pay this cost.
            result = PolyglotEngineManager.getInstance().getSharedEngine().getLanguages().keySet();
          } catch (Throwable e) {
            LogManager.instance().log(GraalPolyglotEngine.class, Level.WARNING, "GraalVM Polyglot Engine: no languages found");
            result = Collections.emptySet();
          }
          supportedLanguages = result;
        }
      }
    }
    return result;
  }

  public static final class Builder {

    private final Database     database;
    private final Engine       engine;
    private       OutputStream output;
    private       List<String> allowedPackages;
    private       List<String> restrictedPackages;
    private       String       language           = "js";
    private       long         maxExecutionTimeMs = 1;

    protected Builder(final Database database, final Engine sharedEngine) {
      this.database = database;
      this.engine = sharedEngine;
    }

    public Builder setLanguage(final String language) {
      if (language != null) {
        this.language = language;
      }
      return this;
    }

    public Builder setMaxExecutionTimeMs(final long maxExecutionTimeMs) {
      this.maxExecutionTimeMs = maxExecutionTimeMs;
      return this;
    }

    public Builder setOutput(final OutputStream output) {
      this.output = output;
      return this;
    }

    public Builder setAllowedPackages(final List<String> allowedPackages) {
      this.allowedPackages = allowedPackages;
      return this;
    }

    public Builder setRestrictedPackages(final List<String> restrictedPackages) {
      this.restrictedPackages = restrictedPackages;
      return this;
    }

    public GraalPolyglotEngine build() {
      return new GraalPolyglotEngine(database, engine, language, output, allowedPackages, restrictedPackages, maxExecutionTimeMs);
    }
  }

  public Value eval(final String script) throws IOException {
    final Source source;
    source = Source.newBuilder(language, script, "src." + language).build();

    synchronized (this) {
      return context.eval(source);
    }
  }

  /**
   * Compiles {@code script} without running it, so a syntax error surfaces as a {@link PolyglotException} whose
   * {@link PolyglotException#isSyntaxError()} is true, and nothing the script does takes effect.
   */
  public void parse(final String script) {
    final Source source = Source.newBuilder(language, script, "src." + language).buildLiteral();

    synchronized (this) {
      context.parse(source);
    }
  }

  public void setAttribute(final String name, final Object value) {
    context.getBindings(language).putMember(name, value);
    context.getPolyglotBindings().putMember(name, value);
  }

  /**
   * Binds {@code parameters} for one evaluation and returns what they displaced, so
   * {@link #restoreAttributes(Map)} can put the bindings back afterwards.
   * <p>
   * Parameters used to be bound and never removed. The context is shared by every caller on the database
   * ({@code PolyglotQueryEngine} is a reusable engine), so a value passed by one command stayed visible to every
   * later one - {@code command("js", "return x", Map.of("x", 5))} followed by {@code command("js", "return x")}
   * returned 5 instead of failing, across callers (issue #6759).
   * <p>
   * A snapshot rather than a plain removal because a parameter may shadow a binding the engine itself owns
   * (a parameter literally named {@code database}, or a function declared through {@link #eval(String)}):
   * removing those would break every subsequent script instead of merely un-leaking one value.
   *
   * @return the displaced value per parameter name, {@code null} for a name that was not bound before
   */
  public Map<String, Value> setAttributes(final Map<String, Object> parameters) {
    final Value languageBindings = context.getBindings(language);
    final Map<String, Value> displaced = new HashMap<>(parameters.size());
    for (final Map.Entry<String, Object> entry : parameters.entrySet()) {
      final String name = entry.getKey();
      displaced.put(name, languageBindings.hasMember(name) ? languageBindings.getMember(name) : null);
      setAttribute(name, entry.getValue());
    }
    return displaced;
  }

  /**
   * Undoes {@link #setAttributes(Map)}: a name that carried a value before the evaluation gets it back, one that
   * did not is removed outright.
   */
  public void restoreAttributes(final Map<String, Value> displaced) {
    for (final Map.Entry<String, Value> entry : displaced.entrySet()) {
      final Value previous = entry.getValue();
      if (previous != null)
        setAttribute(entry.getKey(), previous);
      else
        removeAttribute(entry.getKey());
    }
  }

  /** Unbinds {@code name} from both the language and the polyglot bindings. */
  public void removeAttribute(final String name) {
    removeMember(context.getBindings(language), name);
    removeMember(context.getPolyglotBindings(), name);
  }

  private static void removeMember(final Value bindings, final String name) {
    if (!bindings.hasMember(name))
      return;
    try {
      bindings.removeMember(name);
    } catch (final UnsupportedOperationException e) {
      // A language whose top-level bindings refuse removal (or a member declared non-configurable by the script
      // itself): overwriting with null still stops the value from leaking into the next command.
      bindings.putMember(name, null);
    }
  }

  /**
   * Asks GraalVM to cancel whatever is executing in this context, waiting up to {@code timeout} for the guest
   * frames to unwind.
   * <p>
   * {@code Future.cancel(true)} only interrupts the host thread, which a guest loop ignores unless the language
   * happens to poll for it; {@code Context.interrupt} is the supported cancellation and unwinds the guest stack at
   * the next safepoint. It matters because every command on the database serialises on this one context, so a
   * script that outlives its timeout without releasing it blocks the whole engine (issue #6759).
   *
   * @return {@code true} when the context came to rest within {@code timeout}
   */
  public boolean interrupt(final Duration timeout) {
    try {
      context.interrupt(timeout);
      return true;
    } catch (final TimeoutException e) {
      return false;
    } catch (final IllegalStateException e) {
      // Called from a thread that is itself inside the context: nothing to interrupt from here.
      return true;
    }
  }

  /**
   * Runs {@code work} on this context, interrupting it if {@code query} is terminated meanwhile (issue #9689). A guest
   * loop never reaches a {@code WorkGuard}, so the termination flag alone cannot stop it: {@code Context.interrupt}
   * unwinds the guest stack at its next safepoint, and the failure the work then raises is reported as the termination.
   * {@link Thread#interrupt()} is not an option, an interrupted thread doing I/O closes the database file channels.
   * <p>
   * The interrupt only ever hits this work: it is refused once the work has returned, and the return waits for an
   * interrupt in progress to finish, so the next caller of this shared context is never the one it lands on.
   *
   * @param query the statement the work belongs to, or {@code null} for work no statement owns, which then just runs
   */
  public <T, E extends Exception> T runTerminable(final RunningQuery query, final String what, final Work<T, E> work) throws E {
    if (query == null)
      return work.run();
    query.checkNotTerminated(what);

    final TerminationInterrupt interrupt = new TerminationInterrupt();
    final RunningQuery.Registration registration = query.onTerminate(interrupt);
    try {
      return work.run();
    } catch (final Exception e) {
      // Whatever the interrupted guest raised, the reason it stopped is the termination
      query.checkNotTerminated(what);
      throw e;
    } finally {
      interrupt.disarm();
      registration.close();
    }
  }

  /**
   * {@link #runTerminable(RunningQuery, String, Work)} for work that also ends with the deadline of the statement it runs for: the
   * context is interrupted once the deadline has passed, under the same rule, so only this work is ever hit. An interrupt that finds the
   * work in host code may stop nothing, so it is repeated until the work returns.
   * <p>
   * The failure the interrupted work raises is reported as the check of the deadline reports it, see {@link WorkGuard#check()}.
   *
   * @param statement the statement the work runs for, or {@code null} for work no statement asked for, which has no deadline
   */
  public <T, E extends Exception> T runTerminable(final RunningQuery query, final String what, final CommandContext statement,
      final Work<T, E> work) throws E {
    final long deadline = statement != null ? statement.getCommandDeadline() : Long.MAX_VALUE;
    if (deadline == Long.MAX_VALUE)
      return runTerminable(query, what, work);

    final WorkGuard guard = WorkGuard.forCommandDeadline(statement);
    guard.check();

    final DeadlineInterrupt interrupt = new DeadlineInterrupt(deadline);
    ScriptDeadlineWatch.add(interrupt);
    final T result;
    try {
      result = runTerminable(query, what, work);
    } catch (final QueryTerminatedException e) {
      throw e;
    } catch (final Exception e) {
      // Whatever the interrupted guest raised, the reason it stopped is the deadline
      guard.check();
      throw e;
    } finally {
      // Disarmed first: an interrupt puts the work back under watch for as long as it is armed
      interrupt.disarm();
      ScriptDeadlineWatch.remove(interrupt);
      // The interruption of a context also interrupts a thread it finds in host code. The flag was meant for this work: left set, it
      // would fail what the thread, which may be pooled, does next
      if (interrupt.sent)
        Thread.interrupted();
    }
    // Work that ended in host code, where the interrupt may stop nothing, is as late as the work it stopped
    guard.check();
    return result;
  }

  /** Work run on the context, see {@link #runTerminable}. */
  @FunctionalInterface
  public interface Work<T, E extends Exception> {
    T run() throws E;
  }

  /** Interrupts the context while the work it was armed for runs, never after. */
  private class TerminationInterrupt implements Runnable {
    protected boolean armed = true;

    /**
     * Never on the terminating thread: it may be a network I/O thread, and the interrupt waits for the guest to unwind.
     * A termination is rare, so a short-lived thread costs less than a pool kept for it.
     */
    @Override
    public void run() {
      Thread.ofPlatform().daemon().name("ArcadeDB-ScriptTermination").start(this::interruptIfArmed);
    }

    protected synchronized void interruptIfArmed() {
      if (armed && !interrupt(TERMINATION_INTERRUPT_GRACE))
        LogManager.instance().log(this, Level.WARNING,
            "An interrupted script did not unwind within %s: it is blocked in a host call that cannot be interrupted",
            TERMINATION_INTERRUPT_GRACE);
    }

    synchronized void disarm() {
      armed = false;
    }
  }

  /** The {@link TerminationInterrupt} of a deadline, which stays passed: it is sent again until the work returns. */
  private final class DeadlineInterrupt extends TerminationInterrupt implements ScriptDeadlineWatch.Watched {
    private volatile long    nextAttempt;
    /** Written under the monitor, read by the thread of the work after {@link #disarm()}. */
    private          boolean sent;

    private DeadlineInterrupt(final long deadline) {
      this.nextAttempt = deadline;
    }

    @Override
    public long getDeadline() {
      return nextAttempt;
    }

    @Override
    public void expire() {
      run();
    }

    @Override
    protected synchronized void interruptIfArmed() {
      if (!armed)
        return;
      sent = true;
      super.interruptIfArmed();
      nextAttempt = System.currentTimeMillis() + DEADLINE_INTERRUPT_RETRY_MS;
      ScriptDeadlineWatch.add(this);
    }
  }

  public static boolean isCriticalError(final PolyglotException e) {
    final String msg = e.getMessage();

    if (msg == null)
      return true;

    if (msg.startsWith("SyntaxError:"))
      return true;

    if (msg.startsWith("NameError:"))
      return true;

    if (msg.startsWith("TypeError:"))
      return true;

    if (msg.startsWith("ReferenceError:"))
      return true;

    return msg.contains("invalid literal");
  }

  /**
   * Whether {@code e} is a failure the guest itself raised: a {@code throw}, a name it does not define, a syntax error. The one
   * definition both a script command and a script trigger classify a failure with (issues #14073, #14980).
   * <p>
   * Not one: a <b>host</b> exception, which is a Java one thrown by what the script called and is what it is whoever issued
   * the statement; an <b>internal</b> error of the language; a script that was cancelled, interrupted or made the context
   * exit; one that exhausted a resource. Nothing the script wrote is established as wrong by any of them.
   */
  public static boolean isRaisedByGuest(final PolyglotException e) {
    return !e.isHostException() && !e.isInternalError() && !e.isCancelled() && !e.isInterrupted() && !e.isResourceExhausted()
        && !e.isExit();
  }

  public static String endUserMessage(final Throwable e, final boolean includePosition) {
    if (e == null)
      return "no message";

    String msg = e.getMessage();
    if (msg == null)
      return e.toString();

    final int posSrc = msg.indexOf("src.js:");
    if (posSrc > -1) {
      // STRIP SRC.JS

      final int pos = msg.indexOf(" ", posSrc + "src.js:".length());
      final String lineCol = msg.substring(posSrc + "src.js:".length(), pos);

      final String[] lineColPair = lineCol.split(":");

      if (includePosition)
        msg = msg.substring(0, posSrc) + "Line " + lineColPair[0] + " Column " + lineColPair[1] + ":" + msg.substring(pos);
      else
        msg = msg.substring(0, posSrc) + ":" + msg.substring(pos);
    }

    String function = null;
    final int pos = msg.indexOf("JavaObject[com.arcadedb.polyglot.");
    if (pos > -1) {
      final int pos2 = msg.indexOf("@", "JavaObject[com.arcadedb.polyglot.".length() + 1);
      if (pos2 > -1) {
        function = msg.substring(pos, pos2);
      }
    }

    String identifier = null;
    final int pos3 = msg.indexOf("Unknown identifier: ");
    if (pos3 > -1) {
      final int pos4 = msg.indexOf(" ", pos3 + "Unknown identifier: ".length());
      if (pos4 > -1)
        identifier = msg.substring(pos3, pos4);
      else
        identifier = msg.substring(pos3);
    }

    if (msg.startsWith("TypeError:")) {
      if (function != null && identifier != null)
        msg = "Type Error: " + function + "." + identifier;
      else if (identifier != null)
        msg = "Type Error: " + identifier;
    }

    return msg;
  }
}
