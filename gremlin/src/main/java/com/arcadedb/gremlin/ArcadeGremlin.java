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
package com.arcadedb.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.utility.CollectionUtils;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.apache.tinkerpop.gremlin.jsr223.GremlinLangScriptEngine;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinParserException;
import org.apache.tinkerpop.gremlin.process.traversal.Path;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.IoStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.BulkSet;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.MutablePath;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;

import javax.script.ScriptException;
import javax.script.SimpleBindings;
import java.io.InvalidClassException;
import java.util.*;
import java.util.logging.Level;

/**
 * Gremlin Expression builder.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */

public class ArcadeGremlin extends ArcadeQuery {
  private static final String RID_KEY  = "@rid";
  private static final String TYPE_KEY = "@type";

  // WHETHER THIS RUNS FOR A STATEMENT OF THE QUERY ENGINE, SEE runAsStatement()
  private boolean statement;

  protected ArcadeGremlin(final ArcadeGraph graph, final String query) {
    super(graph, query);
  }

  /**
   * Tells that this runs for a statement of the query engine ({@code Database.command("gremlin", ...)}), which runs in the transaction
   * of its caller or in the one the engine opens for it and commits once. Nothing in such a statement commits on its own account: an
   * {@code io().read()} leaves to that transaction the commits its bulk reader would issue every batch (issue #13162, see
   * {@link ArcadeIoRegistrationStrategy#forStatement()}). Run directly, as the graph API is, the reader keeps them.
   */
  public ArcadeGremlin runAsStatement() {
    statement = true;
    return this;
  }

  @Override
  public ResultSet execute() {
    if (graph.database instanceof RemoteDatabase)
      return graph.database.command("gremlin", query);

    try {
      final boolean profileExecution = parameters != null && parameters.containsKey("$profileExecution") ?
          (Boolean) parameters.remove("$profileExecution") :
          false;

      // The transaction the thread holds and what it counted so far: a traversal runs while its result is read, after command() has
      // returned, so a failure of a later row is raised where the check of the dispatcher cannot see it (issue #10379). The
      // transaction may not be open yet: the graph opens it while the result is read
      final DatabaseInternal internalDatabase = graph.database instanceof DatabaseInternal internal ? internal : null;
      final TransactionContext txAtStart = internalDatabase != null ? internalDatabase.getTransactionIfExists() : null;
      final long writesBefore = txAtStart != null ? txAtStart.getCompletedRecordWrites() : 0L;

      final Iterator<?> resultSet = executeStatement();

      // Issue #7408: the plan is collected from the run the caller drains, never from a second one.
      final GremlinExecutionPlan executionPlan = profileExecution ? GremlinExecutionPlan.attach(resultSet) : null;

      // The statement this traversal runs for: its result is iterated after execute() returns, possibly elsewhere (#9689)
      final RunningQuery runningQuery = RunningQuery.current();
      final IteratorResultSet result = new IteratorResultSet(new Iterator() {
        @Override
        public boolean hasNext() {
          try {
            if (runningQuery != null)
              runningQuery.checkNotTerminated("the gremlin traversal");
            return resultSet.hasNext();
          } catch (final RuntimeException e) {
            closeAfterFailure(resultSet, e);
            refuseCommitOfHalfAppliedTraversal(internalDatabase, txAtStart, writesBefore, e);
            // a traversal TinkerPop refuses while it runs is the request's fault, not the server's (issue #11886)
            throw GremlinTraversalErrors.translate(e);
          } catch (final Error e) {
            refuseCommitOfHalfAppliedTraversal(internalDatabase, txAtStart, writesBefore, e);
            throw e;
          }
        }

        @Override
        public Object next() {
          try {
            final Object next = resultSet.next();
            if (next instanceof Document document)
              return new ResultInternal(document);
            else if (next instanceof ArcadeElement<?> element)
              return new ResultInternal(element.getBaseElement());
            else if (next instanceof Map)
              return mapToResult((Map<Object, Object>) next);
            // A list, a path or a set can hold maps (fold(), path().by(elementMap())), which follow the naming of the row's own (#9781)
            return new ResultInternal(CollectionUtils.singletonMap("result", normalizeNested(next)));
          } catch (final RuntimeException e) {
            closeAfterFailure(resultSet, e);
            refuseCommitOfHalfAppliedTraversal(internalDatabase, txAtStart, writesBefore, e);
            throw GremlinTraversalErrors.translate(e);
          } catch (final Error e) {
            refuseCommitOfHalfAppliedTraversal(internalDatabase, txAtStart, writesBefore, e);
            throw e;
          }
        }
      }) {
        /** Ends the traversal, read to its end or not: what its steps hold is given back. */
        @Override
        public void close() {
          CloseableIterator.closeIterator(resultSet);
        }

        @Override
        public Optional<ExecutionPlan> getExecutionPlan() {
          return executionPlan != null && executionPlan.isAvailable() ?
              Optional.of(executionPlan) :
              Optional.empty();
        }
      };

      return result;

    } catch (final QueryTerminatedException | TimeoutException e) {
      throw e;
    } catch (final ScriptException e) {
      // An eager terminal step stopped by a terminate or by the time limit: the termination or the timeout, not a gremlin failure
      // (issue #9689)
      int depth = 0;
      for (Throwable t = e.getCause(); t != null && depth++ < 16; t = t.getCause()) {
        if (t instanceof QueryTerminatedException terminated)
          throw terminated;
        if (t instanceof TimeoutException timeout)
          throw timeout;
        // NOR IS WHAT IT WAS NOT ALLOWED TO COLLECT: THE REFUSAL KEEPS ITS TYPE, AS WHEN A ROW OF A TRAVERSAL RAISES IT
        if (t instanceof HeapLimitExceededException || t instanceof QueryHeapBudgetExceededException)
          throw (CommandExecutionException) t;
      }
      // eval() both builds the traversal and, for eager terminal steps such as .next()/.value(), iterates it.
      // A ScriptException can therefore be either a genuine parse/build failure (e.g. a Groovy closure like
      // `filter { ... }` or any syntax the secure gremlin-lang engine rejects, root cause GremlinParserException)
      // or a runtime execution error surfaced during eager iteration (e.g. `.next()` on an empty traversal raises
      // NoSuchElementException). Only the former is a client-side parsing error: it maps to HTTP 400 with the real
      // parser message. A runtime error must stay a CommandExecutionException so it is not misreported as invalid
      // syntax. See issues #5201 (parse) and #5219 (runtime NoSuchElementException misclassified as parse).
      if (isParsingFailure(e))
        throw new CommandParsingException("Error on parsing gremlin query: " + e.getMessage(), e);
      // A traversal TinkerPop refuses while it is built or verified, or for a value an eager terminal step met (issue #11886)
      final RuntimeException clientError = GremlinTraversalErrors.asClientError(e);
      if (clientError != null)
        throw clientError;
      final Throwable root = getRootCause(e);
      final String reason = root.getMessage() != null ? root.getMessage() : root.getClass().getName();
      throw new CommandExecutionException("Error on executing gremlin query: " + reason, e);
    } catch (final CommandParsingException | CommandExecutionException e) {
      // Already classified by translateAntlrAtnMismatch() (or a nested call), including the actionable
      // ATN-mismatch message: rethrow as-is instead of burying it under a second, generic wrapper.
      throw e;
    } catch (final Exception e) {
      final RuntimeException clientError = GremlinTraversalErrors.asClientError(e);
      if (clientError != null)
        throw clientError;
      throw new CommandExecutionException("Error on executing command", e);
    }
  }

  /** Ends a traversal that failed, so what its steps hold is given back. The failure is what the caller hears of. */
  private static void closeAfterFailure(final Iterator<?> traversal, final RuntimeException failure) {
    try {
      CloseableIterator.closeIterator(traversal);
    } catch (final RuntimeException e) {
      failure.addSuppressed(e);
    }
  }

  /**
   * A traversal that failed after it wrote part of its records inside the caller's transaction cannot be committed: the engine has no
   * savepoint to take it back to, see {@link TransactionContext#refuseCommitIfWrittenSince}.
   */
  private static void refuseCommitOfHalfAppliedTraversal(final DatabaseInternal database, final TransactionContext txAtStart,
      final long writesBefore, final Throwable cause) {
    // The transaction in force now, which the traversal itself may have opened since it started: that one is another context, or
    // the same one begun again, and counts from the value it had at the start
    final TransactionContext tx = database != null ? database.getTransactionIfExists() : null;
    if (tx != null && tx.isActive())
      tx.refuseCommitIfWrittenSince(tx == txAtStart ? writesBefore : 0L, cause);
  }

  /**
   * Distinguishes a genuine Gremlin parse/compilation failure from a runtime error surfaced by an eager terminal
   * step during eval(). Parse failures from the secure gremlin-lang (java) engine surface as
   * {@code GremlinParserException}; the legacy Groovy engine reports them as a compilation error. Anything else
   * (e.g. {@link java.util.NoSuchElementException} from {@code .next()} on an empty traversal) is a runtime error.
   */
  private static boolean isParsingFailure(final Throwable e) {
    for (Throwable c = e; c != null && c != c.getCause(); c = c.getCause()) {
      final String className = c.getClass().getName();
      if (className.equals("org.apache.tinkerpop.gremlin.language.grammar.GremlinParserException")
          || className.equals("org.codehaus.groovy.control.MultipleCompilationErrorsException")
          || className.equals("org.codehaus.groovy.control.CompilationFailedException"))
        return true;
    }
    return false;
  }

  private static Throwable getRootCause(final Throwable e) {
    Throwable root = e;
    while (root.getCause() != null && root.getCause() != root)
      root = root.getCause();
    return root;
  }

  /**
   * Recognizes the ANTLR "v3 ATN" vs "v4 ATN" deserialization mismatch (see the caller) by walking the cause chain
   * for a {@link InvalidClassException} naming ANTLR's {@code atn.ATN} class, and turns it into an actionable
   * {@link CommandExecutionException}. Any other {@link LinkageError} is rethrown unchanged: this must not mask an
   * unrelated classloading failure under a misleading Gremlin-specific message.
   * <p>
   * Matched by suffix, not full equality against the unshaded {@code org.antlr.v4.runtime.atn.ATN} name: this very
   * source file ships inside the {@code :shaded} artifact too, and the shade plugin's relocation rewrites string
   * constants that look like a relocated class's FQCN - including this literal - to
   * {@code com.arcadedb.gremlin.shaded.org.antlr.v4.runtime.atn.ATN} in that build. A full-equality match would
   * silently stop matching in the shaded jar; matching {@code *.runtime.atn.ATN} survives either prefix, which is
   * also how {@code AntlrAtnMismatchTranslationTest} in {@code gremlin-it} exercises this method (that module only
   * has the shaded jar on its classpath - see the module-wide Surefire skip explained in {@code gremlin/pom.xml}).
   * <p>
   * Walks via {@link ExceptionInInitializerError#getException()}, not {@link Throwable#getCause()}: this is the
   * exact shape the JVM raises when a static initializer throws (as {@code GremlinLexer.<clinit>} does here), and
   * {@code ExceptionInInitializerError} predates the standard cause-chaining API - its constructor calls
   * {@code super((Throwable) null)}, so the inherited {@code getCause()} always answers {@code null} and silently
   * ends the walk one hop too early.
   */
  private static CommandExecutionException translateAntlrAtnMismatch(final LinkageError error) {
    for (Throwable c = error; c != null; ) {
      if (c instanceof final InvalidClassException ice
          && ice.classname != null && ice.classname.endsWith(".runtime.atn.ATN")) {
        return new CommandExecutionException(
            "Cannot execute a textual Gremlin query: the ANTLR runtime on the classpath cannot deserialize "
                + "TinkerPop's precompiled Gremlin grammar (mismatched ATN serialization format). This happens "
                + "when the plain 'com.arcadedb:arcadedb-gremlin' Maven coordinate is used on a classpath that "
                + "also carries ArcadeDB's own ANTLR runtime (e.g. via arcadedb-engine), which is a newer, "
                + "incompatible version. Depend on the 'com.arcadedb:arcadedb-gremlin:shaded' classifier instead, "
                + "which bundles a relocated, matching ANTLR runtime for TinkerPop's grammar. The fluent Java "
                + "Traversal API (ArcadeGraph.open(db).traversal()...) is unaffected; only textual/string Gremlin "
                + "queries need the shaded classifier. See issue #5937 for details.", error);
      }
      final Throwable next = c instanceof final ExceptionInInitializerError eiie ? eiie.getException() : c.getCause();
      // Reference-identity cycle guard (a throwable can be its own cause/exception): Objects.equals(), not ==,
      // to satisfy static analysis - Throwable does not override equals(), so the two are behaviorally identical.
      if (Objects.equals(next, c))
        break;
      c = next;
    }
    throw error;
  }

  /**
   * A result {@link Map} as one {@link ResultInternal} whose properties are named by strings. The answer is always a flat map,
   * whatever the data (#9584, #9576): the shape is decided by the query, never by the keys that happen to collide.
   * <ul>
   * <li>{@code T.id} is named {@code @rid} and {@code T.label} {@code @type}, the names ArcadeDB uses for the record id and type
   * everywhere else, so a property called {@code id} or {@code label} can never overwrite them (#9141)</li>
   * <li>any other key is its printed form (a null key is named "null")</li>
   * <li>keys that still print alike (the Integer 1 and the Long 1 of a {@code groupCount()}) are told apart by the simple name of
   * their type, {@code 1:Integer} and {@code 1:Long} (whatever the order of the entries), so no entry is lost. These names are labels
   * that keep the entries apart: a numeric suffix ({@code 1:Long2}) is added only when a real key already uses the generated name</li>
   * </ul>
   * The same rules apply to every map one level down, in a list, a set or a {@link Path} too ({@code project().by(elementMap())},
   * {@code group().by(..).by(elementMap())}, {@code elementMap().fold()}, {@code path().by(elementMap())}), see
   * {@link #normalizeNested}: a map is named once, here, wherever the query put it, so the row, the embedded {@code Result.toJSON()},
   * the HTTP answer and every other protocol agree (#9781).
   * <p>
   * The shape of a row is fixed by the query, while a generated name depends on the keys of that one map: a row holding both 1 and
   * 1L is named {@code 1:Integer}/{@code 1:Long}, another row holding only 1L keeps {@code 1}. Package-private for the unit tests.
   */
  static ResultInternal mapToResult(final Map<Object, Object> originalMap) {
    return new ResultInternal(flatten(originalMap));
  }

  /**
   * What {@code value}, a value of a result row, becomes once every map in it is named by {@link #flatten}: the value itself when
   * it holds no map, so a row of scalars costs nothing, and otherwise a copy that keeps its kind (a {@link Path} stays a path with
   * its labels, a set stays a set, a {@link BulkSet} keeps its counts; any other collection becomes a list). Package-private for the unit tests.
   */
  static Object normalizeNested(final Object value) {
    if (value instanceof Map<?, ?> map)
      return flatten(map);
    if (value instanceof Path path)
      return normalizePath(path);
    if (value instanceof Collection<?> collection)
      return normalizeCollection(collection);
    return value;
  }

  /**
   * Whether {@link #normalizeNested} would change {@code value}: it is a map, or a path or collection that holds one at any depth.
   * Asked instead of comparing the result with the input, so a value that needs nothing is handed back as it is. A {@link BulkSet}
   * is asked about its distinct entries, never its occurrences: it holds a count where a list would hold that many copies.
   */
  private static boolean holdsMap(final Object value) {
    if (value instanceof Map)
      return true;
    if (value instanceof Path path) {
      for (final Object object : path.objects())
        if (holdsMap(object))
          return true;
    } else if (value instanceof Collection<?> collection) {
      for (final Object item : collection instanceof BulkSet<?> bulk ? bulk.asBulk().keySet() : collection)
        if (holdsMap(item))
          return true;
    }
    return false;
  }

  private static Object normalizeCollection(final Collection<?> collection) {
    if (!holdsMap(collection))
      return collection;

    if (collection instanceof BulkSet<?> bulk) {
      // EVERY DISTINCT ENTRY ONCE, WITH THE COUNT IT HAD: AN aggregate().cap() OF A MILLION EQUAL MAPS IS ONE MAP AND A NUMBER
      final BulkSet<Object> rebuilt = new BulkSet<>();
      for (final Map.Entry<?, Long> entry : bulk.asBulk().entrySet())
        rebuilt.add(normalizeNested(entry.getKey()), entry.getValue());
      return rebuilt;
    }

    // A SET STAYS A SET (TWO MAPS THAT ARE EQUAL ONCE NAMED ARE ONE ENTRY OF IT), EVERYTHING ELSE IS AN ORDERED LIST
    final Collection<Object> copy = collection instanceof Set ? new LinkedHashSet<>(collection.size() * 4 / 3 + 1)
        : new ArrayList<>(collection.size());
    for (final Object item : collection)
      copy.add(normalizeNested(item));
    return copy;
  }

  private static Object normalizePath(final Path path) {
    if (!holdsMap(path))
      return path;

    final List<Object> objects = path.objects();
    final List<Set<String>> labels = path.labels();
    Path rebuilt = MutablePath.make();
    for (int i = 0; i < objects.size(); i++)
      rebuilt = rebuilt.extend(normalizeNested(objects.get(i)), labels.get(i));
    return rebuilt;
  }

  private static Map<String, Object> flatten(final Map<?, ?> originalMap) {
    // FAST PATH, THE COMMON CASE: NO TWO KEYS SHARE A NAME, SO ONE PASS AND NO EXTRA ALLOCATION
    final Map<String, Object> flat = new LinkedHashMap<>(originalMap.size() * 4 / 3 + 1);
    int processed = 0;
    for (final Map.Entry<?, ?> entry : originalMap.entrySet()) {
      final Object originalKey = entry.getKey();
      // THE VALUES ARE NAMED ONCE, AFTER THE KEYS: A COLLISION BREAKS OUT OF THIS LOOP, AND THE SLOW PATH WOULD NAME THEM AGAIN
      flat.put(originalKey == T.id ? RID_KEY : originalKey == T.label ? TYPE_KEY : String.valueOf(originalKey), entry.getValue());
      // A SHARED NAME REPLACES AN ENTRY INSTEAD OF ADDING ONE, SO THE SIZE FALLS BEHIND THE COUNT OF ENTRIES READ
      if (flat.size() != ++processed)
        break;
    }
    if (processed == originalMap.size() && flat.size() == processed) {
      for (final Map.Entry<String, Object> entry : flat.entrySet())
        entry.setValue(normalizeNested(entry.getValue()));
      return flat;
    }

    final Map<String, Object> result = new LinkedHashMap<>(originalMap.size());

    // THE TOKENS TAKE THEIR RESERVED NAMES FIRST, SO NOTHING ELSE CAN DISPLACE THEM
    final Set<String> shared = new HashSet<>();
    final Set<String> seen = new HashSet<>(originalMap.size());
    for (final Map.Entry<?, ?> entry : originalMap.entrySet()) {
      final Object originalKey = entry.getKey();
      if (originalKey == T.id) {
        result.put(RID_KEY, normalizeNested(entry.getValue()));
        shared.add(RID_KEY);
      } else if (originalKey == T.label) {
        result.put(TYPE_KEY, normalizeNested(entry.getValue()));
        shared.add(TYPE_KEY);
      } else {
        final String name = String.valueOf(originalKey);
        if (!seen.add(name))
          shared.add(name);
      }
    }
    // A NAME PRINTED BY SEVERAL KEYS (OR BY A RESERVED ONE) IS GIVEN TO NONE OF THEM BARE, SO THE NAME OF A KEY DOES NOT DEPEND ON
    // THE ORDER OF THE ENTRIES: 1 AND 1L ARE ALWAYS "1:Integer" AND "1:Long"
    for (final Map.Entry<?, ?> entry : originalMap.entrySet()) {
      final Object originalKey = entry.getKey();
      if (originalKey == T.id || originalKey == T.label)
        continue;

      String key = String.valueOf(originalKey);
      // ALSO A NAME ALREADY TAKEN BY A GENERATED ONE (A REAL KEY CALLED "1:Long") IS TYPED, SO NO ENTRY OVERWRITES ANOTHER
      if (shared.contains(key) || result.containsKey(key)) {
        final String base = key + ":" + (originalKey == null ? "null" : originalKey.getClass().getSimpleName());
        key = base;
        for (int i = 2; result.containsKey(key); i++)
          key = base + i;
      }
      result.put(key, normalizeNested(entry.getValue()));
    }
    return result;
  }

  /**
   * What the script does, read without running it (issue #11182, see {@link GremlinStatementAnalyzer}): the HA follower forwards a
   * command by this verdict, and the read-only paths refuse a write by it, so a write applied here was applied before either could
   * act. A script the gremlin-lang grammar cannot read is a parsing error for the {@code java} engine, which would refuse it too, and
   * Groovy for the engines that fall back to it.
   * <p>
   * The verdict is for the language the script runs in, which the engine and the text decide, here as in {@link #executeStatement()}:
   * the {@code groovy} engine runs every script as Groovy, and the {@code auto} engine only the scripts the gremlin-lang grammar
   * cannot read. A script the grammar reads is gremlin-lang for the {@code auto} engine also when it is refused, which is then a
   * parsing error.
   * <p>
   * Groovy is code: only running it tells what it does, and it can write through any API it reaches ({@code g.getGraph().addVertex()},
   * the database itself, a closure in a step), not only through the traversals a guarded source could stop. The analysis runs nothing,
   * so such a script may do anything, a schema change or an administrative operation included, and every caller that analyses before
   * it runs (the read-only query path, the HA follower's forward, the MCP tools, the streaming gate) treats it as a write. It is still
   * refused to everybody but the server administrator, as its evaluation is, so the analysis fails for the others as the execution
   * would.
   */
  public QueryEngine.AnalyzedQuery parse() {
    try {
      final String gremlinEngine = getEffectiveEngine();
      if ("groovy".equals(gremlinEngine))
        return analysisOfGroovy();

      try {
        return GremlinStatementAnalyzer.analyze(graph.traversal(), query, parameters);
      } catch (final GremlinParserException e) {
        if ("java".equals(gremlinEngine) || GremlinStatementAnalyzer.isReadByGrammar(query))
          throw new CommandParsingException("Error on parsing gremlin query: " + e.getMessage(), e);
        return analysisOfGroovy();
      }
    } catch (final LinkageError error) {
      // THE SAME ANTLR ATN MISMATCH THE EXECUTION REPORTS, SEE evaluate() (#5937)
      throw translateAntlrAtnMismatch(error);
    } catch (final CommandParsingException | CommandExecutionException e) {
      throw e;
    } catch (final Exception e) {
      throw new CommandParsingException("Error on parsing command", e);
    }
  }

  private QueryEngine.AnalyzedQuery analysisOfGroovy() {
    GremlinHostAccessGuard.checkServerAdministrator(graph.getDatabase(), "evaluate Groovy");
    return GremlinStatementAnalyzer.anyOperation();
  }

  protected String getEffectiveEngine() {
    final BasicDatabase database = graph.getDatabase();
    return database instanceof Database d ?
        d.getConfiguration().getValueAsString(GlobalConfiguration.GREMLIN_ENGINE) :
        GlobalConfiguration.GREMLIN_ENGINE.getValueAsString();
  }

  private Iterator<?> executeStatement() throws ScriptException {
    String gremlinEngine = getEffectiveEngine();

    if ("auto".equals(gremlinEngine) || "java".equals(gremlinEngine)) {
      // TRY THE NATIVE JAVA ENGINE FIRST
      // NOTE: this catch only sees ScriptException. An ATN-mismatch CommandExecutionException from
      // translateAntlrAtnMismatch() (issue #5937) is unchecked and propagates straight past it, so 'auto' mode
      // fails fast on that classpath defect too instead of silently falling back to the insecure Groovy engine
      // below - intentional, not an oversight: the defect is a deployment/packaging problem, not a query the
      // Java engine merely can't parse, and papering over it with Groovy would undermine the point of failing
      // clearly in the first place.
      try {
        return executeStatement("java");
      } catch (ScriptException e) {
        // 'auto' RUNS AS GROOVY ONLY THE SCRIPTS THE gremlin-lang GRAMMAR CANNOT READ, THE RULE parse() APPLIES. A SCRIPT THE GRAMMAR
        // READS RUNS ONCE, AS gremlin-lang, AND ITS FAILURE IS ITS ANSWER
        if ("java".equals(gremlinEngine) || GremlinStatementAnalyzer.isReadByGrammar(query))
          // STRICT JAVA MODE (THE SECURE DEFAULT): NEVER FALL BACK TO THE INSECURE GROOVY ENGINE, REGARDLESS OF
          // PARAMETERS. THE GROOVY ENGINE IS VULNERABLE TO RCE (SEE GHSA-wcm5-4wjm-9wj3): A QUERY THE GREMLIN-LANG
          // PARSER REJECTS (E.G. A GROOVY CLOSURE `filter { ... }`) MUST SURFACE AS A PARSING ERROR, NOT BE
          // SILENTLY EXECUTED AS GROOVY. USE 'auto' (OR 'groovy') EXPLICITLY TO OPT IN TO THE GROOVY FALLBACK.
          throw e;

        // AUTO MODE ONLY: FALL BACK TO GROOVY FOR COMPATIBILITY (E.G. QUERIES THE gremlin-lang GRAMMAR CANNOT
        // PARSE AFTER TinkerPop 3.8.0 RESTRICTED PARAMETER PLACEMENT). 'auto' IS DOCUMENTED AS NOT RECOMMENDED
        // FOR SECURITY-CRITICAL DEPLOYMENTS.
        LogManager.instance()
            .log(this, Level.FINE, "The gremlin query '%s' could not be parsed by the Java engine, falling back to the `groovy` engine", e, query);
      }
      gremlinEngine = "groovy";
    }

    return executeStatement(gremlinEngine);
  }

  private Iterator<?> executeStatement(final String gremlinEngine) throws ScriptException {
    final Object result = evaluate(gremlinEngine, statement ? graph.statementTraversal() : graph.traversal());
    if (result instanceof GraphTraversal<?,?> traversal) {
      // The traversal runs while it is read, which can be by somebody else: who may use io() is asked of the one who executes it too
      if (TraversalHelper.hasStepOfAssignableClassRecursively(IoStep.class, traversal.asAdmin()))
        GremlinHostAccessGuard.checkServerAdministrator(graph.getDatabase(), "use the io() step");
      return traversal;
    }

    // THE VALUE OF AN EAGER TERMINAL STEP (next(), toList(), ...) IS ONE ROW, AS IT IS WITHOUT THE STEP, AND NULL IS A VALUE A ROW
    // CARRIES THERE: Set.of() REFUSED IT, SO A TRAVERSAL ENDING IN A NULL WAS ANSWERED AS A SERVER FAULT (#10770). tryNext() ANSWERS
    // AN Optional, WHICH IS THE ROW IT HOLDS OR NO ROW, AS THE SAME TRAVERSAL LIMITED TO ONE ELEMENT WOULD
    if (result instanceof Optional<?> optional)
      return optional.isPresent() ? Collections.singletonList(optional.get()).iterator() : Collections.emptyIterator();
    return Collections.singletonList(result).iterator();
  }

  /**
   * Evaluates the script with {@code g} bound to {@code source}: the traversal it builds, or the value of the terminal step it ends
   * with, which evaluating has run.
   */
  private Object evaluate(final String gremlinEngine, final GraphTraversalSource source) throws ScriptException {
    final Object result;
    if ("java".equals(gremlinEngine)) {
      // USE THE NATIVE GREMLIN PARSER
      final GremlinLangScriptEngine gremlinEngineImpl = graph.getGremlinJavaEngine();
      GremlinTailLimit.check(graph.getDatabase() instanceof Database local ? local : null, query, parameters);

      final SimpleBindings bindings = new SimpleBindings();
      bindings.put("g", source);
      if (parameters != null)
        bindings.putAll(parameters);

      try {
        result = gremlinEngineImpl.eval(query, bindings);
      } catch (final LinkageError error) {
        // TinkerPop's gremlin-language grammar classes (GremlinLexer/GremlinQueryParser) are precompiled with
        // ANTLR 4.9.1 ("v3 ATN" serialization). The plain (unshaded) arcadedb-gremlin Maven coordinate puts them
        // on the same classpath as the engine's own ANTLR 4.13.2 runtime ("v4 ATN"), which cannot deserialize
        // them: their static initializer throws ExceptionInInitializerError (LinkageError, so none of the
        // Exception catches below would ever see it) the first time this branch runs, then NoClassDefFoundError
        // on every retry. Detect that specific shape and fail with an actionable message instead of leaking a
        // raw ATNDeserializer stack trace (issue #5937).
        throw translateAntlrAtnMismatch(error);
      }

    } else if ("groovy".equals(gremlinEngine)) {
      // GROOVY IS ARBITRARY JVM CODE: ONLY THE SERVER ADMINISTRATOR MAY EVALUATE IT, WHETHER THE ENGINE IS CONFIGURED
      // AS 'groovy' OR REACHED THROUGH THE 'auto' FALLBACK. THE ANALYSIS NEVER EVALUATES IT, SEE parse()
      GremlinHostAccessGuard.checkServerAdministrator(graph.getDatabase(), "evaluate Groovy");

      // GROOVY ENGINE - INSECURE, LOG WARNING
      LogManager.instance().log(this, Level.WARNING,
          """
          SECURITY WARNING: Using insecure Groovy Gremlin engine. This engine is vulnerable to Remote Code Execution (RCE) attacks. \
          Authenticated users can execute arbitrary operating system commands. DO NOT USE IN PRODUCTION. \
          Switch to the secure Java engine (arcadedb.gremlin.engine=java) immediately.""");

      final GremlinGroovyScriptEngine gremlinEngineImpl = graph.getGremlinGroovyEngine();

      final SimpleBindings bindings = new SimpleBindings();
      bindings.put("g", source);
      if (parameters != null)
        bindings.putAll(parameters);
      result = gremlinEngineImpl.eval(query, bindings);

    } else
      throw new IllegalArgumentException("Gremlin engine '" + gremlinEngine + "' not supported");

    return result;
  }
}
