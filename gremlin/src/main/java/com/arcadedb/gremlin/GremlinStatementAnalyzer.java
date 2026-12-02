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

import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import org.antlr.v4.runtime.tree.ParseTree;
import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.language.grammar.GraphTraversalSourceVisitor;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinAntlrToJava;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinBaseVisitor;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinParser;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinParserException;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinQueryParser;
import org.apache.tinkerpop.gremlin.language.grammar.TraversalRootVisitor;
import org.apache.tinkerpop.gremlin.language.grammar.VariableResolver;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.step.GValue;
import org.apache.tinkerpop.gremlin.process.traversal.step.Mutating;
import org.apache.tinkerpop.gremlin.process.traversal.step.ReadWriting;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.DropStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.AddEdgeStepContract;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.AddVertexStepContract;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.MergeStepContract;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.AddPropertyStepContract;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.InjectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.IoStep;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tells what a Gremlin script does without running it (issue #11182). The gremlin-lang script engine builds a traversal by
 * evaluating the text, and evaluating applies the terminal step it ends with ({@code iterate()}, {@code next()}, {@code toList()}...):
 * an analysis that went through it applied the write it was asked about. On an HA follower, which analyses a command to decide whether
 * to forward it, one write was then applied locally, forwarded and applied again on the leader, and failed the follower's commit.
 * <p>
 * Here every statement of the script is built from its parse tree and none is run:
 * <ul>
 * <li>a terminal step is never applied, and neither is a transaction control ({@code g.tx().commit()})</li>
 * <li>every statement of a script counts, while the script engine answers only the last one, so a write before a read is a write</li>
 * <li>nor is a traversal that execution runs to build another one, a terminated traversal passed as an argument
 * ({@code g.V(g.V().has('name','a').id().next())}): the source it is built from carries {@link ArgumentTraversalStrategy}, which
 * puts a constant in place of its steps, so building reads nothing. The value of an argument does not change what the traversal
 * that takes it does, unless it is a traversal itself, written as a value inside the argument: each of those is read too. An
 * argument that writes stops the building, and the script is then a write. That holds for a statement that is a traversal source on
 * its own too ({@code g.withSideEffect('k', g.V().count().next())}), which has no traversal but is built, with its arguments, when
 * the script is evaluated</li>
 * <li>the strategies are not applied either, so a traversal that a strategy holds in its configuration
 * ({@code g.withStrategies(SubgraphStrategy(vertices: ...))}), which only becomes steps when they are, is read from there</li>
 * </ul>
 * A script the grammar cannot read is Groovy, which only the {@code auto} and {@code groovy} engines run: it is code, which only
 * running tells what it does, so {@code ArcadeGremlin} does not evaluate it and answers {@link #anyOperation()} for it. The
 * {@code groovy} engine runs every script as Groovy, so it gets that answer for every script: what is read here is what the
 * gremlin-lang engine runs.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class GremlinStatementAnalyzer {
  private static final Set<OperationType> READ      = Set.of(OperationType.READ);
  private static final Set<OperationType> ANY_WRITE     = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
  private static final Set<OperationType> ANY_OPERATION = Set.of(OperationType.values());
  // DEEPER THAN THE CONFIGURATION OF A STRATEGY IS BUILT ON PURPOSE: BEYOND IT THE CONFIGURATION IS TAKEN FOR A WRITE
  private static final int                MAX_CONFIGURATION_DEPTH = 32;
  // STANDS FOR THE VALUE OF A TRAVERSAL PASSED AS AN ARGUMENT. NOT null, WHICH tryNext() AND SEVERAL ARGUMENTS REFUSE. A STRING, AS THE
  // LABEL OF mergeV()/mergeE() HAS TO BE, AND ONE THAT READS AS THE NUMBER SeedStrategy ASKS FOR
  private static final String             ARGUMENT_VALUE          = "0";
  // THE VALUES AN ARGUMENT STANDS FOR, IN THE ORDER THEY ARE TRIED. WHAT THE STEP OR THE STRATEGY THAT TAKES THE ARGUMENT REQUIRES CAN BE
  // OF ANOTHER CLASS THAN A STRING: AN INTEGER (THE tokens AND indexer OF with()), A BOOLEAN, A COLLECTION (THE readPartitions OF
  // PartitionStrategy). EACH ARGUMENT OF A SCRIPT TAKES THE FIRST ONE THAT ITS STEP ACCEPTS, STARTING FROM THE ONE THE ARGUMENT BEFORE
  // IT TOOK: A SCRIPT WITH MANY ARGUMENTS OF THE SAME CLASS IS BUILT A FEW TIMES, NOT ONCE PER ARGUMENT
  private static final Object[]           ARGUMENT_VALUES         = { ARGUMENT_VALUE, 1, Boolean.TRUE, List.of(ARGUMENT_VALUE) };
  // BUILDS OF ONE SCRIPT AT MOST, WHEN THE VALUES OF ITS ARGUMENTS ARE SEARCHED FOR: A SCRIPT THAT FAILS FOR ANOTHER REASON FAILS WITH
  // EVERY COMBINATION, AND THE LONGER THE SCRIPT THE MORE IT COSTS TO BUILD
  private static final int                MAX_BUILDS              = 64;
  // VISITS NOTHING BELOW THE ROOT OF THE PARSE TREE: WHAT IS LEFT OF GremlinQueryParser.parse() IS THE GRAMMAR
  private static final GremlinBaseVisitor<Object> GRAMMAR_ONLY = new GremlinBaseVisitor<>() {
    @Override
    public Object visitQueryList(final GremlinParser.QueryListContext ctx) {
      return null;
    }
  };

  private GremlinStatementAnalyzer() {
  }

  /**
   * Whether the gremlin-lang grammar reads {@code query}, which is what tells a gremlin-lang script from a Groovy one for the
   * {@code auto} engine. It is asked of the text alone: nothing is built and nothing is run, so the answer is the same when the
   * script is analysed and when it is executed. A {@link GremlinParserException} does not tell by itself: the parser also raises it
   * while it builds or runs the traversal of a script the grammar reads (a parameter of the wrong class, a
   * {@link ClassCastException} of a running step).
   */
  static boolean isReadByGrammar(final String query) {
    try {
      GremlinQueryParser.parse(query, GRAMMAR_ONLY);
      return true;
    } catch (final GremlinParserException e) {
      return false;
    }
  }

  /**
   * What {@code query} does, read from the traversals it builds, none of which is run.
   *
   * @throws org.apache.tinkerpop.gremlin.language.grammar.GremlinParserException when the gremlin-lang grammar cannot read the script
   */
  static QueryEngine.AnalyzedQuery analyze(final GraphTraversalSource source, final String query, final Map<String, Object> parameters) {
    try {
      final EnumSet<OperationType> writes = EnumSet.noneOf(OperationType.class);
      // A TRAVERSAL BOUND AS A PARAMETER IS A VALUE OF THE SCRIPT: WHEN AN ARGUMENT THAT TAKES IT STANDS FOR ITS VALUE, THE STEP THAT RUNS
      // IT IS NOT BUILT, SO WHAT IT WRITES IS READ HERE, WHETHER OR NOT THE SCRIPT TAKES IT
      if (parameters != null)
        collectParameterWrites(parameters, writes);
      return analyze(traversalsOf(source, query, parameters), writes);
    } catch (final WriteRefusedException e) {
      // THE OUTER TRAVERSAL CANNOT BE BUILT WITHOUT THE VALUE OF THE ONE THAT WRITES, SO WHAT IT DOES IS NOT KNOWN: ANY WRITE
      return anyWrite();
    }
  }

  /**
   * What {@code traversals}, built and not run, do.
   */
  static QueryEngine.AnalyzedQuery analyze(final List<Traversal.Admin<?, ?>> traversals) {
    return analyze(traversals, EnumSet.noneOf(OperationType.class));
  }

  private static QueryEngine.AnalyzedQuery analyze(final List<Traversal.Admin<?, ?>> traversals, final EnumSet<OperationType> writes) {
    for (final Traversal.Admin<?, ?> traversal : traversals) {
      collectWrites(traversal, writes);
      collectStrategyWrites(traversal, writes, 0);
    }
    return writes.isEmpty() ? read() : result(Set.copyOf(writes));
  }

  static QueryEngine.AnalyzedQuery read() {
    return result(READ);
  }

  /**
   * The traversal of every statement of {@code query}, and every traversal written as a value inside an argument that is a
   * terminated traversal, built and not run. Package-private for the tests.
   */
  static List<Traversal.Admin<?, ?>> traversalsOf(final GraphTraversalSource source, final String query,
      final Map<String, Object> parameters) {
    RuntimeException failure = null;
    int[] choices = new int[0];
    for (int build = 0; build < MAX_BUILDS; build++) {
      final ArgumentTraversalStrategy arguments = new ArgumentTraversalStrategy(choices);
      try {
        return build(source, arguments, query, parameters);
      } catch (final WriteRefusedException e) {
        throw e;
      } catch (final RuntimeException e) {
        // A STEP OR A STRATEGY CAN REQUIRE A VALUE OF ANOTHER CLASS THAN THE ONE ITS ARGUMENT STANDS FOR (A COLLECTION, A NUMBER, A
        // BOOLEAN), AND DIFFERENT ARGUMENTS OF A SCRIPT REQUIRE DIFFERENT ONES: BUILD AGAIN WITH ANOTHER VALUE FOR THE ARGUMENT THAT WAS
        // BUILT LAST. A SCRIPT THAT FAILS FOR ANOTHER REASON FAILS WITH EVERY ONE, AND THE FIRST FAILURE IS REPORTED
        if (failure == null)
          failure = e;
        choices = arguments.nextChoices();
        if (choices == null)
          break;
      }
    }
    throw failure;
  }

  private static List<Traversal.Admin<?, ?>> build(final GraphTraversalSource source, final ArgumentTraversalStrategy arguments,
      final String query, final Map<String, Object> parameters) {
    // RUNNING A TRAVERSAL SPAWNED FROM THIS SOURCE, AS AN ARGUMENT IS WHILE THE SCRIPT IS BUILT, READS AND WRITES NOTHING
    final StatementCollector collector = new StatementCollector(source.withStrategies(arguments), resolverOf(parameters));
    GremlinQueryParser.parse(query, collector);
    return collector.traversals;
  }

  /**
   * The answer for a script that tried to run a write while it was built: what else it does is not known, so it may write anything.
   */
  static QueryEngine.AnalyzedQuery anyWrite() {
    return result(ANY_WRITE);
  }

  /**
   * The answer for a script that cannot be read without running it (Groovy): code, which can reach the database through any API,
   * so it may do anything, a schema change or an administrative operation included.
   */
  static QueryEngine.AnalyzedQuery anyOperation() {
    return result(ANY_OPERATION);
  }

  /**
   * Adds to {@code writes} what {@code traversal} writes, in its child traversals too: a write nested in {@code coalesce()},
   * {@code union()}, {@code sideEffect()}... is still a write, and no {@code TraversalParent} is itself {@link Mutating} (#8296).
   *
   * @return whether the traversal writes
   */
  static boolean collectWrites(final Traversal.Admin<?, ?> traversal, final EnumSet<OperationType> writes) {
    boolean writing = false;
    for (final Step<?, ?> step : TraversalHelper.getStepsOfAssignableClassRecursively(traversal, Mutating.class, IoStep.class)) {
      if (step instanceof IoStep<?> ioStep) {
        // io().read() LOADS A FILE INTO THE GRAPH WITHOUT BEING A Mutating STEP; io().write() ONLY READS THE GRAPH
        if (ioStep.getMode() != ReadWriting.Mode.WRITING) {
          writing = true;
          writes.add(OperationType.CREATE);
        }
        continue;
      }

      writing = true;
      // THE STEPS OF A TRAVERSAL NO STRATEGY WAS APPLIED TO ARE GValue PLACEHOLDERS (AddVertexStartStepPlaceholder...), RESOLVED
      // INTO THE CONCRETE ONES BY GValueReductionStrategy ONLY: BOTH IMPLEMENT THE *StepContract INTERFACE, SO THE CHECKS ARE ON
      // THAT (#5838). DropStep HAS NO PLACEHOLDER
      if (step instanceof AddVertexStepContract || step instanceof AddEdgeStepContract)
        writes.add(OperationType.CREATE);
      else if (step instanceof MergeStepContract) {
        // mergeV()/mergeE() CREATE OR UPDATE DEPENDING ON WHAT THEY FIND
        writes.add(OperationType.CREATE);
        writes.add(OperationType.UPDATE);
      } else if (step instanceof DropStep)
        writes.add(OperationType.DELETE);
      else if (step instanceof AddPropertyStepContract)
        writes.add(OperationType.UPDATE);
      else
        // AN UNKNOWN MUTATING STEP: ANY WRITE
        writes.addAll(ANY_WRITE);
    }
    return writing;
  }

  /**
   * Adds to {@code writes} what the strategies of {@code traversal} write. A strategy added to the traversal source of the script
   * ({@code g.withStrategies(SubgraphStrategy(vertices: ...))}) can be configured with a traversal, which joins the traversal as
   * steps only when the strategies are applied, at execution, and the analysis never applies them: what that traversal writes is
   * read from the configuration of the strategy, whichever strategy holds it.
   * <p>
   * Only the strategies of the traversal itself are read: a script configures the strategies of its traversal source, which every
   * child traversal is given when the strategies are applied.
   *
   * @return whether the configuration of a strategy writes
   */
  static boolean collectStrategyWrites(final Traversal.Admin<?, ?> traversal, final EnumSet<OperationType> writes, final int depth) {
    boolean writing = false;
    for (final TraversalStrategy<?> strategy : traversal.getStrategies().toList())
      if (collectStrategyWrites(strategy, writes, depth))
        writing = true;
    return writing;
  }

  private static boolean collectStrategyWrites(final TraversalStrategy<?> strategy, final EnumSet<OperationType> writes, final int depth) {
    final Configuration configuration = strategy.getConfiguration();
    if (configuration == null)
      return false;

    boolean writing = false;
    for (final Iterator<String> keys = configuration.getKeys(); keys.hasNext(); )
      if (collectConfigurationWrites(configuration.getProperty(keys.next()), writes, depth))
        writing = true;
    return writing;
  }

  /**
   * What a value of the configuration of a strategy writes: a traversal, itself or inside a collection, a map, an array or a
   * parameter. Nothing else holds a step. A structure nested deeper than {@value #MAX_CONFIGURATION_DEPTH} levels is not read, and
   * is taken for any write.
   */
  private static boolean collectConfigurationWrites(final Object value, final EnumSet<OperationType> writes, final int depth) {
    if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean)
      return false;
    if (depth > MAX_CONFIGURATION_DEPTH) {
      writes.addAll(ANY_WRITE);
      return true;
    }

    final int next = depth + 1;
    boolean writing = false;
    if (value instanceof Traversal<?, ?> traversal) {
      final Traversal.Admin<?, ?> admin = traversal.asAdmin();
      writing = collectWrites(admin, writes);
      if (collectStrategyWrites(admin, writes, next))
        writing = true;
    } else if (value instanceof GValue<?> parameter)
      writing = collectConfigurationWrites(parameter.get(), writes, next);
    else if (value instanceof TraversalStrategy<?> strategy)
      writing = collectStrategyWrites(strategy, writes, next);
    else if (value instanceof Iterable<?> iterable) {
      for (final Object element : iterable)
        if (collectConfigurationWrites(element, writes, next))
          writing = true;
    } else if (value instanceof Map<?, ?> map) {
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        if (collectConfigurationWrites(entry.getKey(), writes, next))
          writing = true;
        if (collectConfigurationWrites(entry.getValue(), writes, next))
          writing = true;
      }
    } else if (value instanceof Object[] array) {
      for (final Object element : array)
        if (collectConfigurationWrites(element, writes, next))
          writing = true;
    }
    return writing;
  }

  /**
   * Adds to {@code writes} what the traversals bound as parameters write, itself or inside a collection, a map, an array or a
   * parameter. Nothing is iterated but what holds its elements: a collection, a map or an array, never a lazy {@link Iterable}, which
   * running it would consume. A structure that holds itself, or the same one twice, is read once.
   */
  private static void collectParameterWrites(final Map<String, Object> parameters, final EnumSet<OperationType> writes) {
    ArrayDeque<Object> pending = null;
    for (final Object parameter : parameters.values())
      if (!isScalar(parameter)) {
        if (pending == null)
          pending = new ArrayDeque<>();
        pending.add(parameter);
      }
    if (pending == null)
      return;

    final Set<Object> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    while (!pending.isEmpty()) {
      final Object value = pending.poll();
      if (!visited.add(value))
        continue;

      if (value instanceof Traversal<?, ?> traversal) {
        final Traversal.Admin<?, ?> admin = traversal.asAdmin();
        collectWrites(admin, writes);
        collectStrategyWrites(admin, writes, 0);
      } else if (value instanceof TraversalStrategy<?> strategy)
        collectStrategyWrites(strategy, writes, 0);
      else if (value instanceof GValue<?> parameter) {
        if (!isScalar(parameter.get()))
          pending.add(parameter.get());
      } else if (value instanceof Collection<?> collection) {
        for (final Object element : collection)
          if (!isScalar(element))
            pending.add(element);
      } else if (value instanceof Map<?, ?> map) {
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
          if (!isScalar(entry.getKey()))
            pending.add(entry.getKey());
          if (!isScalar(entry.getValue()))
            pending.add(entry.getValue());
        }
      } else if (value instanceof Object[] array)
        for (final Object element : array)
          if (!isScalar(element))
            pending.add(element);
    }
  }

  private static boolean isScalar(final Object value) {
    return value == null || value instanceof String || value instanceof Number || value instanceof Boolean;
  }

  /**
   * The parameters of the call when it has them, else {@code null} for every variable: an HA follower analyses a statement without
   * its bindings (#5187), and the shape of the traversal, which is all the analysis reads, does not depend on their values.
   */
  private static VariableResolver<Object> resolverOf(final Map<String, Object> parameters) {
    if (parameters == null || parameters.isEmpty())
      return VariableResolver.NullVariableResolver.instance();
    return (name, context) -> parameters.get(name);
  }

  private static QueryEngine.AnalyzedQuery result(final Set<OperationType> operations) {
    final boolean idempotent = operations.equals(READ);
    // ONLY anyOperation() NAMES A SCHEMA CHANGE: A TRAVERSAL CANNOT MAKE ONE. IT IS DDL THEN, SO AN HA REPLICA FORWARDS THE SCRIPT TO
    // THE LEADER EVEN INSIDE A CLIENT'S TRANSACTION, WHERE A WRITE THAT IS NOT DDL RUNS LOCALLY
    final boolean ddl = operations.contains(OperationType.SCHEMA);
    return new QueryEngine.AnalyzedQuery() {
      @Override
      public boolean isIdempotent() {
        return idempotent;
      }

      @Override
      public boolean isDDL() {
        return ddl;
      }

      @Override
      public Set<OperationType> getOperationTypes() {
        return operations;
      }
    };
  }

  /**
   * Builds the traversal of every statement of the script and applies none of what would run it: the terminal step a statement ends
   * with, a transaction control. The base class answers the value of the last statement, after running it.
   */
  private static final class StatementCollector extends GremlinAntlrToJava {
    private final List<Traversal.Admin<?, ?>> traversals = new ArrayList<>(1);

    private StatementCollector(final GraphTraversalSource source, final VariableResolver<Object> resolver) {
      super(source, resolver);
    }

    @Override
    public Object visitQuery(final GremlinParser.QueryContext ctx) {
      if (ctx.rootTraversal() != null) {
        // WITH OR WITHOUT ITS TERMINAL STEP, WHICH IS WHAT WOULD RUN IT
        traversals.add(new TraversalRootVisitor<>(this).visitRootTraversal(ctx.rootTraversal()).asAdmin());
        addTraversalValuesOfArguments(ctx.rootTraversal(), false);
      } else if (ctx.query() != null)
        // <query>.toString()
        visitQuery(ctx.query());
      else if (ctx.traversalSource() != null)
        // A BARE TRAVERSAL SOURCE, WITH OR WITHOUT A TRANSACTION CONTROL AFTER IT. IT HAS NO TRAVERSAL OF ITS OWN, BUT THE ARGUMENTS OF
        // ITS CONFIGURATION METHODS ARE BUILT WITH IT, AND A TERMINATED TRAVERSAL AMONG THEM RUNS AT THAT MOMENT: THE SOURCE IS BUILT
        // FROM THE GUARDED ONE, WHICH REPLACES THE STEPS OF A TERMINATED TRAVERSAL AND STOPS ONE THAT WRITES. A TRAVERSAL ANSWERED BY
        // SUCH AN ARGUMENT IS A VALUE OF THE SOURCE, WHICH NOTHING RUNS
        new GraphTraversalSourceVisitor(this).visitTraversalSource(ctx.traversalSource());
      // A TRANSACTION CONTROL (NEVER APPLIED) OR AN EMPTY STATEMENT: NOTHING THAT READS OR WRITES THE GRAPH
      return null;
    }

    /**
     * Adds the traversals written as values inside the arguments that are terminated traversals. Such an argument can answer one of
     * them ({@code g.inject(__.drop()).next()}), which the step that takes the argument then runs, while the analysis gives that
     * step {@link #ARGUMENT_VALUE}: what they write counts for the statement. Built and not run, as the others are.
     */
    private void addTraversalValuesOfArguments(final ParseTree tree, final boolean inArgument) {
      for (int i = 0; i < tree.getChildCount(); i++) {
        final ParseTree child = tree.getChild(i);
        // A TRAVERSAL THAT IS A VALUE IS A LITERAL: THE ONE A STEP RUNS AS ITS CHILD IS PART OF THE ARGUMENT, CHECKED WITH IT
        if (inArgument && tree instanceof GremlinParser.GenericLiteralContext
            && child instanceof GremlinParser.NestedTraversalContext nested)
          traversals.add(new TraversalRootVisitor<>(this).visitNestedTraversal(nested).asAdmin());
        addTraversalValuesOfArguments(child, inArgument || child instanceof GremlinParser.TerminatedTraversalContext);
      }
    }
  }

  /**
   * On the source the analysis builds from, so it is applied only to a traversal that is run while the script is built: a terminated
   * traversal passed as an argument. Its steps give way to a single value, which is what its terminal step then answers (one of
   * {@link #ARGUMENT_VALUES}). One that writes raises a {@link WriteRefusedException} instead. A decoration
   * strategy, so it comes before every strategy that prepares the steps for running.
   */
  private static final class ArgumentTraversalStrategy extends AbstractTraversalStrategy<TraversalStrategy.DecorationStrategy>
      implements TraversalStrategy.DecorationStrategy {
    // FOR EACH ARGUMENT, IN THE ORDER THEY ARE BUILT, HOW MANY OF ARGUMENT_VALUES IT SKIPS PAST THE ONE THE ARGUMENT BEFORE IT STANDS
    // FOR (THE FIRST ARGUMENT STARTS FROM THE FIRST VALUE). NONE FOR THOSE BEYOND THE LAST
    private final int[] choices;
    // THE ARGUMENTS BUILT SO FAR
    private int built = 0;
    // THE INDEX IN ARGUMENT_VALUES OF THE VALUE THE ARGUMENT BUILT LAST STANDS FOR
    private int value = 0;

    private ArgumentTraversalStrategy(final int[] choices) {
      this.choices = choices;
    }

    @Override
    public void apply(final Traversal.Admin<?, ?> traversal) {
      // THE CHILDREN ARE READ FROM THEIR ROOT, AND GO WITH ITS STEPS
      if (!traversal.isRoot())
        return;

      // THE CONFIGURATION OF THE STRATEGIES IS READ TOO: THE ORDER AMONG DECORATION STRATEGIES IS NOT FIXED, SO ONE MAY NOT HAVE ADDED
      // ITS STEPS YET
      final EnumSet<OperationType> writes = EnumSet.noneOf(OperationType.class);
      if (collectWrites(traversal, writes) || collectStrategyWrites(traversal, writes, 0))
        throw new WriteRefusedException();

      final int argument = built++;
      value = (value + (argument < choices.length ? choices[argument] : 0)) % ARGUMENT_VALUES.length;
      TraversalHelper.removeAllSteps(traversal);
      traversal.addStep(new InjectStep<>(traversal, ARGUMENT_VALUES[value]));
    }

    /**
     * The choices to build the script again with, after it failed: the value of the last argument that was built moves on to the
     * next one, and once it has tried them all, the argument built before it does, as the digits of a counter. The arguments that
     * were not built are not part of the failure, so they start from the value of the one before them.
     *
     * @return the choices, or {@code null} when every combination of the arguments built before the failure was tried (also when
     * none was built: the failure is not about the value of an argument)
     */
    private int[] nextChoices() {
      final int[] next = Arrays.copyOf(choices, built);
      for (int i = built - 1; i >= 0; i--)
        if (next[i] + 1 < ARGUMENT_VALUES.length) {
          next[i]++;
          return Arrays.copyOf(next, i + 1);
        }
      return null;
    }
  }

  private static final class WriteRefusedException extends RuntimeException {
    private WriteRefusedException() {
      super("A Gremlin traversal that writes was not run while its script was analysed", null, false, false);
    }
  }
}
