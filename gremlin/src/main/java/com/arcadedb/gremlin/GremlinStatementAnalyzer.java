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
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.IoStep;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;

import java.util.ArrayList;
import java.util.EnumSet;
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
 * <li>a traversal that has to run to build another one, a terminated traversal passed as an argument
 * ({@code g.V(g.V().has('name','a').id().next())}), runs only when it reads: the source it is built from carries
 * {@link WriteRefusingStrategy}, which stops one that writes before its first step, and the script is then a write. That holds for a
 * statement that is a traversal source on its own too ({@code g.withSideEffect('k', g.V().count().next())}), which has no traversal but
 * is built, with its arguments, when the script is evaluated</li>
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
      return analyze(traversalsOf(source, query, parameters));
    } catch (final WriteRefusedException e) {
      // THE OUTER TRAVERSAL CANNOT BE BUILT WITHOUT THE VALUE OF THE ONE THAT WRITES, SO WHAT IT DOES IS NOT KNOWN: ANY WRITE
      return anyWrite();
    }
  }

  /**
   * What {@code traversals}, built and not run, do.
   */
  static QueryEngine.AnalyzedQuery analyze(final List<Traversal.Admin<?, ?>> traversals) {
    final EnumSet<OperationType> writes = EnumSet.noneOf(OperationType.class);
    for (final Traversal.Admin<?, ?> traversal : traversals) {
      collectWrites(traversal, writes);
      collectStrategyWrites(traversal, writes, 0);
    }
    return writes.isEmpty() ? read() : result(Set.copyOf(writes));
  }

  /**
   * {@code source} with {@link WriteRefusingStrategy}: a traversal built from it that writes is stopped before its first step, with
   * a {@link WriteRefusedException}.
   */
  static GraphTraversalSource guarded(final GraphTraversalSource source) {
    return source.withStrategies(WriteRefusingStrategy.INSTANCE);
  }

  static QueryEngine.AnalyzedQuery read() {
    return result(READ);
  }

  /**
   * The traversal of every statement of {@code query}, built and not run. Package-private for the tests.
   */
  static List<Traversal.Admin<?, ?>> traversalsOf(final GraphTraversalSource source, final String query,
      final Map<String, Object> parameters) {
    final StatementCollector collector = new StatementCollector(guarded(source), resolverOf(parameters));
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
      if (ctx.rootTraversal() != null)
        // WITH OR WITHOUT ITS TERMINAL STEP, WHICH IS WHAT WOULD RUN IT
        traversals.add(new TraversalRootVisitor<>(this).visitRootTraversal(ctx.rootTraversal()).asAdmin());
      else if (ctx.query() != null)
        // <query>.toString()
        visitQuery(ctx.query());
      else if (ctx.traversalSource() != null)
        // A BARE TRAVERSAL SOURCE, WITH OR WITHOUT A TRANSACTION CONTROL AFTER IT. IT HAS NO TRAVERSAL OF ITS OWN, BUT THE ARGUMENTS OF
        // ITS CONFIGURATION METHODS ARE BUILT WITH IT, AND A TERMINATED TRAVERSAL AMONG THEM RUNS AT THAT MOMENT: THE SOURCE IS BUILT
        // FROM THE GUARDED ONE, WHICH STOPS A TERMINATED TRAVERSAL THAT WRITES
        new GraphTraversalSourceVisitor(this).visitTraversalSource(ctx.traversalSource());
      // A TRANSACTION CONTROL (NEVER APPLIED) OR AN EMPTY STATEMENT: NOTHING THAT READS OR WRITES THE GRAPH
      return null;
    }
  }

  /**
   * On the source the analysis builds from, so it runs only for a traversal that is executed while the script is built: a terminated
   * traversal passed as an argument. One that writes is stopped before its first step.
   */
  private static final class WriteRefusingStrategy extends AbstractTraversalStrategy<TraversalStrategy.VerificationStrategy>
      implements TraversalStrategy.VerificationStrategy {
    private static final WriteRefusingStrategy INSTANCE = new WriteRefusingStrategy();

    @Override
    public void apply(final Traversal.Admin<?, ?> traversal) {
      // THE CHILDREN ARE READ FROM THEIR ROOT
      if (traversal.isRoot() && collectWrites(traversal, EnumSet.noneOf(OperationType.class)))
        throw new WriteRefusedException();
    }
  }

  private static final class WriteRefusedException extends RuntimeException {
    private WriteRefusedException() {
      super("A Gremlin traversal that writes was not run while its script was analysed", null, false, false);
    }
  }
}
