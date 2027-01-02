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

import com.arcadedb.database.Database;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.apache.commons.configuration2.Configuration;
import org.apache.commons.configuration2.MapConfiguration;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A terminated traversal passed as an argument ({@code g.V(g.V().limit(1).id().next())}) runs when its statement runs, not while the
 * statement is analysed: the analysis tells what a script does from what the script builds, and reads no record to build it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinArgumentTraversalAnalysisTest {
  private static final String NAMES = "g.V().hasLabel('Probe').values('name')";

  private final AtomicInteger recordsRead = new AtomicInteger();

  private ArcadeGraph graph;
  private Database    database;

  @BeforeEach
  void setup() {
    graph = ArcadeGraph.open("./target/test-gremlin-argument-traversal-analysis");
    database = (Database) graph.getDatabase();
    database.getSchema().createVertexType("Probe");
    database.getSchema().createEdgeType("Link");
    database.transaction(() -> database.newVertex("Probe").set("name", "stored").save());
    database.getEvents().registerListener((AfterRecordReadListener) record -> {
      recordsRead.incrementAndGet();
      return record;
    });
  }

  @AfterEach
  void teardown() {
    if (graph != null)
      graph.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = { "next()", "next(2)", "toList()", "toSet()", "toBulkSet()", "hasNext()", "tryNext()", "explain()" })
  void theAnalysisReadsNoRecordForAnArgument(final String terminal) {
    assertIsAReadThatReadsNothing("g.inject(" + NAMES + "." + terminal + ")");
  }

  @ParameterizedTest
  @ValueSource(strings = { "next()", "next(2)", "toList()", "toSet()", "toBulkSet()", "hasNext()", "tryNext()", "explain()" })
  void theAnalysisAnswersTheSameWhateverTheArgumentFinds(final String terminal) {
    for (final String name : new String[] { "stored", "absent" })
      assertIsAReadThatReadsNothing("g.inject(g.V().hasLabel('Probe').has('name', '" + name + "').id()." + terminal + ")");
  }

  @Test
  void anArgumentNoStepTakesIsRefusedWithoutBeingRun() {
    // iterate() ANSWERS THE TRAVERSAL ITSELF, WHICH NO STEP TAKES AS A VALUE: REFUSED WHETHER OR NOT A RECORD MATCHES
    for (final String name : new String[] { "stored", "absent" })
      assertThatThrownBy(() -> analyze("g.inject(g.V().hasLabel('Probe').has('name', '" + name + "').iterate())"))
          .isInstanceOf(CommandParsingException.class);

    assertThat(recordsRead).hasValue(0);
    assertThat(database.isTransactionActive()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      "g.V(" + NAMES + ".next())",//
      "g.V(g.V().hasLabel('Probe').next()).values('name')",//
      "g.V().hasId(g.V().hasLabel('Probe').id().next())",//
      "g.V().has('name', " + NAMES + ".next())",//
      "g.V().has('name', P.within(" + NAMES + ".toList()))",//
      "g.V().has('name', P.eq(" + NAMES + ".next()))",//
      "g.V().has('name', P.gt(g.V().hasLabel('Probe').count().next()))",//
      "g.V().has('name', P.lt(g.V().hasLabel('Probe').count().next()))",//
      "g.V().has('name', P.between(g.V().hasLabel('Probe').count().next(), g.V().hasLabel('Probe').count().next()))",//
      "g.V().has('name', P.inside(g.V().hasLabel('Probe').count().next(), g.V().hasLabel('Probe').count().next()))",//
      "g.inject(g.V().has('name', P.within(" + NAMES + ".toList())).id().next())",//
      "g.inject(g.V().hasLabel('Probe').tryNext())",//
      "g.withSack(" + NAMES + ".next()).V().sack()",//
      "g.withSideEffect('k', " + NAMES + ".toList()).V()",//
      "g.withStrategies(SubgraphStrategy(vertices: __.has('name', " + NAMES + ".next()))).V()",//
      "g.withStrategies(PartitionStrategy(partitionKey: " + NAMES + ".next(), writePartition: 'a', readPartitions: " + NAMES
          + ".toList())).V()",//
      "g.withStrategies(SeedStrategy(seed: g.V().hasLabel('Probe').count().next())).V().sample(1)" })
  void aScriptThatTakesItsArgumentsFromTraversalsIsAnalysedWithoutRunningThem(final String script) {
    assertIsAReadThatReadsNothing(script);
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: g.inject(['a']).next())).V()",//
      "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: " + NAMES + ".fold().next())).V()",//
      "g.withStrategies(ProductiveByStrategy(productiveKeys: " + NAMES + ".fold().next())).V()",//
      "g.withStrategies(ReservedKeysVerificationStrategy(keys: " + NAMES + ".fold().next())).V()" })
  void aStrategyOptionThatIsACollectionCanComeFromAnArgument(final String script) {
    assertIsAReadThatReadsNothing(script);

    // AND THE STATEMENT RUNS
    database.query("gremlin", script).close();
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      "g.V().hasLabel('Probe').valueMap().with(WithOptions.tokens, g.inject(1).next())",//
      "g.V().hasLabel('Probe').valueMap().with(WithOptions.tokens, g.inject(true).next())",//
      "g.V().hasLabel('Probe').valueMap().with(WithOptions.tokens, g.V().hasLabel('Probe').has('name', 'stored').constant(2).next())",//
      "g.V().hasLabel('Probe').index().with(WithOptions.indexer, g.inject(1).next())",//
      "g.V().hasLabel('Probe').index().with(WithOptions.indexer, g.inject(0).next())" })
  void aStepOptionThatIsANumberOrABooleanCanComeFromAnArgument(final String script) {
    assertIsAReadThatReadsNothing(script);

    // AND THE STATEMENT RUNS
    database.query("gremlin", script).close();
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      // A COLLECTION, THEN AN INTEGER
      "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: g.inject(['stored']).next())).V()"
          + ".valueMap().with(WithOptions.tokens, g.inject(1).next())",//
      // AN INTEGER, THEN A COLLECTION
      "g.V().hasLabel('Probe').valueMap().with(WithOptions.tokens, g.inject(1).next()); "
          + "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: g.inject(['stored']).next())).V()",//
      // A COLLECTION, A STRING AND AN INTEGER
      "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: g.inject(['stored']).next()))"
          + ".V().has('name', " + NAMES + ".next()).valueMap().with(WithOptions.tokens, g.inject(1).next())" })
  void argumentsThatRequireValuesOfDifferentClassesAreAnalysedTogether(final String script) {
    assertIsAReadThatReadsNothing(script);

    // AND THE STATEMENT RUNS
    database.query("gremlin", script).close();
  }

  @Test
  void anArgumentThatWritesAmongArgumentsOfDifferentClassesIsStillAWrite() {
    final QueryEngine.AnalyzedQuery analyzed = analyze(
        "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: g.inject(['a']).next())).V()"
            + ".valueMap().with(WithOptions.tokens, g.inject(1).next()).V(g.addV('Probe').id().next())");

    assertThat(analyzed.getOperationTypes()).contains(OperationType.CREATE).doesNotContain(OperationType.READ);
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
    assertThat(recordsRead).hasValue(0);
  }

  @Test
  void aScriptWithManyArgumentsOfTheSameClassIsAnalysed() {
    // EVERY ARGUMENT NEEDS A COLLECTION: THE ONES AFTER THE FIRST START FROM THE VALUE THE FIRST ONE TOOK
    final String statement = "g.withStrategies(PartitionStrategy(partitionKey: 'name', readPartitions: g.inject(['stored']).next())).V()";
    final String script = String.join("; ", Collections.nCopies(40, statement));

    assertIsAReadThatReadsNothing(script);

    // AND THE STATEMENT RUNS
    database.query("gremlin", script).close();
  }

  @Test
  void aTraversalBoundAsAParameterIsReadWhenAnArgumentTakesIt() {
    final ArcadeGremlin gremlin = graph.gremlin("g.inject([1]).combine(g.V().has('name', p0).values('name').next())");
    gremlin.setParameters(Map.of("p0", __.addV("Probe").constant(List.of(2))));

    final QueryEngine.AnalyzedQuery analyzed = gremlin.parse();

    assertThat(analyzed.isIdempotent()).isFalse();
    assertThat(analyzed.getOperationTypes()).contains(OperationType.CREATE).doesNotContain(OperationType.READ);
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
  }

  @Test
  void aTraversalBoundAsAParameterThatOnlyReadsIsARead() {
    final ArcadeGremlin gremlin = graph.gremlin("g.inject([1]).combine(g.V().has('name', p0).values('name').next())");
    gremlin.setParameters(Map.of("p0", __.V().hasLabel("Probe").count()));

    final QueryEngine.AnalyzedQuery analyzed = gremlin.parse();

    assertThat(analyzed.isIdempotent()).isTrue();
    assertThat(analyzed.getOperationTypes()).containsExactly(OperationType.READ);
    assertThat(recordsRead).hasValue(0);
    assertThat(database.isTransactionActive()).isFalse();
  }

  @Test
  void aTraversalHeldByAParameterThatIsACollectionOrAMapIsRead() {
    final String script = "g.inject([1]).combine(g.V().has('name', p0).values('name').next())";
    final List<Map<String, Object>> parameters = List.of(Map.of("p0", List.of(__.addV("Probe").constant(List.of(2)))),
        Map.of("p0", Map.of("k", __.addV("Probe").constant(List.of(2)))), Map.of("p0", new Object[] { __.addV("Probe").constant(List.of(2)) }));

    for (final Map<String, Object> bindings : parameters) {
      final ArcadeGremlin gremlin = graph.gremlin(script);
      gremlin.setParameters(bindings);

      final QueryEngine.AnalyzedQuery analyzed = gremlin.parse();

      assertThat(analyzed.isIdempotent()).as("%s", bindings).isFalse();
      assertThat(analyzed.getOperationTypes()).as("%s", bindings).contains(OperationType.CREATE).doesNotContain(OperationType.READ);
    }
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
  }

  @Test
  void aParameterThatHoldsItselfIsReadOnce() {
    final List<Object> cycle = new ArrayList<>();
    for (int i = 0; i < 40; i++)
      cycle.add(cycle);
    final Map<String, Object> self = new HashMap<>();
    self.put("k", self);
    self.put("list", cycle);

    final ArcadeGremlin gremlin = graph.gremlin("g.V().hasLabel('Probe').count()");
    gremlin.setParameters(Map.of("p0", cycle, "p1", self));

    final QueryEngine.AnalyzedQuery analyzed = gremlin.parse();

    assertThat(analyzed.isIdempotent()).isTrue();
    assertThat(analyzed.getOperationTypes()).containsExactly(OperationType.READ);
  }

  @Test
  void aParameterThatIsALazyIterableIsNotIterated() {
    final AtomicInteger iterated = new AtomicInteger();
    final Iterable<Object> lazy = () -> {
      iterated.incrementAndGet();
      return List.of().iterator();
    };

    final ArcadeGremlin gremlin = graph.gremlin("g.V().hasLabel('Probe').count()");
    gremlin.setParameters(Map.of("p0", lazy));

    assertThat(gremlin.parse().getOperationTypes()).containsExactly(OperationType.READ);
    assertThat(iterated).hasValue(0);
  }

  @Test
  void theConfigurationOfAStrategyBoundAsAParameterIsReadOnceAndNeverIterated() {
    final AtomicInteger iterated = new AtomicInteger();
    final Iterable<Object> lazy = () -> {
      iterated.incrementAndGet();
      return List.of().iterator();
    };
    final List<Object> cycle = new ArrayList<>();
    for (int i = 0; i < 40; i++)
      cycle.add(cycle);

    final ArcadeGremlin gremlin = graph.gremlin("g.V().hasLabel('Probe').count()");
    gremlin.setParameters(Map.of("p0", new ConfiguredStrategy(lazy), "p1", new ConfiguredStrategy(cycle)));

    assertThat(gremlin.parse().getOperationTypes()).containsExactly(OperationType.READ);
    assertThat(iterated).hasValue(0);
  }

  @Test
  void aQueryHeldByTheConfigurationOfAStrategyBoundAsAParameterIsRead() {
    final ArcadeGremlin gremlin = graph.gremlin("g.V().hasLabel('Probe').count()");
    gremlin.setParameters(Map.of("p0", new ConfiguredStrategy(List.of(__.addV("Probe")))));

    final QueryEngine.AnalyzedQuery analyzed = gremlin.parse();

    assertThat(analyzed.isIdempotent()).isFalse();
    assertThat(analyzed.getOperationTypes()).contains(OperationType.CREATE).doesNotContain(OperationType.READ);
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
  }

  @Test
  void aScriptThatFailsForAnotherReasonStillFailsAmongManyArguments() {
    final String script = "g.V(" + NAMES + ".next(), " + NAMES + ".next(), " + NAMES + ".next(), " + NAMES + ".next(), " + NAMES
        + ".next(), " + NAMES + ".next(), " + NAMES + ".next(), " + NAMES + ".next()).has('name', " + NAMES + ".iterate())";

    assertThatThrownBy(() -> analyze(script)).isInstanceOf(CommandParsingException.class);

    assertThat(recordsRead).hasValue(0);
    assertThat(database.isTransactionActive()).isFalse();
  }

  @Test
  void anArgumentThatWritesAfterAStepOptionThatIsANumberIsStillAWrite() {
    final QueryEngine.AnalyzedQuery analyzed = analyze(
        "g.V().valueMap().with(WithOptions.tokens, g.inject(1).next()).V(g.addV('Probe').id().next())");

    assertThat(analyzed.getOperationTypes()).contains(OperationType.CREATE).doesNotContain(OperationType.READ);
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
  }

  @Test
  void anArgumentThatWritesAfterACollectionOptionIsStillAWrite() {
    final QueryEngine.AnalyzedQuery analyzed = analyze(
        "g.withStrategies(PartitionStrategy(partitionKey: 'name', writePartition: 'a', readPartitions: g.inject(['a']).next()))"
            + ".V(g.addV('Probe').id().next())");

    assertThat(analyzed.getOperationTypes()).contains(OperationType.CREATE).doesNotContain(OperationType.READ);
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      "g.mergeV([(T.label): g.V().hasLabel('Probe').label().next()])",//
      "g.addV().property(T.label, g.V().hasLabel('Probe').label().next())",//
      "g.V(g.V().hasLabel('Probe').id().next()).property('name', " + NAMES + ".next())" })
  void aWriteThatTakesItsArgumentsFromTraversalsIsAnalysedWithoutRunningThem(final String script) {
    final QueryEngine.AnalyzedQuery analyzed = analyze(script);

    assertThat(analyzed.isIdempotent()).as(script).isFalse();
    assertThat(analyzed.getOperationTypes()).as(script).isNotEmpty().doesNotContain(OperationType.READ);
    assertThat(recordsRead).as(script).hasValue(0);
    assertThat(database.countType("Probe", true)).as(script).isEqualTo(1L);
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      "g.V(g.withStrategies(SubgraphStrategy(vertices: __.property('touched', true))).V().id().next())",//
      "g.V(g.withStrategies(SubgraphStrategy(edges: __.addE('Link'))).E().id().next())",//
      "g.V(g.withStrategies(SubgraphStrategy(vertices: __.drop())).V().id().explain())",//
      "g.inject(g.V().hasLabel('Probe').sideEffect(__.addV('Probe')).id().next())",//
      "g.inject(g.addV('Probe').explain())",//
      "g.inject(g.V().hasLabel('Probe').drop().iterate())" })
  void anArgumentThatWritesIsStillAWrite(final String script) {
    final QueryEngine.AnalyzedQuery analyzed = analyze(script);

    assertThat(analyzed.isIdempotent()).as(script).isFalse();
    assertThat(analyzed.getOperationTypes()).as(script).isNotEmpty().doesNotContain(OperationType.READ);
    assertThat(database.countType("Probe", true)).as(script).isEqualTo(1L);
  }

  @ParameterizedTest
  @ValueSource(strings = {//
      "g.inject([1]).combine(g.inject(__.addV('Probe')).next())",//
      "g.inject([1]).merge(g.V().limit(1).constant(__.addV('Probe')).next())",//
      "g.inject([1]).difference(g.withSideEffect('k', __.addV('Probe')).inject(1).select('k').next())",//
      "g.inject([1]).intersect(g.withSack(__.addV('Probe')).inject(1).sack().next())",//
      "g.inject([1]).disjunct(g.inject([__.addV('Probe')]).unfold().next())",//
      "g.inject([1]).product(g.inject(g.inject(__.addV('Probe')).next()).next())" })
  void aWritingTraversalAnsweredByAnArgumentIsAWrite(final String script) {
    // THE ARGUMENT ANSWERS A TRAVERSAL WRITTEN INSIDE IT, WHICH THE STEP THAT TAKES THE ARGUMENT RUNS
    final QueryEngine.AnalyzedQuery analyzed = analyze(script);

    assertThat(analyzed.isIdempotent()).as(script).isFalse();
    assertThat(analyzed.getOperationTypes()).as(script).containsExactly(OperationType.CREATE);
    assertThat(recordsRead).as(script).hasValue(0);
    assertThat(database.countType("Probe", true)).as(script).isEqualTo(1L);
  }

  @Test
  void theOperationsOfATraversalAnsweredByAnArgumentAreAddedToThoseOfTheStatement() {
    final QueryEngine.AnalyzedQuery analyzed = analyze("g.V().property('name', g.inject(__.V().drop()).next())");

    assertThat(analyzed.getOperationTypes()).containsExactlyInAnyOrder(OperationType.UPDATE, OperationType.DELETE);
    assertThat(database.countType("Probe", true)).isEqualTo(1L);
  }

  @Test
  void anIoStepInAnArgumentIsNotRunByTheAnalysis() {
    final String path = "./target/test-gremlin-argument-traversal-analysis.json";
    final File file = new File(path);
    file.delete();
    try {
      final QueryEngine.AnalyzedQuery analyzed = analyze("g.inject(g.io('" + path + "').write().toList())");
      assertThat(analyzed.isIdempotent()).isFalse();
      assertThat(analyzed.getOperationTypes()).doesNotContain(OperationType.READ);
      assertThat(recordsRead).hasValue(0);
      assertThat(file).doesNotExist();
    } finally {
      file.delete();
    }
  }

  @Test
  void aParameterOfAnArgumentIsAnalysedWithOrWithoutItsValue() {
    final String script = "g.V(g.V().hasLabel('Probe').has('name', p0).id().next()).values('name')";

    // WITHOUT THE BINDINGS, AS AN HA FOLLOWER ANALYSES A STATEMENT
    assertIsAReadThatReadsNothing(script);

    final ArcadeGremlin gremlin = graph.gremlin(script);
    gremlin.setParameters(Map.of("p0", "stored"));
    assertThat(gremlin.parse().getOperationTypes()).containsExactly(OperationType.READ);
    assertThat(recordsRead).hasValue(0);

    try (final ResultSet result = database.query("gremlin", script, Map.of("p0", "stored"))) {
      assertThat(result.next().<String>getProperty("result")).isEqualTo("stored");
    }
  }

  @Test
  void theStatementStillRunsItsArgumentTraversal() {
    try (final ResultSet result = database.query("gremlin", "g.V(g.V().hasLabel('Probe').id().next()).values('name')")) {
      assertThat(result.next().<String>getProperty("result")).isEqualTo("stored");
      assertThat(result.hasNext()).isFalse();
    }
    assertThat(database.isTransactionActive()).isFalse();
  }

  @Test
  void anArgumentThatFindsNothingFailsWhenTheStatementRuns() {
    final String script = "g.V(g.V().hasLabel('Probe').has('name', 'absent').id().next())";

    assertIsAReadThatReadsNothing(script);
    assertThatThrownBy(() -> database.query("gremlin", script).close()).isInstanceOf(CommandExecutionException.class);
    assertThat(database.isTransactionActive()).isFalse();
  }

  /**
   * A strategy that does nothing and holds {@code value} in its configuration.
   */
  private static final class ConfiguredStrategy extends AbstractTraversalStrategy<TraversalStrategy.DecorationStrategy>
      implements TraversalStrategy.DecorationStrategy {
    private final Configuration configuration;

    private ConfiguredStrategy(final Object value) {
      this.configuration = new MapConfiguration(Map.of("option", value));
    }

    @Override
    public void apply(final Traversal.Admin<?, ?> traversal) {
    }

    @Override
    public Configuration getConfiguration() {
      return configuration;
    }
  }

  private void assertIsAReadThatReadsNothing(final String script) {
    final QueryEngine.AnalyzedQuery analyzed = analyze(script);

    assertThat(analyzed.isIdempotent()).as(script).isTrue();
    assertThat(analyzed.getOperationTypes()).as(script).containsExactly(OperationType.READ);
    assertThat(recordsRead).as("records read while analysing '%s'", script).hasValue(0);
    assertThat(database.isTransactionActive()).as(script).isFalse();
  }

  private QueryEngine.AnalyzedQuery analyze(final String script) {
    return database.getQueryEngine("gremlin").analyze(script);
  }
}
