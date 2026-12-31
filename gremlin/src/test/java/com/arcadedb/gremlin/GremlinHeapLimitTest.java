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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.apache.tinkerpop.gremlin.process.traversal.Operator;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the steps of a Gremlin traversal hold on the heap obeys {@code arcadedb.queryMaxHeapElementsAllowedPerOp} and
 * {@code arcadedb.queryMaxHeapRAM}, as the buffers of the other query languages do, and is given back when the traversal ends.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinHeapLimitTest {
  private static final String PATH     = "target/databases/GremlinHeapLimitTest";
  private static final long   LIMIT    = 1_000L;
  private static final int    VERTICES = 1_500;
  private static final String SETTING  = GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey();

  // EACH PASS DOUBLES THE RESULTS, WHICH ARE EQUAL AND TRAVEL AS ONE: 512 FIT THE LIMIT, 16384 DO NOT
  private static final String FEW      = "g.inject(1).repeat(union(identity(),identity())).times(9)";
  private static final String MANY     = "g.inject(1).repeat(union(identity(),identity())).times(14)";
  // 1500 DIFFERENT VALUES
  private static final String DISTINCT = "g.V().hasLabel('Item').values('n')";
  // 20000 DIFFERENT TEXTS OF 1000 CHARACTERS
  private static final String TEXTS    = "g.inject(0..19999).unfold().asString().concat('" + "x".repeat(1_000) + "')";

  private DatabaseFactory factory;
  private Database        database;
  private ArcadeGraph     graph;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.getSchema().createVertexType("Item");
    database.getSchema().createEdgeType("Next");
    database.transaction(() -> {
      for (int i = 0; i < VERTICES; i++)
        database.newVertex("Item").set("n", i, "parity", i % 2, "text", "x".repeat(200) + i).save();
    });
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, LIMIT);
    graph = ArcadeGraph.openShared(database);
  }

  @AfterEach
  void tearDown() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    graph.close();
    database.drop();
    factory.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // THE LISTS
      MANY + ".fold().count(local)", MANY + ".path().fold().count(local)", DISTINCT + ".fold().count(local)",
      "g.inject(1).map(__.repeat(union(identity(),identity())).times(14).fold()).count(local)",
      // THE MAPS, AND THE LISTS IN THEM
      MANY + ".group().count(local)", DISTINCT + ".group().count(local)", DISTINCT + ".groupCount().count(local)",
      DISTINCT + ".group().by(constant(1)).by(order().fold()).count(local)",
      "g.V().hasLabel('Item').group().by('parity').by('n').count(local)",
      "g.V().hasLabel('Item').group().by('parity').by(group().by('n').by(count())).count(local)",
      "g.V().hasLabel('Item').group().by('parity').by(groupCount().by('n')).count(local)",
      "g.V().hasLabel('Item').group().by('parity').by(tree().by('n')).count(local)",
      "g.V().hasLabel('Item').group().by('parity').by(dedup().by('n').fold()).count(local)",
      DISTINCT + ".tree().count(local)",
      // THE SIDE EFFECTS
      MANY + ".aggregate('x').cap('x').count(local)", DISTINCT + ".aggregate('x').count()",
      DISTINCT + ".local(aggregate('x')).count()", DISTINCT + ".group('x').cap('x').count(local)",
      DISTINCT + ".groupCount('x').cap('x').count(local)", DISTINCT + ".tree('x').cap('x').count(local)",
      // THE STEPS THAT HOLD TRAVERSERS
      DISTINCT + ".order().count()", DISTINCT + ".order().by(desc).limit(1)", DISTINCT + ".order().by(shuffle).limit(1)",
      "g.V().hasLabel('Item').order().by('n').limit(1)", DISTINCT + ".sample(2).count()", DISTINCT + ".barrier().count()",
      DISTINCT + ".barrier(3000).count()", DISTINCT + ".dedup().count()", "g.V().hasLabel('Item').dedup().by('n').count()",
      "g.V().hasLabel('Item').as('a').values('n').as('b').dedup('a','b').count()",
      DISTINCT + ".union(count())", DISTINCT + ".choose(is(gte(0)), fold().count(local), constant(1))",
      DISTINCT + ".tail(2000)",
      "g.inject(1).repeat(union(math('_ * 2'),math('_ * 2 + 1'))).times(12).limit(1)",
      "g.inject(1).emit().repeat(union(math('_ * 2'),math('_ * 2 + 1'))).times(12).count()",
      // ONE VALUE THAT GROWS
      "g.inject([1,2,3,4]).repeat(combine(identity())).times(14).count(local)",
      "g.withSack([1],addAll).inject(1).repeat(union(identity(),identity())).times(14).barrier().sack().count(local)",
      "g.V().hasLabel('Item').limit(400).values('n').fold().product(V().hasLabel('Item').limit(400).values('n').fold()).count(local)",
      // WHAT A TERMINAL STEP COLLECTS WHILE THE SCRIPT IS EVALUATED
      MANY + ".toList()", MANY + ".toBulkSet()", DISTINCT + ".toSet()", MANY + ".next(20000)" })
  void moreElementsThanAllowedAreRefused(final String statement) {
    assertThatThrownBy(() -> rows(statement)).isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(SETTING);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // THE ENTRIES COUNT, NOT THE TRAVERSERS THAT WENT INTO THEM
      "g.V().hasLabel('Item').groupCount().by('parity')", "g.V().hasLabel('Item').group().by('parity').by(count())",
      "g.V().hasLabel('Item').values('parity').group('x').by().by(count()).cap('x')", "g.V().hasLabel('Item').values('parity').groupCount('x').cap('x')",
      "g.V().hasLabel('Item').values('parity').order()", "g.V().hasLabel('Item').values('parity').dedup()",
      "g.V().hasLabel('Item').values('parity').barrier().count()", "g.V().hasLabel('Item').values('parity').union(count(),sum())",
      "g.V().hasLabel('Item').values('parity').toSet()", MANY + ".order().count()", MANY + ".groupCount()", MANY + ".next()",
      // ONE NUMBER IS NOT A COLLECTION
      MANY + ".count()", DISTINCT + ".sum()", DISTINCT + ".max()", DISTINCT + ".mean()",
      // NOR IS WHAT GOES BY ONE AT A TIME
      DISTINCT, MANY, DISTINCT + ".tail(5)", DISTINCT + ".limit(900).order().by(desc)" })
  void whatIsNotHeldIsNotCounted(final String statement) {
    assertThat(rows(statement)).isNotEmpty();
  }

  @Test
  void theAnswersWithinTheLimitsAreTheSame() {
    assertThat(values(FEW + ".fold().count(local)")).containsExactly(512L);
    assertThat(values("g.V().hasLabel('Item').limit(400).values('n').order().by(desc).limit(2)")).containsExactly(399, 398);
    assertThat(values("g.V().hasLabel('Item').limit(400).values('n').tail(3)")).containsExactly(397, 398, 399);
    assertThat(values("g.V().hasLabel('Item').limit(4).group().by('parity').by('n').select(values).unfold()"))
        .containsExactlyInAnyOrder(List.of(0, 2), List.of(1, 3));
    assertThat(values("g.V().hasLabel('Item').limit(4).group('x').by('parity').by(values('n').order().by(desc).fold()).cap('x').select(values).unfold()"))
        .containsExactlyInAnyOrder(List.of(2, 0), List.of(3, 1));
    assertThat(values("g.V().hasLabel('Item').limit(3).values('n').aggregate('x').where(without('x'))")).isEmpty();
    assertThat(values("g.V().hasLabel('Item').limit(3).values('n').aggregate('x').by(math('_ * 2')).cap('x').order(local)"))
        .containsExactly(List.of(0.0, 2.0, 4.0));
    assertThat(values("g.inject(1).emit().repeat(math('_ * 2')).times(3)")).containsExactly(1, 2.0, 4.0, 8.0);
    assertThat(values("g.inject(1).until(is(gt(5))).repeat(math('_ * 2'))")).containsExactly(8.0);
    assertThat(values("g.inject(3,1,2).union(count(),order().fold(),sum())")).containsExactly(3L, List.of(1, 2, 3), 6);
    assertThat(values("g.withSack(1,sum).inject(1,1,1).barrier().sack()")).containsExactly(3, 3, 3);
    assertThat(values("g.inject([1,2]).product([3,4]).count(local)")).containsExactly(4L);
    assertThat(values("g.inject('a').concat(constant('b'),constant('c')).replace('b','dd')")).containsExactly("addc");
  }

  /** One list of 512 for each of 20 rows: never more than 512 elements held at a time. */
  @Test
  void anElementIsCountedForAsLongAsItIsHeld() {
    final String loop = "__.repeat(union(identity(),identity())).times(9)";
    assertThat(values("g.V().hasLabel('Item').limit(20).map(" + loop + ".fold().count(local))")).hasSize(20).containsOnly(512L);
    assertThat(values("g.V().hasLabel('Item').limit(20).local(" + loop + ".group().by(constant('k')).count(local))")).hasSize(20)
        .containsOnly(1L);
    assertThat(values("g.V().hasLabel('Item').limit(20).local(__.union(values('n'),values('text')).order().by(shuffle).count())"))
        .hasSize(20).containsOnly(2L);
    // THE LISTS OF THE KEYS OF ONE MAP ARE HELD TOGETHER
    assertThatThrownBy(() -> rows("g.V().hasLabel('Item').limit(20)." + loop.substring(3) + ".group().by('n').by(order().fold()).count(local)"))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(SETTING);
  }

  private static List<String> statementsPastTheBudget() {
    return List.of(TEXTS + ".fold().count(local)", TEXTS + ".order().count()", TEXTS + ".dedup().count()", TEXTS + ".barrier().count()",
        TEXTS + ".group().count(local)", TEXTS + ".groupCount().count(local)", TEXTS + ".aggregate('x').count()",
        TEXTS + ".tree().count(local)", TEXTS + ".union(count())", TEXTS + ".tail(15000).count()", TEXTS + ".toList()",
        "g.inject(0..19999).unfold().order().by(asString().concat(constant('x')).replace('x','" + "y".repeat(1_000) + "')).count()",
        "g.inject('aaaaaaaaaaaaaaaa').repeat(concat(identity())).times(22).length()",
        "g.inject('" + "a".repeat(20_000) + "').replace('a','" + "b".repeat(1_000) + "').length()");
  }

  @ParameterizedTest
  @MethodSource("statementsPastTheBudget")
  void moreBytesThanTheBudgetAreRefused(final String statement) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 1_000_000L);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);
    assertThatThrownBy(() -> rows(statement)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void whatTheStepsReadPropertiesForIsChargedToo() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 1_000_000L);
    database.transaction(() -> {
      for (int i = 0; i < 1_000; i++)
        database.newVertex("Item").set("long", "y".repeat(10_000) + i).save();
    });
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(4L);
    for (final String step : List.of("order().by('long')", "dedup().by('long')", "aggregate('x').by('long')", "groupCount('x').by('long')"))
      assertThatThrownBy(() -> rows("g.V().hasLabel('Item').has('long')." + step + ".count()")).as(step)
          .isInstanceOf(HeapLimitExceededException.class);
  }

  @Test
  void theBudgetIsGivenBackWhenTheTraversalEnds() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 1_000_000L);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(256L);
    for (final String step : List.of("order()", "dedup()", "aggregate('x')", "local(aggregate('x'))", "fold().unfold()", "barrier()")) {
      // READ TO THE END
      assertThat(rows(TEXTS + "." + step)).hasSize(20_000);
      assertThat(QueryHeapBudget.getReservedBytes()).as(step).isZero();

      // ABANDONED AND CLOSED
      try (final ResultSet resultSet = database.query("gremlin", TEXTS + "." + step)) {
        for (int i = 0; i < 15_000; i++)
          resultSet.next();
        assertThat(QueryHeapBudget.getReservedBytes()).as(step).isPositive();
      }
      assertThat(QueryHeapBudget.getReservedBytes()).as(step).isZero();

      // RUN BY A TERMINAL STEP OF THE SCRIPT
      assertThat(rows(TEXTS + "." + step + ".next()")).hasSize(1);
      assertThat(QueryHeapBudget.getReservedBytes()).as(step).isZero();
    }
  }

  @Test
  void theLimitsCannotBeLeftOutOfTheSource() {
    final GraphTraversalSource g = graph.traversal().withoutStrategies(ArcadeHeapLimitStrategy.class);
    assertThat(g.getStrategies().getStrategy(ArcadeHeapLimitStrategy.class)).isPresent();
    assertThatThrownBy(() -> g.V().hasLabel("Item").fold().next()).isInstanceOf(HeapLimitExceededException.class);
    assertThatThrownBy(() -> rows("g.withoutStrategies(ArcadeHeapLimitStrategy).V().hasLabel('Item').fold()"))
        .isInstanceOf(HeapLimitExceededException.class);
  }

  /** An application that collects the rows of a traversal it runs through the Java API holds them on its own account. */
  @Test
  void theJavaApiCollectsWhatItAsksFor() {
    final GraphTraversalSource g = graph.traversal();
    assertThat(g.V().hasLabel("Item").toList()).hasSize(VERTICES);
    assertThatThrownBy(() -> g.V().hasLabel("Item").order().by("n").toList()).isInstanceOf(HeapLimitExceededException.class);
    assertThatThrownBy(() -> g.V().hasLabel("Item").group().by("parity").next()).isInstanceOf(HeapLimitExceededException.class);
  }

  @Test
  void aCopyOfATraversalHasItsOwnAccount() {
    final Traversal.Admin<Vertex, List<Object>> first = graph.traversal().V().hasLabel("Item").limit(700).values("n").order()
        .by(Order.desc).aggregate("x").fold().asAdmin();
    first.applyStrategies();
    final Traversal.Admin<Vertex, List<Object>> second = first.clone();
    assertThat(first.next()).hasSize(700);
    assertThat(second.next()).hasSize(700);
    assertThat(first.clone().next()).hasSize(700);
  }

  @Test
  void theMergeOfTheSacksIsCheckedInTheJavaApi() {
    assertThat(graph.traversal().withSack(1, Operator.sum).inject(1, 1, 1).barrier().sack().toList()).containsExactly(3, 3, 3);
  }

  @Test
  void aTraversalThatHoldsNothingIsLeftAsItIs() {
    final Traversal.Admin<Vertex, Vertex> traversal = graph.traversal().V().hasLabel("Item").out("Next").asAdmin();
    traversal.applyStrategies();
    assertThat(traversal.getSideEffects()).isNotInstanceOf(ArcadeHeapSideEffects.class);
    assertThat(traversal.toString()).doesNotContain("ArcadeHeap");
  }

  @Test
  void aProfiledTraversalIsHeldToTheLimits() {
    assertThat(rows(DISTINCT + ".limit(500).order().by(desc).dedup().fold().profile()")).hasSize(1);
    assertThat(rows("g.V().hasLabel('Item').limit(500).group().by('parity').by(values('n').order().fold()).profile()")).hasSize(1);
    assertThatThrownBy(() -> rows(DISTINCT + ".order().profile()")).isInstanceOf(HeapLimitExceededException.class);
  }

  @Test
  void aTailLongerThanTheLimitIsRefusedBeforeItIsBuilt() {
    for (final String statement : List.of("g.inject(1).tail(5000)", "g.inject(1).tail(Scope.global, 5000)", "g.inject(1).tail(5000).toList()",
        "g.inject(1).union(identity(), tail(5000L))"))
      for (final boolean query : new boolean[] { true, false })
        assertThatThrownBy(() -> {
          try (final ResultSet resultSet = query ? database.query("gremlin", statement) : database.command("gremlin", statement)) {
            resultSet.hasNext();
          }
        }).as(statement).isInstanceOf(HeapLimitExceededException.class).hasMessageContaining("tail()");

    assertThatThrownBy(() -> database.query("gremlin", "g.inject(1).tail(n)", Map.of("n", 5_000L)).hasNext())
        .isInstanceOf(HeapLimitExceededException.class);
    assertThat(values("g.inject(1,2,3).tail(1000)")).containsExactly(1, 2, 3);
    assertThat(values("g.inject([1,2,3]).tail(Scope.local, 5000)")).containsExactly(List.of(1, 2, 3));
    assertThat(values("g.inject('tail(5000)')")).containsExactly("tail(5000)");
  }

  @Test
  void aNegativeLimitCountsNothing() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    assertThat(values(MANY + ".fold().count(local)")).containsExactly(16_384L);
    assertThat(values(DISTINCT + ".order().tail(5000).count()")).containsExactly((long) VERTICES);
    assertThat(graph.traversal().V().hasLabel("Item").group().by("parity").by(__.count()).next()).hasSize(2);
  }

  private List<Result> rows(final String statement) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("gremlin", statement)) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    return rows;
  }

  private List<Object> values(final String statement) {
    return rows(statement).stream().map(row -> row.getProperty("result")).toList();
  }
}
