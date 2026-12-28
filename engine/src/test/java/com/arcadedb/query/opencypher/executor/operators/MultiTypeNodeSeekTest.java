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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.AnchorSelector;
import com.arcadedb.query.opencypher.optimizer.plan.AnchorSelection;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.rules.IndexSelectionRule;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The seek of an unlabelled node in the indexes of every vertex type, which starts a pattern on the optimizer path (#15730). Every
 * operator is the one the planner builds for a statement, so the choice of the anchor is tested with it.
 * <p>
 * Not a {@code TestHelper}: the database needs a security manager, as in {@link AllNodesScanTest}.
 */
class MultiTypeNodeSeekTest {
  private static final String BY_UUID = "MATCH (n) WHERE n.uuid = $u RETURN n";
  private static final String BY_LIST = "MATCH (n) WHERE n.uuid IN $u RETURN n";

  private DatabaseFactory factory;
  private Database        database;

  /** Two types with an index on {@code uuid}, one without, one vertex of each carrying the uuid 'all'. */
  @BeforeEach
  void createGraph() {
    factory = new DatabaseFactory("./target/databases/MultiTypeNodeSeekTest").setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE PROPERTY A.uuid STRING");
    database.command("sql", "CREATE INDEX ON A (uuid) NOTUNIQUE");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE PROPERTY B.uuid STRING");
    database.command("sql", "CREATE INDEX ON B (uuid) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.transaction(() -> {
      database.newVertex("A").set("id", 1, "uuid", "all").save();
      database.newVertex("A").set("id", 2, "uuid", "a").save();
      database.newVertex("B").set("id", 3, "uuid", "all").save();
      database.newVertex("B").set("id", 4, "uuid", "b").save();
      database.newVertex("C").set("id", 5, "uuid", "all").save();
      database.newVertex("C").set("id", 6, "uuid", 7).save();
    });
  }

  @AfterEach
  void dropDatabase() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void seeksTheIndexOfEveryTypeAndWalksTheRest() {
    final PhysicalOperator seek = operatorOf(BY_UUID);
    assertThat(seek).isInstanceOf(MultiTypeNodeSeek.class);
    assertThat(ids(seek, "all")).containsExactlyInAnyOrder(1, 3, 5);
    assertThat(seek.explain(0)).contains("MultiTypeNodeSeek(n)").contains("A[uuid]").contains("B[uuid]");

    assertThat(ids(operatorOf("MATCH (n {uuid: $u}) RETURN n"), "b")).containsExactly(4);
  }

  @Test
  void seeksEveryKeyOfAList() {
    final PhysicalOperator seek = operatorOf(BY_LIST);
    assertThat(seek).isInstanceOf(MultiTypeNodeSeek.class);
    assertThat(ids(seek, List.of("a", "b", "a"))).containsExactlyInAnyOrder(2, 4);
    assertThat(ids(seek, new String[] { "all" })).containsExactlyInAnyOrder(1, 3, 5);
    assertThat(seek.explain(0)).contains("A[uuid]").contains("B[uuid]");
    assertThat(ids(seek, List.of())).isEmpty();
  }

  /** An equality no index answers does not hide the list beside it that one does. */
  @Test
  void seeksTheListWhenNoIndexAnswersTheEquality() {
    final PhysicalOperator seek = operatorOf("MATCH (n) WHERE n.id = 4 AND n.uuid IN $u RETURN n");
    assertThat(seek).isInstanceOf(MultiTypeNodeSeek.class);
    assertThat(ids(seek, List.of("a", "b"))).containsExactly(4);
    assertThat(seek.explain(0)).contains("B[uuid]");
  }

  @Test
  void aNullValueMatchesNothing() {
    assertThat(ids(operatorOf(BY_UUID), null)).isEmpty();
    assertThat(ids(operatorOf(BY_LIST), null)).isEmpty();
    assertThat(ids(operatorOf(BY_LIST), Arrays.asList(null, "a"))).containsExactly(2);
  }

  /** A number cannot be a key of the text indexes, and the type without an index holds it. */
  @Test
  void anUnkeyableValueFallsBackToTheWalk() {
    final PhysicalOperator seek = operatorOf(BY_UUID);
    assertThat(ids(seek, 7)).containsExactly(6);
    assertThat(seek.explain(0)).doesNotContain("A[uuid]");
    final PhysicalOperator list = operatorOf(BY_LIST);
    assertThat(ids(list, List.of(7, "a"))).containsExactlyInAnyOrder(2, 6);
    assertThat(list.explain(0)).doesNotContain("A[uuid]");
  }

  /** The plan is cached, the schema is not: the same operator answers once its index is gone, and from an index created since. */
  @Test
  void anIndexDroppedAfterPlanningIsNotSought() {
    final PhysicalOperator seek = operatorOf(BY_UUID);
    assertThat(ids(seek, "all")).hasSize(3);

    database.command("sql", "DROP INDEX `A[uuid]`");
    assertThat(ids(seek, "all")).containsExactlyInAnyOrder(1, 3, 5);
    assertThat(seek.explain(0)).doesNotContain("A[uuid]").contains("B[uuid]");

    database.command("sql", "DROP INDEX `B[uuid]`");
    assertThat(ids(seek, "all")).containsExactlyInAnyOrder(1, 3, 5);
    assertThat(seek.explain(0)).doesNotContain("[uuid]");

    database.command("sql", "CREATE VERTEX TYPE Later");
    database.command("sql", "CREATE PROPERTY Later.uuid STRING");
    database.command("sql", "CREATE INDEX ON Later (uuid) UNIQUE");
    database.transaction(() -> database.newVertex("Later").set("id", 8, "uuid", "all").save());
    assertThat(ids(seek, "all")).containsExactlyInAnyOrder(1, 3, 5, 8);
    assertThat(seek.explain(0)).contains("Later[uuid]");
  }

  /** The value is only in a type the user may read: the refusal must not tell which types hold it. */
  @Test
  void aDeniedTypeRefusesTheSeekAsTheWalkDoes() {
    AllNodesScanTest.bindUserDenying(database, "B");
    final PhysicalOperator seek = operatorOf(BY_UUID);
    assertThat(seek).isInstanceOf(MultiTypeNodeSeek.class);
    assertThatThrownBy(() -> ids(new AllNodesScan("n", 6, 6), "a")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> ids(seek, "a")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> ids(operatorOf(BY_LIST), List.of("a"))).isInstanceOf(SecurityException.class);
  }

  @Test
  void aLimitStopsBeforeTheLaterIndexes() {
    final PhysicalOperator seek = operatorOf(BY_UUID);
    try (final ResultSet rs = seek.execute(context("all"), 1)) {
      assertThat(rs.next().<Vertex>getProperty("n").getInteger("id")).isEqualTo(1);
    }
    assertThat(seek.explain(0)).contains("A[uuid]").doesNotContain("B[uuid]");
  }

  /** More vertices than a seek reads up front, each moved to a key of the list not sought yet while the statement reads it. */
  @Test
  void aWriteOfTheSoughtKeyServesEachVertexOnce() {
    final int count = 300;
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newVertex("A").set("id", 1000 + i, "uuid", "from").save();
    });
    final List<Integer> served = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = operatorOf(BY_LIST).execute(context(List.of("from", "to")), 2)) {
        while (rs.hasNext()) {
          final Vertex vertex = rs.next().getProperty("n");
          served.add(vertex.getInteger("id"));
          vertex.modify().set("uuid", "to").save();
        }
      }
    });
    assertThat(served).hasSize(count).doesNotHaveDuplicates();
  }

  @Test
  void withoutAnIndexTheAnchorIsTheScan() {
    assertThat(anchorOf("MATCH (n) WHERE n.id = $u RETURN n").isMultiTypeSeek()).isFalse();
    assertThat(operatorOf("MATCH (n) WHERE n.id = $u RETURN n")).isInstanceOf(AllNodesScan.class);
    // a value only a row can tell is no anchor
    assertThat(anchorOf("MATCH (n) WHERE n.uuid = n.name RETURN n").isMultiTypeSeek()).isFalse();
    // an equality under an OR does not hold for every row
    assertThat(anchorOf("MATCH (n) WHERE n.uuid = $u OR n.id = 1 RETURN n").isMultiTypeSeek()).isFalse();
  }

  @Test
  void theCostIsTheSeeksAndTheTypesNoIndexCovers() {
    final AnchorSelection anchor = anchorOf(BY_UUID);
    assertThat(anchor.isMultiTypeSeek()).isTrue();
    assertThat(anchor.useIndex()).isTrue();
    assertThat(anchor.toString()).contains("multiTypeSeek");
    final double before = anchor.getEstimatedCost();
    // a type the index does not cover is walked whole
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.newVertex("C").set("id", 100 + i).save();
    });
    assertThat(anchorOf(BY_UUID).getEstimatedCost()).isGreaterThanOrEqualTo(before + 100);
    // planning does not count a type the user may not read
    AllNodesScanTest.bindUserDenying(database, "C");
    assertThat(anchorOf(BY_UUID).getEstimatedCost()).isLessThan(before);
  }

  private static LogicalPlan planOf(final String query) {
    final CypherStatement statement = new Cypher25AntlrParser().parse(query);
    return LogicalPlan.fromAST(statement);
  }

  private AnchorSelection anchorOf(final String query) {
    final StatisticsProvider statistics = new StatisticsProvider((DatabaseInternal) database);
    final LogicalPlan plan = planOf(query);
    return new AnchorSelector(statistics, new CostModel(statistics)).evaluateNodeDirect(plan.getPatternNode("n"), plan);
  }

  /** The operator the planner starts the pattern with, the whole WHERE pushed into it as the optimizer does. */
  private PhysicalOperator operatorOf(final String query) {
    final StatisticsProvider statistics = new StatisticsProvider((DatabaseInternal) database);
    final PhysicalOperator operator = new IndexSelectionRule(statistics, new CostModel(statistics)).createAnchorOperator(anchorOf(query));
    final LogicalPlan plan = planOf(query);
    if (operator instanceof MultiTypeNodeSeek seek && !plan.getWhereFilters().isEmpty())
      seek.pushDownFilter(plan.getWhereFilters().getFirst().getConditionExpression());
    return operator;
  }

  private BasicCommandContext context(final Object value) {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("u", value);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(parameters);
    return context;
  }

  private List<Integer> ids(final PhysicalOperator operator, final Object value) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = operator.execute(context(value), 2)) {
      while (rs.hasNext())
        ids.add(rs.next().<Vertex>getProperty("n").getInteger("id"));
    }
    return ids;
  }
}
