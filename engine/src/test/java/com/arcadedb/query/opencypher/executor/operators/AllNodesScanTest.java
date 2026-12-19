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
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.optimizer.AnchorSelector;
import com.arcadedb.query.opencypher.optimizer.plan.AnchorSelection;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalNode;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.rules.IndexSelectionRule;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The scan of every vertex type, which starts a pattern whose nodes have no label (#15730).
 * <p>
 * Not a {@code TestHelper}: the database needs a security manager, which only a factory configured before the database is
 * created installs.
 */
class AllNodesScanTest {
  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void createGraph() {
    factory = new DatabaseFactory("./target/databases/AllNodesScanTest").setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B EXTENDS A");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.transaction(() -> {
      database.newVertex("A").set("id", 1).save();
      database.newVertex("B").set("id", 2).save();
      database.newVertex("C").set("id", 3).save();
      database.newVertex("C").set("id", 4).save();
      database.newDocument("D").set("id", 5).save();
    });
  }

  @AfterEach
  void dropDatabase() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void scansEveryVertexTypeOnce() {
    assertThat(ids(new AllNodesScan("n", 4, 4))).containsExactlyInAnyOrder(1, 2, 3, 4);
  }

  @Test
  void appliesThePushedFilters() {
    final AllNodesScan scan = new AllNodesScan("n", 4, 4);
    scan.pushDownFilter(where("n.id > 1"));
    scan.pushDownFilter(where("n.id < 4"));
    assertThat(ids(scan)).containsExactlyInAnyOrder(2, 3);
    assertThat(scan.explain(0)).contains("AllNodesScan(n)").contains("n.id > 1").contains("n.id < 4");
  }

  @Test
  void stopsAtTheDeadline() {
    final BasicCommandContext expired = context();
    expired.setCommandDeadline(0L, "the test deadline", false);
    assertThatThrownBy(() -> ids(new AllNodesScan("n", 4, 4), expired)).isInstanceOf(TimeoutException.class);
  }

  /** The plan is cached, the types are not: a type created after the plan was built is part of the graph it scans. */
  @Test
  void aTypeCreatedAfterPlanningIsScanned() {
    final AllNodesScan scan = new AllNodesScan("n", 4, 4);
    assertThat(ids(scan)).hasSize(4);
    database.command("sql", "CREATE VERTEX TYPE Later");
    database.transaction(() -> database.newVertex("Later").set("id", 6).save());
    assertThat(ids(scan)).containsExactlyInAnyOrder(1, 2, 3, 4, 6);
  }

  @Test
  void nothingIsReadAfterAClose() {
    final ResultSet rs = new AllNodesScan("n", 4, 4).execute(context(), 1);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    rs.close();
    assertThat(rs.hasNext()).isFalse();
  }

  /** Planning must not refuse a statement for the size of a type it does not name. */
  @Test
  void planningDoesNotCountADeniedType() {
    assertThat(anchorOfAnyNode().getEstimatedCardinality()).isEqualTo(4);
    bindUserDenying("C");
    final AnchorSelection anchor = anchorOfAnyNode();
    assertThat(anchor.getEstimatedCardinality()).isEqualTo(2);
    assertThat(anchor.useIndex()).isFalse();
  }

  /**
   * The plan one user's statement builds is cached for every user: a type that user may not read and no index covers is still one
   * the lookup has to walk, so the plan must not be chosen as if it were not there.
   */
  @Test
  void aDeniedTypeNoIndexCoversIsStillWalked() {
    database.command("sql", "CREATE PROPERTY A.id INTEGER");
    database.command("sql", "CREATE INDEX ON A (id) UNIQUE");
    assertThat(coverById().walked()).isEqualTo(2);
    bindUserDenying("C");
    assertThat(coverById().walked()).isPositive();
  }

  private StatisticsProvider.MultiTypeCover coverById() {
    return new StatisticsProvider((DatabaseInternal) database).coverOfEveryVertexType((properties, keyTypes) -> properties.equals(List.of("id")));
  }

  @Test
  void anAnchorWithNoLabelScansEveryVertexType() {
    final StatisticsProvider statistics = new StatisticsProvider((DatabaseInternal) database);
    final PhysicalOperator operator = new IndexSelectionRule(statistics, new CostModel(statistics)).createAnchorOperator(anchorOfAnyNode());
    assertThat(operator).isInstanceOf(AllNodesScan.class);
    assertThat(ids(operator)).containsExactlyInAnyOrder(1, 2, 3, 4);
  }

  private AnchorSelection anchorOfAnyNode() {
    final StatisticsProvider statistics = new StatisticsProvider((DatabaseInternal) database);
    final LogicalNode node = new LogicalNode("n", List.of(), Map.of());
    return new AnchorSelector(statistics, new CostModel(statistics)).evaluateNodeDirect(node, LogicalPlan.forTesting(Map.of("n", node)));
  }

  private static BooleanExpression where(final String condition) {
    return new Cypher25AntlrParser().parse("MATCH (n) WHERE " + condition + " RETURN n").getMatchClauses().getFirst().getWhereClause()
        .getConditionExpression();
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private List<Integer> ids(final PhysicalOperator operator) {
    return ids(operator, context());
  }

  private static List<Integer> ids(final PhysicalOperator operator, final BasicCommandContext context) {
    final List<Integer> ids = new ArrayList<>();
    // a batch smaller than the graph, so that the scan is resumed across types
    try (final ResultSet rs = operator.execute(context, 2)) {
      while (rs.hasNext())
        ids.add(rs.next().<Vertex>getProperty("n").getInteger("id"));
    }
    return ids;
  }

  private void bindUserDenying(final String typeName) {
    bindUserDenying(database, typeName);
  }

  /** Binds to the current thread a user who may read every type but one. */
  static void bindUserDenying(final Database database, final String typeName) {
    final Set<Integer> deniedBuckets = new HashSet<>(database.getSchema().getType(typeName).getBucketIds(false));
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "restricted";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !deniedBuckets.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String name, final ACCESS access) {
        return !typeName.equals(name);
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }
}
