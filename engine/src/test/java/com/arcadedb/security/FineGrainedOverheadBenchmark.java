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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the fine-grained rules cost, per workload, against the same database with no rule: five configurations (no security, a user
 * with the ordinary type grants, record rules, property masks, both) over ten workloads. Prints a table; asserts only that each
 * configuration answers the same number of rows as its rules say, never a time (a stall of the JVM would make a bound a coin flip).
 * Run with {@code -Dgroups=benchmark}. The figures are the median of several rounds of a warmed loop, in microseconds per operation.
 */
@Tag("benchmark")
class FineGrainedOverheadBenchmark {
  private static final String PATH   = "target/databases/FineGrainedOverheadBenchmark";
  private static final int    N      = Integer.getInteger("fgac.bench.records", 20_000);
  private static final int    ROUNDS = 7;
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String DENY_SSN    = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}";

  private enum Config {
    NONE("no security"), TYPE_ONLY("type grants"), RECORD_RULES("record rules"), PROPERTY_MASK("property mask"), BOTH("record+property");

    final String label;

    Config(final String label) {
      this.label = label;
    }
  }

  private Database database;
  private List<RID> rids;

  @Test
  void overheadOfEveryConfiguration() {
    final DatabaseFactory factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    try {
      load();
      final String[] workloads = { "rid lookup", "full scan", "indexed lookup", "masked update", "traversal", "insert", "count(*)",
          "sql select all", "edge scan", "algo.wcc" };
      final double[][] micros = new double[workloads.length][Config.values().length];
      final int[] visible = new int[Config.values().length];

      // counted first: the insert workload adds records for every configuration that runs after it
      for (final Config config : Config.values()) {
        bind(config);
        visible[config.ordinal()] = countVisible();
      }
      // two passes over every configuration, the first one warming the JIT for all of them, so the order they run in favours none
      for (int pass = 0; pass < 2; pass++)
        for (final Config config : Config.values()) {
          bind(config);
          for (int w = 0; w < workloads.length; w++)
            micros[w][config.ordinal()] = measure(workloads[w]);
          PolicyTestUser.unbind(database);
        }

      // what each configuration answers is what its rules say, so the table compares like with like
      assertThat(visible[Config.NONE.ordinal()]).isEqualTo(N);
      assertThat(visible[Config.TYPE_ONLY.ordinal()]).isEqualTo(N);
      assertThat(visible[Config.PROPERTY_MASK.ordinal()]).isEqualTo(N);
      assertThat(visible[Config.RECORD_RULES.ordinal()]).isLessThan(N).isGreaterThan(0);
      assertThat(visible[Config.BOTH.ordinal()]).isEqualTo(visible[Config.RECORD_RULES.ordinal()]);

      final StringBuilder report = new StringBuilder("\n=== fine-grained overhead, ").append(N).append(" records, microseconds per operation ===\n");
      report.append(String.format("%-16s", "workload"));
      for (final Config config : Config.values())
        report.append(String.format("%18s", config.label));
      report.append('\n');
      for (int w = 0; w < workloads.length; w++) {
        report.append(String.format("%-16s", workloads[w]));
        for (final Config config : Config.values())
          report.append(String.format("%18.2f", micros[w][config.ordinal()]));
        report.append('\n');
      }
      System.out.println(report);
    } finally {
      PolicyTestUser.unbind(database);
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
      factory.close();
    }
  }

  private void load() {
    final VertexType person = database.getSchema().createVertexType("Person");
    person.createProperty("name", Type.STRING);
    person.createProperty("ssn", Type.STRING);
    person.createProperty("secret", Type.BOOLEAN);
    person.createProperty("k", Type.INTEGER);
    database.getSchema().createEdgeType("Knows");
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Person", "k");
    rids = new ArrayList<>(N);
    final Random rnd = new Random(42);
    database.transaction(() -> {
      for (int i = 0; i < N; i++) {
        final MutableVertex v = database.newVertex("Person").set("name", "n" + i).set("ssn", "s" + i).set("secret", i % 5 == 0)
            .set("k", rnd.nextInt(1000));
        v.save();
        rids.add(v.getIdentity());
      }
    });
    database.transaction(() -> {
      for (int i = 0; i < N; i++)
        database.lookupByRID(rids.get(i), true).asVertex().modify().newEdge("Knows", database.lookupByRID(rids.get((i + 1) % N), true));
    });
  }

  private void bind(final Config config) {
    PolicyTestUser.unbind(database);
    switch (config) {
    case NONE -> {
    }
    case TYPE_ONLY -> PolicyTestUser.forDatabase(database).type("Person", ALL).type("Knows", ALL).bind();
    case RECORD_RULES -> PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).type("Knows", ALL).bind();
    case PROPERTY_MASK -> PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).type("Knows", ALL).bind();
    case BOTH -> PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET, DENY_SSN).type("Knows", ALL).bind();
    }
  }

  private int countVisible() {
    int visible = 0;
    database.begin();
    try {
      for (final Iterator<Record> it = database.iterateType("Person", true); it.hasNext(); it.next())
        ++visible;
    } finally {
      database.rollback();
    }
    return visible;
  }

  /** The records the insert workload added, removed as root, so every configuration measures the same data set. */
  private void removeInserted() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    final SecurityDatabaseUser bound = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      database.transaction(() -> database.command("sql", "DELETE FROM Person WHERE name LIKE 'i%'").close());
    } finally {
      context.setCurrentUser(bound);
    }
  }

  /** Microseconds per operation of the workload, median of {@link #ROUNDS} rounds after a warm-up round. */
  private double measure(final String workload) {
    final Random rnd = new Random(7);
    final int ops;
    final Consumer<Integer> op;
    switch (workload) {
    case "rid lookup" -> {
      ops = 20_000;
      op = i -> {
        try {
          database.lookupByRID(rids.get(rnd.nextInt(N)), true);
        } catch (final RecordNotFoundException ignored) {
          // a hidden record is not found: that is the cost being measured
        }
      };
    }
    case "full scan" -> {
      ops = 1;
      op = i -> {
        database.begin();
        try {
          for (final Iterator<Record> it = database.iterateType("Person", true); it.hasNext(); it.next())
            ;
        } finally {
          database.rollback();
        }
      };
    }
    case "indexed lookup" -> {
      ops = 300;
      op = i -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM Person WHERE k = " + rnd.nextInt(1000))) {
          while (rs.hasNext())
            rs.next();
        }
      };
    }
    case "masked update" -> {
      ops = 2_000;
      op = i -> {
        final RID target = rids.get(1 + 5 * rnd.nextInt(N / 5 - 1));
        database.transaction(() -> database.lookupByRID(target, true).asVertex().modify().set("name", "u" + i).save());
      };
    }
    case "traversal" -> {
      ops = 5_000;
      op = i -> {
        try {
          final Vertex v = database.lookupByRID(rids.get(1 + 5 * rnd.nextInt(N / 5 - 1)), true).asVertex();
          for (final Vertex x : v.getVertices(Vertex.DIRECTION.OUT))
            x.getIdentity();
        } catch (final RecordNotFoundException ignored) {
          // hidden start vertex
        }
      };
    }
    case "insert" -> {
      ops = 2_000;
      op = i -> database.transaction(
          () -> database.newVertex("Person").set("name", "i" + i).set("secret", false).set("k", i % 1000).save());
    }
    case "count(*)" -> {
      ops = 5;
      op = i -> {
        try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM Person")) {
          rs.next();
        }
      };
    }
    case "edge scan" -> {
      ops = 1;
      op = i -> {
        database.begin();
        try {
          for (final Iterator<Record> it = database.iterateType("Knows", true); it.hasNext(); it.next())
            ;
        } finally {
          database.rollback();
        }
      };
    }
    case "algo.wcc" -> {
      ops = 1;
      op = i -> {
        try (final ResultSet rs = database.query("opencypher", "CALL algo.wcc() YIELD node, componentId RETURN count(node) AS c")) {
          rs.next();
        }
      };
    }
    default -> {
      ops = 1;
      op = i -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM Person")) {
          while (rs.hasNext())
            rs.next();
        }
      };
    }
    }

    final double[] rounds = new double[ROUNDS];
    for (int round = -1; round < ROUNDS; round++) {
      final long start = System.nanoTime();
      for (int i = 0; i < ops; i++)
        op.accept(i);
      final double micros = (System.nanoTime() - start) / 1_000.0 / ops;
      if (round >= 0)
        rounds[round] = micros;
    }
    Arrays.sort(rounds);
    if (workload.equals("insert"))
      removeInserted();
    return rounds[ROUNDS / 2];
  }
}
