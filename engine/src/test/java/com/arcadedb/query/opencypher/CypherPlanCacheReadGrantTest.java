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
package com.arcadedb.query.opencypher;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.planner.OptimizerFailures;
import com.arcadedb.query.opencypher.planner.OptimizerStrictMode;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which types a statement asks its user to read, and that the answer is the same planned or run from the plan cache, with the
 * optimizer's strict mode on or off and on both execution paths.
 * <p>
 * Graph: {@code (:A {id: 1})-[:R]->(:B {id: 3})}, {@code (:A {id: 2})-[:R]->(:B {id: 4})}, {@code (:B2 {id: 5})}, B2 extends B,
 * {@code (:D {id: 7})-[:R]->(:A {id: 8})}, {@code (:A {id: 1})-[:R]->(:A {id: 8})}.
 */
class CypherPlanCacheReadGrantTest {
  private static final String PATH = "target/databases/CypherPlanCacheReadGrantTest";

  private static final List<Object> REFUSED = List.of("refused");

  private DatabaseFactory  factory;
  private DatabaseInternal database;

  @BeforeEach
  void createGraph() {
    // Without a security manager the engine asks no file permission at all, whatever user is bound
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = (DatabaseInternal) factory.create();
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE VERTEX TYPE B2 EXTENDS B");
    database.command("sql", "CREATE VERTEX TYPE D");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:A {id: 1})-[:R]->(:B {id: 3}), (:A {id: 2})-[:R]->(:B {id: 4}), (:B2 {id: 5}), "
            + "(:D {id: 7})-[:R]->(a8:A {id: 8}), (a)-[:R]->(a8)"));
    // Reopened so that every statement starts from an empty record cache
    database.close();
    database = (DatabaseInternal) factory.open();
  }

  @AfterEach
  void dropDatabase() {
    bind(null);
    database.drop();
    factory.close();
  }

  /** Every place a statement can write a pattern it reads, on both execution paths. All of them name A, B and R. */
  private static final List<String> NAMING_A_B_R = List.of(
      "MATCH (a:A)-[:R]->(b:B) RETURN a.id AS v",
      "MATCH (b:B)<-[:R]-(a:A) RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(b:B) RETURN b.id AS v",
      "MATCH (a:A)-[:R]->(b:B) RETURN count(DISTINCT b) AS v",
      "MATCH (a:A)-[:R*1..2]->(b:B) RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(b:B) WHERE false RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(x:A|B) RETURN a.id AS v",
      "MATCH (x:B|A)<-[:R]-(a:A) RETURN count(*) AS v",
      "MATCH (a:A)-[:R]->(x:A|B)-[:R*0..1]->(y:A|B) RETURN a.id AS v",
      "MATCH (a:A)-[:R*1..2]->(x:A|B) RETURN count(DISTINCT x) AS v",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b:B) RETURN a.id AS v",
      "MATCH (a:A) WHERE EXISTS { (a)-[:R]->(:B) } RETURN a.id AS v",
      "MATCH (a:A) WHERE (a)-[:R]->(:B) RETURN a.id AS v",
      "MATCH (a:A) RETURN COUNT { MATCH (a)-[:R]->(b:B) RETURN b } AS v",
      "MATCH (a:A) RETURN size([(a)-[:R]->(:B) | 1]) AS v",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(:B) RETURN 1 AS one } RETURN a.id AS v",
      "MATCH (a:A) RETURN a.id AS v UNION ALL MATCH ()-[:R]->(b:B) RETURN 0 AS v",
      "MATCH p = (a:A)-[:R]->(b:B) RETURN length(p) AS v",
      "MATCH (a:A) ((x)-[:R]->(y:B)){1,2} RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(x:(B&B)|D) RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(x:!B) RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(x:B|$('A')) RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(x:B&$any(['B', 'A'])) RETURN a.id AS v",
      "MATCH (a:A)-[r:R|$('R')]->(:B) RETURN a.id AS v",
      "MATCH (a:A)-[r:(R&R)|R]->(:B) RETURN a.id AS v",
      "MATCH (a:A) WHERE EXISTS { (a)-[:R]->(x:(B&B)|D) } RETURN a.id AS v",
      "MATCH (a:A) RETURN size([(a)-[:R]->(x:B|$('A')) | 1]) AS v",
      "MATCH (a:A) RETURN size(COLLECT { MATCH (a)-[:R]->(b:B) RETURN b.id }) AS v",
      "MATCH p = shortestPath((a:A)-[:R*1..3]->(b:B)) RETURN length(p) AS v",
      "WHEN true THEN MATCH (a:A)-[:R]->(b:B) RETURN a.id AS v ELSE RETURN 0 AS v",
      "WITH 1 AS one MATCH (a:A)-[:R]->(b:B) RETURN a.id AS v",
      "MATCH (a:A)-[:R]->(b:B) SET a.seen = 1 RETURN a.id AS v");

  @Test
  void aTypeAReadPatternNamesIsAskedForHoweverTheStatementIsWrittenAndRun() {
    for (final boolean strict : new boolean[] { true, false })
      try (final OptimizerStrictMode off = strict ? null : OptimizerStrictMode.off()) {
        final long failures = OptimizerFailures.getCount();
        for (final String statement : NAMING_A_B_R)
          for (final boolean cached : new boolean[] { false, true })
            for (final String denied : List.of("", "A", "B", "B2", "R", "D")) {
              database.getCypherPlanCache().invalidate();
              if (cached) {
                bind(new ScopedUser(database, Set.of()));
                answer(statement);
              }
              bind(new ScopedUser(database, denied.isEmpty() ? Set.of() : Set.of(denied)));
              final List<Object> answer = answer(statement);
              final String as = statement + ", denied '" + denied + "', cached " + cached + ", strict " + strict;
              if (denied.isEmpty() || denied.equals("D") && !statement.contains("|D)"))
                assertThat(answer).as(as).isNotEqualTo(REFUSED);
              else
                assertThat(answer).as(as).isEqualTo(REFUSED);
            }
        assertThat(OptimizerFailures.getCount()).as("a refusal is not a failure of the optimizer").isEqualTo(failures);
      }
  }

  /** A pattern that is only written asks for no read: the user of a CREATE needs the right to create. */
  @Test
  void aPatternThatIsOnlyCreatedIsNotAskedFor() {
    for (final String statement : List.of(
        "CREATE (b:B {id: 100}) RETURN 1 AS v",
        "MATCH (a:A {id: 1}) CREATE (a)-[:R]->(:B {id: 101}) RETURN 1 AS v",
        "MATCH (a:A {id: 1}) FOREACH (i IN [1] | CREATE (:B {id: 102})) RETURN 1 AS v")) {
      for (int run = 0; run < 2; run++) {
        bind(new ScopedUser(database, Set.of("B")));
        assertThat(write(statement)).as(statement).isEqualTo(List.of(1L));
      }
    }
    // but what it reads while it writes is
    bind(new ScopedUser(database, Set.of("B")));
    assertThat(write("CREATE (a:A {id: COUNT { (:B) }}) RETURN 1 AS v")).isEqualTo(REFUSED);
    assertThat(write("MATCH (a:A) CREATE (:A {id: size([(a)-->(:B) | 1])}) RETURN 1 AS v")).isEqualTo(REFUSED);
  }

  /** A pattern with no label names no type: what it costs is estimated over the types its user may read. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (x {id: 7})-[:R]->(a:A) RETURN a.id AS v",
      "MATCH (a:A)<-[:R]-(x {id: 7}) RETURN a.id AS v",
      "MATCH (x)-[:R]->(a:A) RETURN a.id AS v",
      "MATCH (x)-[:R]->(y) RETURN 1 AS v",
      "MATCH (x {id: 1})-[:R]->(y) RETURN y.id AS v",
      "MATCH (x {id: 1}), (a:A {id: 2}) RETURN x.id AS v",
      "MATCH (x {id: 1})-[:R]->(y), (a:A {id: 2}) RETURN a.id AS v" })
  void anUnlabelledPatternIsAnsweredFromTheCacheAsANewPlanAnswersIt(final String statement) {
    for (final boolean indexed : new boolean[] { false, true }) {
      if (indexed) {
        bind(null);
        database.command("sql", "CREATE PROPERTY A.id INTEGER");
        database.command("sql", "CREATE INDEX ON A (id) NOTUNIQUE");
        // Walking D costs more than starting from A, and the size of D is not known to a user who may not read it
        database.transaction(() -> {
          database.command("opencypher", "UNWIND range(1000, 1099) AS i CREATE (:A {id: i})");
          database.command("opencypher", "UNWIND range(2000, 2999) AS i CREATE (:D {id: i})");
        });
      }
      for (final Set<String> denied : List.of(Set.of("B"), Set.of("D"), Set.of("B", "B2", "D"))) {
        database.getCypherPlanCache().invalidate();
        bind(new ScopedUser(database, Set.of()));
        final List<Object> plannedForAll = answer(statement);

        // the plan of the one who may read everything does not answer the other
        bind(new ScopedUser(database, denied));
        final List<Object> cached = answer(statement);
        database.getCypherPlanCache().invalidate();
        final List<Object> planned = answer(statement);
        assertThat(cached).as("denied %s, indexed %s", denied, indexed).isEqualTo(planned);

        // and the other way round
        bind(new ScopedUser(database, Set.of()));
        assertThat(answer(statement)).as("after %s, indexed %s", denied, indexed).isEqualTo(plannedForAll);
      }
    }
  }

  /** D, which no statement names and nothing here reaches, is large: where the pattern starts from depends on who may count it. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (x {id: 1})-[:R]->(c:C) RETURN c.id AS v",
      "MATCH (c:C)<-[:R]-(x {id: 1}) RETURN c.id AS v" })
  void whereAPlanStartsFromIsDecidedForTheUserWhoRunsIt(final String statement) {
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE PROPERTY C.id INTEGER");
    database.command("sql", "CREATE INDEX ON C (id) NOTUNIQUE");
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(1000, 1099) AS i CREATE (:C {id: i})");
      database.command("opencypher", "UNWIND range(2000, 2999) AS i CREATE (:D {id: i})");
      database.command("opencypher", "MATCH (a:A {id: 1}), (c:C {id: 1000}) CREATE (a)-[:R]->(c)");
    });

    bind(new ScopedUser(database, Set.of("D")));
    final List<Object> planned = answer(statement);

    database.getCypherPlanCache().invalidate();
    bind(new ScopedUser(database, Set.of()));
    assertThat(answer(statement)).isEqualTo(List.of(1000));

    bind(new ScopedUser(database, Set.of("D")));
    assertThat(answer(statement)).isEqualTo(planned);
    // it starts from x, whose scan reads D, where the other starts from c: the two plans are not the same one
    assertThat(planned).isEqualTo(REFUSED);
  }

  /** The answer of the plan cache is remembered by the access state of the user, and no longer than that. */
  @Test
  void aChangeOfTheGrantsIsSeenByTheCachedPlan() {
    final String statement = "MATCH (x)-[r:R]->(y) RETURN type(r) AS v";
    final Object[] state = { new Object() };
    final Set<String> denied = new HashSet<>();
    final AtomicInteger asked = new AtomicInteger();
    bind(new ScopedUser(database, denied) {
      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        asked.incrementAndGet();
        final DocumentType type = database.getSchema().getTypeByBucketId(fileId);
        return type == null || !denied.contains(type.getName());
      }

      @Override
      public Object getAccessState() {
        return state[0];
      }
    });
    answer(statement);
    final PhysicalPlan plan = onlyPlan(statement);
    assertThat(plan.isSharedWithCurrentUser(database)).isTrue();
    asked.set(0);
    assertThat(plan.isSharedWithCurrentUser(database)).isTrue();
    assertThat(asked).as("remembered").hasValue(0);

    denied.add("D");
    state[0] = new Object();
    assertThat(plan.isSharedWithCurrentUser(database)).isFalse();
    denied.clear();
    state[0] = new Object();
    assertThat(plan.isSharedWithCurrentUser(database)).isTrue();

    bind(null);
    assertThat(plan.isSharedWithCurrentUser(database)).isTrue();
  }

  @Test
  void aPlanEstimatedForAUserWhoMayNotReadEveryVertexTypeIsNotShared() {
    final String statement = "MATCH (x)-[r:R]->(y) RETURN type(r) AS v";
    bind(new ScopedUser(database, Set.of("D")));
    answer(statement);
    assertThat(database.getCypherPlanCache().get(statement)).isNull();

    bind(new ScopedUser(database, Set.of()));
    answer(statement);
    final PhysicalPlan shared = onlyPlan(statement);

    bind(new ScopedUser(database, Set.of("D")));
    answer(statement);
    assertThat(onlyPlan(statement)).isSameAs(shared);
    bind(new ScopedUser(database, Set.of("R")));
    assertThat(answer(statement)).isEqualTo(REFUSED);
    bind(null);
    answer(statement);
    assertThat(onlyPlan(statement)).isSameAs(shared);
  }

  @Test
  void aUserWhoMayReadTheNamedTypesReusesTheCachedPlan() {
    final String statement = "MATCH (a:A) RETURN a.id AS v";
    assertThat(answer(statement)).containsExactlyInAnyOrder(1, 2, 8);
    final PhysicalPlan cached = onlyPlan(statement);

    bind(new ScopedUser(database, Set.of("B")));
    assertThat(answer(statement)).containsExactlyInAnyOrder(1, 2, 8);
    assertThat(onlyPlan(statement)).isSameAs(cached);

    // Refused, and the plan stays for the others
    bind(new ScopedUser(database, Set.of("A")));
    assertThat(answer(statement)).isEqualTo(REFUSED);
    assertThat(onlyPlan(statement)).isSameAs(cached);
  }

  private PhysicalPlan onlyPlan(final String statement) {
    final PhysicalPlan plan = database.getCypherPlanCache().get(statement);
    assertThat(plan).isNotNull();
    return plan;
  }

  private List<Object> answer(final String statement) {
    return statement.contains(" SET ") ? write(statement) : values(() -> database.query("opencypher", statement));
  }

  private List<Object> write(final String statement) {
    return values(() -> database.command("opencypher", statement));
  }

  /** The values in no order, as two plans may find the same rows in another one. */
  private static List<Object> values(final Supplier<ResultSet> run) {
    try (final ResultSet rs = run.get()) {
      final List<Object> values = new ArrayList<>();
      while (rs.hasNext())
        values.add(rs.next().getProperty("v"));
      values.sort(Comparator.comparing(String::valueOf));
      return values;
    } catch (final RuntimeException e) {
      for (Throwable cause = e; cause != null; cause = cause.getCause())
        if (cause instanceof SecurityException)
          return REFUSED;
      throw e;
    }
  }

  private void bind(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  /** May do everything but read the records of some types. */
  private static class ScopedUser implements SecurityDatabaseUser {
    private final Set<String>  deniedTypes;
    private final Set<Integer> deniedBucketIds = new HashSet<>();

    private ScopedUser(final DatabaseInternal database, final Set<String> deniedTypes) {
      this.deniedTypes = deniedTypes;
      for (final String typeName : deniedTypes)
        deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));
    }

    @Override
    public String getName() {
      return "scoped";
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access != ACCESS.READ_RECORD || !deniedBucketIds.contains(fileId);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return access != ACCESS.READ_RECORD || !deniedTypes.contains(typeName);
    }

    @Override
    public long getResultSetLimit() {
      return -1;
    }

    @Override
    public long getReadTimeout() {
      return -1;
    }
  }
}
