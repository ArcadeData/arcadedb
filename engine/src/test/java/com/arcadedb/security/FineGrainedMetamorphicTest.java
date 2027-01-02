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
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Metamorphic tests of the fine-grained rules: invariants that must hold between two runs of the same data under related policies, or
 * of one policy under related conditions, which need no model of the expected answer. Adding a deny cannot show more, the order and
 * the repetition of rules mean nothing, an index on a property the user may read, a warm plan cache, a restart, another query language
 * and a rolled back write cannot change what the user sees, and an update of an unrelated property cannot move a protected one.
 */
class FineGrainedMetamorphicTest {
  private static final String   PATH = "target/databases/FineGrainedMetamorphicTest";
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String[] NO_R = { "createRecord", "updateRecord", "deleteRecord" };
  private static final long     FIRST = Long.getLong("fgac.fuzz.seed", 1L);

  /** One seed: a database of random records and a random policy. */
  private static final class Fixture {
    final long                          seed;
    final Random                        rnd;
    final DatabaseFactory               factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    Database                            db;
    FineGrainedFuzzTest.Model           model;
    final Map<RID, Map<String, Object>> data    = new LinkedHashMap<>();

    Fixture(final long seed) {
      this.seed = seed;
      this.rnd = new Random(seed);
    }

    String why(final String invariant) {
      return invariant + ", seed " + seed + " privileges=" + model.privileges();
    }

    void bind(final FineGrainedFuzzTest.Model m) {
      PolicyTestUser.forDatabase(db).type("F", m.readByAccess ? ALL : NO_R, m.privileges().toArray(new String[0])).bind();
    }

    void bind() {
      bind(model);
    }
  }

  @FunctionalInterface
  private interface Invariant {
    void check(Fixture f);
  }

  private void forSeeds(final int count, final Invariant invariant) {
    for (long seed = FIRST; seed < FIRST + count; seed++) {
      final Fixture f = new Fixture(seed);
      if (f.factory.exists())
        f.factory.open().drop();
      f.db = f.factory.create();
      try {
        setUp(f);
        invariant.check(f);
      } finally {
        PolicyTestUser.unbind(f.db);
        if (f.db.isTransactionActive())
          f.db.rollback();
        f.db.drop();
        f.factory.close();
      }
    }
  }

  private static void setUp(final Fixture f) {
    final Database db = f.db;
    final VertexType type = db.getSchema().createVertexType("F");
    type.createProperty("a", Type.INTEGER);
    type.createProperty("b", Type.STRING);
    type.createProperty("c", Type.BOOLEAN);
    type.createProperty("s", Type.STRING);
    type.createProperty("k", Type.INTEGER);
    type.createProperty("m", Type.INTEGER);
    db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "F", "k");

    db.transaction(() -> {
      for (int i = 0; i < 25; i++) {
        final Map<String, Object> rec = new LinkedHashMap<>();
        if (f.rnd.nextInt(5) != 0)
          rec.put("a", f.rnd.nextInt(6));
        if (f.rnd.nextInt(5) != 0)
          rec.put("b", String.valueOf((char) ('x' + f.rnd.nextInt(3))));
        if (f.rnd.nextInt(5) != 0)
          rec.put("c", f.rnd.nextBoolean());
        if (f.rnd.nextInt(5) != 0)
          rec.put("s", String.valueOf((char) ('x' + f.rnd.nextInt(3))));
        rec.put("k", f.rnd.nextInt(4));
        rec.put("m", f.rnd.nextInt(4));
        final MutableVertex v = db.newVertex("F");
        for (final Map.Entry<String, Object> e : rec.entrySet())
          v.set(e.getKey(), e.getValue());
        v.save();
        f.data.put(v.getIdentity(), rec);
      }
    });

    f.model = FineGrainedFuzzTest.randomModel(f.rnd);
    // m is never named by a rule, so under a whitelist it has to be granted, or an index over it would be refused by design
    for (final FineGrainedFuzzTest.PropRule r : new ArrayList<>(f.model.propRules))
      if (!r.deny()) {
        f.model.propRules.add(new FineGrainedFuzzTest.PropRule(false, List.of("m"), null));
        break;
      }
    f.bind();
  }

  // ---- views ----------------------------------------------------------------------------------------------------------------

  /** What the bound user sees of the type: record to its visible properties, through the Java iterator. */
  private static Map<RID, Map<String, Object>> view(final Database db) {
    final Map<RID, Map<String, Object>> view = new TreeMap<>();
    for (final Iterator<Record> it = db.iterateType("F", true); it.hasNext(); ) {
      final Document d = it.next().asDocument();
      view.put(d.getIdentity(), new TreeMap<>(d.toMap(false)));
    }
    return view;
  }

  /** What root stores, with every rule lifted. */
  private static Map<RID, Map<String, Object>> stored(final Fixture f) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(f.db.getDatabasePath());
    final SecurityDatabaseUser bound = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      return view(f.db);
    } finally {
      context.setCurrentUser(bound);
    }
  }

  private static Set<RID> rids(final Database db, final String language, final String query, final String column) {
    final Set<RID> out = new HashSet<>();
    try (final ResultSet rs = db.query(language, query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        out.add(column == null ? row.getIdentity().get() : ((Document) row.getProperty(column)).getIdentity());
      }
    }
    return out;
  }

  // ---- invariants -----------------------------------------------------------------------------------------------------------

  @Test
  void addingADenyNeverShowsMore() {
    forSeeds(15, f -> {
      final Map<RID, Map<String, Object>> before = view(f.db);

      final FineGrainedFuzzTest.Model narrower = f.model.copy();
      narrower.readDenies.add(FineGrainedFuzzTest.randomCond(f.rnd));
      narrower.propRules.add(new FineGrainedFuzzTest.PropRule(true, List.of(FineGrainedFuzzTest.PROPS[f.rnd.nextInt(4)]), null));
      f.bind(narrower);
      final Map<RID, Map<String, Object>> after = view(f.db);

      assertThat(before.keySet()).as(f.why("records")).containsAll(after.keySet());
      for (final Map.Entry<RID, Map<String, Object>> e : after.entrySet())
        for (final Map.Entry<String, Object> p : e.getValue().entrySet())
          assertThat(before.get(e.getKey())).as(f.why("property " + p.getKey() + " of " + e.getKey())).containsEntry(p.getKey(), p.getValue());
    });
  }

  @Test
  void aDenyOfUpdatesChangesNothingAUserReads() {
    forSeeds(10, f -> {
      final Map<RID, Map<String, Object>> before = view(f.db);
      final FineGrainedFuzzTest.Model m = f.model.copy();
      m.updateDenies.add("a");
      m.updateDenies.add("b");
      f.bind(m);
      assertThat(view(f.db)).as(f.why("reads")).isEqualTo(before);
    });
  }

  @Test
  void theOrderAndTheRepetitionOfRulesMeanNothing() {
    forSeeds(15, f -> {
      final Map<RID, Map<String, Object>> before = view(f.db);

      final FineGrainedFuzzTest.Model shuffled = f.model.copy();
      Collections.shuffle(shuffled.readDenies, f.rnd);
      Collections.shuffle(shuffled.readGrants, f.rnd);
      Collections.shuffle(shuffled.propRules, f.rnd);
      f.bind(shuffled);
      assertThat(view(f.db)).as(f.why("order")).isEqualTo(before);

      final FineGrainedFuzzTest.Model repeated = f.model.copy();
      repeated.readDenies.addAll(f.model.readDenies);
      repeated.readGrants.addAll(f.model.readGrants);
      repeated.propRules.addAll(f.model.propRules);
      f.bind(repeated);
      assertThat(view(f.db)).as(f.why("repetition")).isEqualTo(before);
    });
  }

  @Test
  void anIndexOnAReadablePropertyChangesNoAnswer() {
    forSeeds(15, f -> {
      final Map<Integer, Set<RID>> before = new HashMap<>();
      for (int v = 0; v < 4; v++)
        before.put(v, rids(f.db, "sql", "SELECT FROM F WHERE m = " + v, null));
      final int[] counts = new int[4];
      for (int v = 0; v < 4; v++)
        counts[v] = count(f.db, "SELECT count(*) AS c FROM F WHERE m = " + v);

      withoutUser(f, () -> f.db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "F", "m"));

      for (int v = 0; v < 4; v++) {
        assertThat(rids(f.db, "sql", "SELECT FROM F WHERE m = " + v, null)).as(f.why("m = " + v)).isEqualTo(before.get(v));
        assertThat(count(f.db, "SELECT count(*) AS c FROM F WHERE m = " + v)).as(f.why("count m = " + v)).isEqualTo(counts[v]);
      }
    });
  }

  @Test
  void aWarmPlanCacheOrAnotherUsersPlanChangesNoAnswer() {
    forSeeds(15, f -> {
      final String[] queries = { "SELECT FROM F WHERE k = 1", "SELECT count(*) AS c FROM F", "SELECT FROM F ORDER BY k",
          "SELECT count(*) AS c FROM F WHERE k = 2" };
      final List<String> first = new ArrayList<>();
      for (final String q : queries)
        first.add(answer(f.db, q));
      // root runs the same statements: its plans are its own
      withoutUser(f, () -> {
        for (final String q : queries)
          answer(f.db, q);
      });
      for (int round = 0; round < 2; round++)
        for (int i = 0; i < queries.length; i++)
          assertThat(answer(f.db, queries[i])).as(f.why(queries[i] + " round " + round)).isEqualTo(first.get(i));
    });
  }

  @Test
  void aRestartChangesNothingAUserSees() {
    forSeeds(8, f -> {
      final Map<RID, Map<String, Object>> before = view(f.db);
      PolicyTestUser.unbind(f.db);
      f.db.close();
      f.db = f.factory.open();
      f.bind();
      assertThat(view(f.db)).as(f.why("after the restart")).isEqualTo(before);
    });
  }

  @Test
  void everyLanguageAndEveryAccessorAnswerTheSameRecords() {
    forSeeds(15, f -> {
      final Set<RID> iterated = view(f.db).keySet();
      assertThat(rids(f.db, "sql", "SELECT FROM F", null)).as(f.why("sql")).isEqualTo(iterated);
      assertThat(rids(f.db, "opencypher", "MATCH (n:F) RETURN n", "n")).as(f.why("opencypher")).isEqualTo(iterated);
      final Set<RID> scanned = new HashSet<>();
      f.db.begin();
      try {
        f.db.scanType("F", true, r -> scanned.add(r.getIdentity()) || true);
      } finally {
        f.db.rollback();
      }
      assertThat(scanned).as(f.why("scanType")).isEqualTo(iterated);
      assertThat(count(f.db, "SELECT count(*) AS c FROM F")).as(f.why("count")).isEqualTo(iterated.size());
      assertThat(f.db.countType("F", true)).as(f.why("countType")).isEqualTo(iterated.size());

      // the properties of a record are the same whichever way they are read
      for (final RID r : iterated) {
        final Map<String, Object> viaIterator = view(f.db).get(r);
        try (final ResultSet rs = f.db.query("sql", "SELECT FROM " + r)) {
          assertThat(new TreeMap<>(rs.next().getElement().get().asDocument().toMap(false))).as(f.why("properties of " + r))
              .isEqualTo(viaIterator);
        }
      }
    });
  }

  @Test
  void aRolledBackWriteLeavesTheStoredStateAsItWas() {
    forSeeds(15, f -> {
      final Map<RID, Map<String, Object>> before = stored(f);
      f.db.begin();
      try {
        f.db.command("sql", "UPDATE F SET k = 3").close();
        f.db.command("sql", "UPDATE F SET m = 9").close();
        f.db.command("sql", "DELETE FROM F WHERE k = 3").close();
      } finally {
        f.db.rollback();
      }
      assertThat(stored(f)).as(f.why("stored state")).isEqualTo(before);
    });
  }

  @Test
  void anUpdateOfAnUnrelatedPropertyMovesNoProtectedValue() {
    forSeeds(15, f -> {
      final Map<RID, Map<String, Object>> before = stored(f);
      f.db.transaction(() -> f.db.command("sql", "UPDATE F SET m = 9").close());
      final Map<RID, Map<String, Object>> after = stored(f);

      assertThat(after.keySet()).as(f.why("records")).isEqualTo(before.keySet());
      for (final RID r : before.keySet()) {
        final Map<String, Object> expected = new TreeMap<>(before.get(r));
        final boolean readable = f.model.readable(f.data.get(r));
        if (readable)
          expected.put("m", 9);
        assertThat(after.get(r)).as(f.why("stored " + r + (readable ? " (visible)" : " (hidden)"))).isEqualTo(expected);
      }
    });
  }

  @Test
  @Tag("slow")
  void manySeedsOfEveryInvariant() {
    forSeeds(100, f -> {
      final Map<RID, Map<String, Object>> before = view(f.db);
      final FineGrainedFuzzTest.Model narrower = f.model.copy();
      narrower.readDenies.add(FineGrainedFuzzTest.randomCond(f.rnd));
      f.bind(narrower);
      assertThat(before.keySet()).as(f.why("records")).containsAll(view(f.db).keySet());
      f.bind();
      assertThat(view(f.db)).as(f.why("back to the policy")).isEqualTo(before);
    });
  }

  // ---- helpers --------------------------------------------------------------------------------------------------------------

  private static int count(final Database db, final String sql) {
    try (final ResultSet rs = db.query("sql", sql)) {
      return ((Number) rs.next().getProperty("c")).intValue();
    }
  }

  /** The rows of a query, in a form that compares: sorted, as a query without ORDER BY has no order to rely on. */
  private static String answer(final Database db, final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = db.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.isElement() ? row.getIdentity().get() + " " + new TreeMap<>(row.getElement().get().asDocument().toMap(false))
            : new TreeMap<>(row.toMap()).toString());
      }
    }
    if (!sql.contains("ORDER BY"))
      Collections.sort(rows);
    return String.join("\n", rows);
  }

  /** Runs {@code work} as the unrestricted user, then binds the user again. */
  private static void withoutUser(final Fixture f, final Runnable work) {
    PolicyTestUser.unbind(f.db);
    try {
      work.run();
    } finally {
      f.bind();
    }
  }

  @SuppressWarnings("unused")
  private static Set<String> names(final Map<String, Object> map) {
    return new TreeSet<>(map.keySet());
  }
}
