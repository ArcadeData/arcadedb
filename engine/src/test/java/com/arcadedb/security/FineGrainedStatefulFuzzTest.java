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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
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
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Stateful differential fuzz test of the fine-grained rules: a random sequence of writes by the restricted user (updates through SQL
 * and through the Java API, with assignments after the save, inserts, deletes, new, parallel and self-looping edges, moves of edges,
 * mass updates), some of them rolled back, with the policy replaced and the database reopened along the way. After every step both
 * what the restricted user sees and what root has stored are compared with a reference model that evaluates the rules straight from
 * their definition: a refused write must change nothing, an allowed one exactly what it wrote, and a hidden property never moves.
 * Seeds are fixed, so a failure names the seed and the steps that reproduce it ({@code -Dfgac.fuzz.seed=N}).
 */
class FineGrainedStatefulFuzzTest {
  private static final String   PATH  = "target/databases/FineGrainedStatefulFuzzTest";
  private static final String[] ALL   = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String[] NO_RD = { "createRecord", "updateRecord", "deleteRecord" };
  private static final long     FIRST = Long.getLong("fgac.fuzz.seed", 1L);
  private static final int      STEPS = Integer.getInteger("fgac.fuzz.steps", 40);

  private record ModelEdge(RID out, RID in) {
  }

  /** One run: the database, the reference model and the log of the steps taken. */
  private static final class Run {
    final long                      seed;
    final Random                    rnd;
    final DatabaseFactory           factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    Database                        db;
    FineGrainedFuzzTest.Model       model;
    final Map<RID, Map<String, Object>> data  = new LinkedHashMap<>();
    final List<ModelEdge>           edges   = new ArrayList<>();
    final List<String>              trace   = new ArrayList<>();

    Run(final long seed) {
      this.seed = seed;
      this.rnd = new Random(seed);
    }

    String why() {
      return "seed " + seed + " privileges=" + model.privileges() + "\nsteps:\n  " + String.join("\n  ", trace);
    }

    boolean visible(final RID r) {
      return model.readable(data.get(r));
    }

    List<RID> visibleRids() {
      final List<RID> list = new ArrayList<>();
      for (final RID r : data.keySet())
        if (visible(r))
          list.add(r);
      return list;
    }

    void bind() {
      PolicyTestUser.forDatabase(db).type("F", model.readByAccess ? ALL : NO_RD, model.privileges().toArray(new String[0])).bind();
    }

    /** Whether writing {@code value} (null removes) to {@code property} of the stored {@code rec} is refused. */
    boolean refuses(final Map<String, Object> rec, final String property, final Object value) {
      if (model.hides(rec, property))
        return true;
      return model.updateDenies.contains(property) && !Objects.equals(rec.get(property), value);
    }
  }

  @Test
  void smokeSeedsAgreeWithTheReferenceModel() {
    for (long seed = FIRST; seed < FIRST + 12; seed++)
      runSeed(seed);
  }

  @Test
  @Tag("slow")
  void manySeedsAgreeWithTheReferenceModel() {
    for (long seed = FIRST; seed < FIRST + 200; seed++)
      runSeed(seed);
  }

  private void runSeed(final long seed) {
    final Run run = new Run(seed);
    if (run.factory.exists())
      run.factory.open().drop();
    run.db = run.factory.create();
    try {
      setUp(run);
      run.model = FineGrainedFuzzTest.randomModel(run.rnd);
      for (final String p : FineGrainedFuzzTest.PROPS)
        if (run.rnd.nextInt(4) == 0)
          run.model.updateDenies.add(p);
      run.bind();
      verify(run, "initial");

      for (int step = 0; step < STEPS; step++) {
        final int pick = run.rnd.nextInt(100);
        if (pick < 22)
          sqlUpdate(run);
        else if (pick < 42)
          apiUpdate(run);
        else if (pick < 48)
          massUpdate(run);
        else if (pick < 60)
          insert(run);
        else if (pick < 68)
          delete(run);
        else if (pick < 78)
          connect(run);
        else if (pick < 86)
          moveEdge(run);
        else if (pick < 93)
          replacePolicy(run);
        else if (pick < 96)
          reopen(run);
        else
          continue;
        verify(run, "after step " + step);
      }
    } finally {
      PolicyTestUser.unbind(run.db);
      if (run.db.isTransactionActive())
        run.db.rollback();
      run.db.drop();
      run.factory.close();
    }
  }

  // ---- fixture --------------------------------------------------------------------------------------------------------------

  private static void setUp(final Run run) {
    final Database db = run.db;
    final VertexType f = db.getSchema().createVertexType("F");
    f.createProperty("a", Type.INTEGER);
    f.createProperty("b", Type.STRING);
    f.createProperty("c", Type.BOOLEAN);
    f.createProperty("s", Type.STRING);
    f.createProperty("k", Type.INTEGER);
    db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "F", "k");
    db.getSchema().createEdgeType("E");

    db.transaction(() -> {
      for (int i = 0; i < 12; i++) {
        final Map<String, Object> rec = randomRecord(run.rnd);
        final MutableVertex v = db.newVertex("F");
        for (final Map.Entry<String, Object> e : rec.entrySet())
          v.set(e.getKey(), e.getValue());
        v.save();
        run.data.put(v.getIdentity(), rec);
      }
      final List<RID> rids = new ArrayList<>(run.data.keySet());
      for (int i = 0; i < 20; i++) {
        final RID x = rids.get(run.rnd.nextInt(rids.size())), y = rids.get(run.rnd.nextInt(rids.size()));
        db.lookupByRID(x, true).asVertex().modify().newEdge("E", db.lookupByRID(y, true));
        run.edges.add(new ModelEdge(x, y));
      }
    });
  }

  private static Map<String, Object> randomRecord(final Random rnd) {
    final Map<String, Object> rec = new LinkedHashMap<>();
    if (rnd.nextInt(5) != 0)
      rec.put("a", rnd.nextInt(6));
    if (rnd.nextInt(5) != 0)
      rec.put("b", String.valueOf((char) ('x' + rnd.nextInt(3))));
    if (rnd.nextInt(5) != 0)
      rec.put("c", rnd.nextBoolean());
    if (rnd.nextInt(5) != 0)
      rec.put("s", String.valueOf((char) ('x' + rnd.nextInt(3))));
    rec.put("k", rnd.nextInt(4));
    return rec;
  }

  private static Object randomValue(final Random rnd, final String property) {
    return switch (property) {
      case "a" -> rnd.nextInt(6);
      case "c" -> rnd.nextBoolean();
      case "k" -> rnd.nextInt(4);
      default -> String.valueOf((char) ('x' + rnd.nextInt(3)));
    };
  }

  private static final String[] WRITABLE = { "a", "b", "c", "s", "k" };

  /** A random change to a record: property to value, a null value removing the property. */
  private static Map<String, Object> randomChange(final Random rnd, final int maxProperties) {
    final Map<String, Object> change = new LinkedHashMap<>();
    for (int i = 0, n = 1 + rnd.nextInt(maxProperties); i < n; i++) {
      final String p = WRITABLE[rnd.nextInt(WRITABLE.length)];
      // the indexed key is never removed, as a record always has one
      change.put(p, !p.equals("k") && rnd.nextInt(5) == 0 ? null : randomValue(rnd, p));
    }
    return change;
  }

  private static RID pick(final Run run, final List<RID> from) {
    return from.isEmpty() ? null : from.get(run.rnd.nextInt(from.size()));
  }

  private static String describe(final Map<String, Object> change) {
    return change.toString();
  }

  // ---- steps ----------------------------------------------------------------------------------------------------------------

  private static void sqlUpdate(final Run run) {
    final RID r = pick(run, run.visibleRids());
    if (r == null)
      return;
    final Map<String, Object> change = randomChange(run.rnd, 3);
    final Map<String, Object> stored = run.data.get(r);
    boolean refused = false;
    final StringBuilder sql = new StringBuilder("UPDATE ").append(r);
    final List<String> sets = new ArrayList<>(), removes = new ArrayList<>();
    for (final Map.Entry<String, Object> e : change.entrySet()) {
      refused |= run.refuses(stored, e.getKey(), e.getValue());
      if (e.getValue() == null)
        removes.add(e.getKey());
      else
        sets.add(e.getKey() + " = " + literal(e.getValue()));
    }
    if (!sets.isEmpty())
      sql.append(" SET ").append(String.join(", ", sets));
    if (!removes.isEmpty())
      sql.append(" REMOVE ").append(String.join(", ", removes));
    run.trace.add((refused ? "expect refused " : "expect ok ") + sql);
    try {
      run.db.transaction(() -> run.db.command("sql", sql.toString()).close());
      assertThat(refused).as(run.why() + "\nthe update of " + r + " should have been refused: " + describe(change)).isFalse();
      for (final Map.Entry<String, Object> e : change.entrySet())
        apply(stored, e.getKey(), e.getValue());
    } catch (final SecurityException e) {
      assertThat(refused).as(run.why() + "\nthe update of " + r + " should not have been refused: " + describe(change)).isTrue();
    }
  }

  private static void apiUpdate(final Run run) {
    final RID r = pick(run, run.visibleRids());
    if (r == null)
      return;
    final Map<String, Object> first = randomChange(run.rnd, 2);
    final Map<String, Object> second = run.rnd.nextInt(3) == 0 ? randomChange(run.rnd, 2) : Map.of();
    final boolean rollback = run.rnd.nextInt(4) == 0;
    final Map<String, Object> stored = run.data.get(r);
    boolean refused = false;
    for (final Map.Entry<String, Object> e : first.entrySet())
      refused |= run.refuses(stored, e.getKey(), e.getValue());
    // what is assigned after the save is judged by the commit, and a rolled back transaction never commits. A property the record's
    // mask hides is refused by the setter itself, at once, whatever becomes of the transaction
    for (final Map.Entry<String, Object> e : second.entrySet())
      refused |= rollback ? run.model.hides(stored, e.getKey()) : run.refuses(stored, e.getKey(), e.getValue());
    run.trace.add((refused ? "expect refused " : "expect ok ") + "api update " + r + " " + first + " then after the save " + second
        + (rollback ? " then rollback" : ""));

    boolean wasRefused = false;
    run.db.begin();
    try {
      final MutableDocument d = run.db.lookupByRID(r, true).asVertex().modify();
      assign(d, first);
      d.save();
      assign(d, second);
      if (rollback)
        run.db.rollback();
      else
        run.db.commit();
    } catch (final SecurityException e) {
      wasRefused = true;
    } finally {
      if (run.db.isTransactionActive())
        run.db.rollback();
    }
    assertThat(wasRefused).as(run.why() + "\napi update of " + r + " " + first + " then " + second).isEqualTo(refused);
    if (!wasRefused && !rollback) {
      for (final Map.Entry<String, Object> e : first.entrySet())
        apply(stored, e.getKey(), e.getValue());
      for (final Map.Entry<String, Object> e : second.entrySet())
        apply(stored, e.getKey(), e.getValue());
    }
  }

  private static void assign(final MutableDocument d, final Map<String, Object> change) {
    for (final Map.Entry<String, Object> e : change.entrySet())
      if (e.getValue() == null)
        d.remove(e.getKey());
      else
        d.set(e.getKey(), e.getValue());
  }

  private static void massUpdate(final Run run) {
    final int value = run.rnd.nextInt(4);
    boolean refused = false;
    final List<RID> visible = run.visibleRids();
    for (final RID r : visible)
      refused |= run.refuses(run.data.get(r), "k", value);
    run.trace.add((refused ? "expect refused " : "expect ok ") + "UPDATE F SET k = " + value + " over " + visible.size() + " visible");
    try {
      run.db.transaction(() -> run.db.command("sql", "UPDATE F SET k = " + value).close());
      assertThat(refused).as(run.why() + "\nthe mass update should have been refused").isFalse();
      for (final RID r : visible)
        run.data.get(r).put("k", value);
    } catch (final SecurityException e) {
      assertThat(refused).as(run.why() + "\nthe mass update should not have been refused").isTrue();
    }
  }

  private static void insert(final Run run) {
    final Map<String, Object> rec = randomRecord(run.rnd);
    final boolean rollback = run.rnd.nextInt(4) == 0;
    boolean refused = false;
    for (final String p : rec.keySet())
      refused |= run.model.hides(rec, p) || run.model.updateDenies.contains(p);
    run.trace.add((refused ? "expect refused " : "expect ok ") + "insert " + rec + (rollback ? " then rollback" : ""));

    RID created = null;
    boolean wasRefused = false;
    run.db.begin();
    try {
      final MutableVertex v = run.db.newVertex("F");
      for (final Map.Entry<String, Object> e : rec.entrySet())
        v.set(e.getKey(), e.getValue());
      v.save();
      created = v.getIdentity();
      if (rollback)
        run.db.rollback();
      else
        run.db.commit();
    } catch (final SecurityException e) {
      wasRefused = true;
    } finally {
      if (run.db.isTransactionActive())
        run.db.rollback();
    }
    assertThat(wasRefused).as(run.why() + "\ninsert " + rec).isEqualTo(refused);
    if (!wasRefused && !rollback)
      run.data.put(created, rec);
  }

  private static void delete(final Run run) {
    final RID r = pick(run, run.visibleRids());
    if (r == null)
      return;
    final boolean rollback = run.rnd.nextInt(4) == 0;
    run.trace.add("expect ok delete " + r + (rollback ? " then rollback" : ""));
    run.db.begin();
    try {
      run.db.lookupByRID(r, true).asVertex().delete();
      if (rollback)
        run.db.rollback();
      else
        run.db.commit();
    } finally {
      if (run.db.isTransactionActive())
        run.db.rollback();
    }
    if (!rollback) {
      run.data.remove(r);
      run.edges.removeIf(e -> e.out().equals(r) || e.in().equals(r));
    }
  }

  private static void connect(final Run run) {
    final List<RID> visible = run.visibleRids();
    final RID x = pick(run, visible), y = pick(run, visible);
    if (x == null)
      return;
    final boolean rollback = run.rnd.nextInt(4) == 0;
    run.trace.add("expect ok connect " + x + " -> " + y + (rollback ? " then rollback" : ""));
    run.db.begin();
    try {
      run.db.lookupByRID(x, true).asVertex().modify().newEdge("E", run.db.lookupByRID(y, true));
      if (rollback)
        run.db.rollback();
      else
        run.db.commit();
    } finally {
      if (run.db.isTransactionActive())
        run.db.rollback();
    }
    if (!rollback)
      run.edges.add(new ModelEdge(x, y));
  }

  private static void moveEdge(final Run run) {
    final List<ModelEdge> movable = new ArrayList<>();
    for (final ModelEdge e : run.edges)
      if (run.visible(e.out()) && run.visible(e.in()))
        movable.add(e);
    if (movable.isEmpty())
      return;
    final ModelEdge edge = movable.get(run.rnd.nextInt(movable.size()));
    final List<RID> all = new ArrayList<>(run.data.keySet());
    final RID target = all.get(run.rnd.nextInt(all.size()));
    final boolean expectRefused = !run.visible(target);
    final boolean rollback = run.rnd.nextInt(4) == 0;
    run.trace.add((expectRefused ? "expect refused " : "expect ok ") + "move edge " + edge.out() + " -> " + edge.in() + " to " + target
        + (rollback ? " then rollback" : ""));

    boolean wasRefused = false;
    run.db.begin();
    try {
      MutableEdge found = null;
      for (final Edge e : run.db.lookupByRID(edge.out(), true).asVertex().getEdges(Vertex.DIRECTION.OUT))
        if (e.getIn().equals(edge.in())) {
          found = e.modify();
          break;
        }
      assertThat(found).as(run.why() + "\nthe edge " + edge + " is not found").isNotNull();
      found.set("@in", target);
      if (rollback)
        run.db.rollback();
      else
        run.db.commit();
    } catch (final SecurityException | ArcadeDBException e) {
      wasRefused = true;
    } finally {
      if (run.db.isTransactionActive())
        run.db.rollback();
    }
    assertThat(wasRefused).as(run.why() + "\nmove of " + edge + " to " + target).isEqualTo(expectRefused);
    if (!wasRefused && !rollback && !target.equals(edge.in())) {
      run.edges.remove(edge);
      run.edges.add(new ModelEdge(edge.out(), target));
    }
  }

  private static void replacePolicy(final Run run) {
    run.model = FineGrainedFuzzTest.randomModel(run.rnd);
    for (final String p : FineGrainedFuzzTest.PROPS)
      if (run.rnd.nextInt(4) == 0)
        run.model.updateDenies.add(p);
    run.trace.add("replace the policy: " + run.model.privileges());
    run.bind();
  }

  private static void reopen(final Run run) {
    run.trace.add("reopen the database");
    PolicyTestUser.unbind(run.db);
    run.db.close();
    run.db = run.factory.open();
    run.bind();
  }

  // ---- the comparison with the model ------------------------------------------------------------------------------------------

  private static void apply(final Map<String, Object> rec, final String property, final Object value) {
    if (value == null)
      rec.remove(property);
    else
      rec.put(property, value);
  }

  private static String literal(final Object value) {
    return value instanceof String s ? "'" + s + "'" : String.valueOf(value);
  }

  private static void verify(final Run run, final String when) {
    try {
      verifyRestrictedView(run);
      verifyStoredState(run);
    } catch (final AssertionError e) {
      throw new AssertionError(when + ": " + e.getMessage() + "\n" + run.why(), e);
    }
  }

  private static void verifyRestrictedView(final Run run) {
    final Database db = run.db;
    final Set<RID> visible = new HashSet<>(run.visibleRids());

    final Set<RID> iterated = new HashSet<>();
    for (final Iterator<Record> it = db.iterateType("F", true); it.hasNext(); )
      iterated.add(it.next().getIdentity());
    assertThat(iterated).as("iterateType").isEqualTo(visible);
    final Set<RID> sql = new HashSet<>();
    try (final ResultSet rs = db.query("sql", "SELECT FROM F")) {
      while (rs.hasNext())
        sql.add(rs.next().getIdentity().get());
    }
    assertThat(sql).as("SELECT").isEqualTo(visible);
    assertThat(db.countType("F", true)).as("countType").isEqualTo(visible.size());

    final Map<RID, List<String>> expectedOut = new HashMap<>(), expectedIn = new HashMap<>();
    for (final ModelEdge e : run.edges)
      if (visible.contains(e.out()) && visible.contains(e.in())) {
        expectedOut.computeIfAbsent(e.out(), x -> new ArrayList<>()).add(e.in().toString());
        expectedIn.computeIfAbsent(e.in(), x -> new ArrayList<>()).add(e.out().toString());
      }

    for (final RID r : visible) {
      final Map<String, Object> stored = run.data.get(r);
      final Set<String> hidden = run.model.hidden(stored);
      final Document d = db.lookupByRID(r, true).asDocument();
      final Set<String> expectedNames = new TreeSet<>(stored.keySet());
      expectedNames.removeAll(hidden);
      assertThat(new TreeSet<>(d.getPropertyNames())).as("names of " + r).isEqualTo(expectedNames);
      for (final String p : FineGrainedFuzzTest.PROPS)
        assertThat(d.get(p)).as("value of " + p + " of " + r).isEqualTo(hidden.contains(p) ? null : stored.get(p));

      final Vertex v = d.asVertex();
      final List<String> out = new ArrayList<>(), in = new ArrayList<>();
      for (final Vertex x : v.getVertices(Vertex.DIRECTION.OUT))
        out.add(x.getIdentity().toString());
      for (final Vertex x : v.getVertices(Vertex.DIRECTION.IN))
        in.add(x.getIdentity().toString());
      Collections.sort(out);
      Collections.sort(in);
      final List<String> wantOut = new ArrayList<>(expectedOut.getOrDefault(r, List.of())), wantIn = new ArrayList<>(
          expectedIn.getOrDefault(r, List.of()));
      Collections.sort(wantOut);
      Collections.sort(wantIn);
      assertThat(out).as("out neighbours of " + r).isEqualTo(wantOut);
      assertThat(in).as("in neighbours of " + r).isEqualTo(wantIn);
      assertThat(v.countEdges(Vertex.DIRECTION.OUT)).as("countEdges out of " + r).isEqualTo(wantOut.size());
      assertThat(v.countEdges(Vertex.DIRECTION.IN)).as("countEdges in of " + r).isEqualTo(wantIn.size());
    }

    // weakly connected components over what the user sees: a hidden vertex or edge connects nothing
    final Map<Object, Set<RID>> components = new HashMap<>();
    try (final ResultSet rs = db.query("opencypher", "CALL algo.wcc() YIELD node, componentId RETURN node AS n, componentId AS g")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        components.computeIfAbsent(row.getProperty("g"), x -> new HashSet<>()).add(((Identifiable) row.getProperty("n")).getIdentity());
      }
    }
    assertThat(new HashSet<>(components.values())).as("weakly connected components").isEqualTo(modelComponents(run, visible));
  }

  private static Set<Set<RID>> modelComponents(final Run run, final Set<RID> visible) {
    final Map<RID, RID> parent = new HashMap<>();
    for (final RID r : visible)
      parent.put(r, r);
    for (final ModelEdge e : run.edges)
      if (visible.contains(e.out()) && visible.contains(e.in()))
        parent.put(find(parent, e.out()), find(parent, e.in()));
    final Map<RID, Set<RID>> groups = new HashMap<>();
    for (final RID r : visible)
      groups.computeIfAbsent(find(parent, r), x -> new HashSet<>()).add(r);
    return new HashSet<>(groups.values());
  }

  private static RID find(final Map<RID, RID> parent, final RID r) {
    RID root = r;
    while (!parent.get(root).equals(root))
      root = parent.get(root);
    return root;
  }

  /** What root stores, with every rule lifted: exactly the model, hidden properties and the records nobody may read included. */
  private static void verifyStoredState(final Run run) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(run.db.getDatabasePath());
    final SecurityDatabaseUser bound = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      final Database db = run.db;
      final Set<RID> stored = new HashSet<>();
      for (final Iterator<Record> it = db.iterateType("F", true); it.hasNext(); )
        stored.add(it.next().getIdentity());
      assertThat(stored).as("the records root stores").isEqualTo(run.data.keySet());

      final Map<RID, List<String>> expectedOut = new HashMap<>();
      for (final ModelEdge e : run.edges)
        expectedOut.computeIfAbsent(e.out(), x -> new ArrayList<>()).add(e.in().toString());
      for (final RID r : stored) {
        final Document d = db.lookupByRID(r, true).asDocument();
        final Map<String, Object> want = run.data.get(r);
        for (final String p : WRITABLE)
          assertThat(d.get(p)).as("stored " + p + " of " + r).isEqualTo(want.get(p));
        final List<String> out = new ArrayList<>();
        for (final Vertex x : d.asVertex().getVertices(Vertex.DIRECTION.OUT))
          out.add(x.getIdentity().toString());
        Collections.sort(out);
        final List<String> wantOut = new ArrayList<>(expectedOut.getOrDefault(r, List.of()));
        Collections.sort(wantOut);
        assertThat(out).as("stored out edges of " + r).isEqualTo(wantOut);
      }
      for (int key = 0; key < 4; key++) {
        int expected = 0;
        for (final Map<String, Object> rec : run.data.values())
          if (Integer.valueOf(key).equals(rec.get("k")))
            ++expected;
        int entries = 0;
        final IndexCursor cursor = db.getSchema().getIndexByName("F[k]").get(new Object[] { key });
        while (cursor.hasNext()) {
          cursor.next();
          ++entries;
        }
        assertThat(entries).as("index entries of k=" + key).isEqualTo(expected);
      }
    } finally {
      context.setCurrentUser(bound);
    }
  }
}
