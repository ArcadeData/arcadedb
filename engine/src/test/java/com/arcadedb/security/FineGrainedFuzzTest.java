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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Differential fuzz test of the fine-grained read and write rules: for random policies, records and graphs, every way of reading
 * the data (lookup, scan, iterator, SQL, index, count, traversal) must agree with a small reference model that evaluates the rules
 * straight from their definition, and writes by the restricted user must never change what it may not read. Seeds are fixed, so a
 * failure names the seed that reproduces it.
 */
class FineGrainedFuzzTest {
  private static final String   PATH  = "target/databases/FineGrainedFuzzTest";
  static final String[] PROPS = { "a", "b", "c", "s" };
  private static final String[] OPS   = { "=", "<>", "<", "<=", ">", ">=", "in", "notIn", "isNull", "isNotNull" };
  static final byte     MATCH = 1, NO_MATCH = 0, UNKNOWN = -1;

  // ---- the reference model ----------------------------------------------------------------------------------------------

  record Cond(String property, String op, Object value) {
    byte eval(final Map<String, Object> rec) {
      final Object actual = rec.get(property);
      if (op.equals("isNull"))
        return actual == null ? MATCH : NO_MATCH;
      if (op.equals("isNotNull"))
        return actual != null ? MATCH : NO_MATCH;
      if (actual == null)
        return UNKNOWN;
      if (op.equals("in") || op.equals("notIn")) {
        final List<?> list = (List<?>) value;
        boolean comparable = false;
        for (final Object o : list)
          if (same(actual, o)) {
            comparable = true;
            if (actual.equals(o))
              return op.equals("in") ? MATCH : NO_MATCH;
          }
        if (!comparable)
          return UNKNOWN;
        return op.equals("in") ? NO_MATCH : MATCH;
      }
      if (!same(actual, value))
        return UNKNOWN;
      final int cmp = actual instanceof Comparable<?> ? compare(actual, value) : 0;
      return switch (op) {
        case "=" -> actual.equals(value) ? MATCH : NO_MATCH;
        case "<>" -> actual.equals(value) ? NO_MATCH : MATCH;
        case "<" -> cmp < 0 ? MATCH : NO_MATCH;
        case "<=" -> cmp <= 0 ? MATCH : NO_MATCH;
        case ">" -> cmp > 0 ? MATCH : NO_MATCH;
        default -> cmp >= 0 ? MATCH : NO_MATCH;
      };
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static int compare(final Object a, final Object b) {
      return ((Comparable) a).compareTo(b);
    }

    private static boolean same(final Object a, final Object b) {
      return a.getClass().equals(b.getClass());
    }

    JSONObject json() {
      final JSONObject o = new JSONObject().put("property", property).put("operator", op);
      if (value instanceof List<?> list) {
        final JSONArray array = new JSONArray();
        for (final Object e : list)
          array.put(e);
        o.put("value", array);
      } else if (value != null)
        o.put("value", value);
      return o;
    }
  }

  record PropRule(boolean deny, List<String> names, Cond where) {
  }

  static final class Model {
    boolean readByAccess;
    final List<Cond> readGrants = new ArrayList<>();
    final List<Cond> readDenies = new ArrayList<>();
    final List<PropRule> propRules = new ArrayList<>();
    // the properties under deny updateProperty: written only with the value they hold
    final Set<String> updateDenies = new TreeSet<>();

    Model copy() {
      final Model m = new Model();
      m.readByAccess = readByAccess;
      m.readGrants.addAll(readGrants);
      m.readDenies.addAll(readDenies);
      m.propRules.addAll(propRules);
      m.updateDenies.addAll(updateDenies);
      return m;
    }

    boolean readable(final Map<String, Object> rec) {
      boolean granted = readByAccess;
      for (final Cond g : readGrants)
        granted |= g.eval(rec) == MATCH;
      if (!granted)
        return false;
      for (final Cond d : readDenies)
        if (d.eval(rec) != NO_MATCH)
          return false;
      return true;
    }

    /** Whether the rules hide {@code property} on {@code rec}, whether or not the record holds it. */
    boolean hides(final Map<String, Object> rec, final String property) {
      boolean whitelist = false;
      for (final PropRule r : propRules)
        whitelist |= !r.deny;
      boolean visible = !whitelist;
      for (final PropRule r : propRules)
        if (!r.deny && r.names.contains(property) && (r.where == null || r.where.eval(rec) == MATCH))
          visible = true;
      for (final PropRule r : propRules)
        if (r.deny && r.names.contains(property) && (r.where == null || r.where.eval(rec) != NO_MATCH))
          visible = false;
      return !visible;
    }

    Set<String> hidden(final Map<String, Object> rec) {
      final Set<String> hidden = new TreeSet<>();
      boolean whitelist = false;
      for (final PropRule r : propRules)
        whitelist |= !r.deny;
      for (final String p : rec.keySet()) {
        boolean visible = !whitelist;
        for (final PropRule r : propRules)
          if (!r.deny && r.names.contains(p) && (r.where == null || r.where.eval(rec) == MATCH))
            visible = true;
        for (final PropRule r : propRules)
          if (r.deny && r.names.contains(p) && (r.where == null || r.where.eval(rec) != NO_MATCH))
            visible = false;
        if (!visible)
          hidden.add(p);
      }
      return hidden;
    }

    List<String> privileges() {
      final List<String> list = new ArrayList<>();
      for (final Cond g : readGrants)
        list.add(new JSONObject().put("effect", "grant").put("action", "readRecord").put("where", g.json()).toString());
      for (final Cond d : readDenies)
        list.add(new JSONObject().put("effect", "deny").put("action", "readRecord").put("where", d.json()).toString());
      for (final PropRule r : propRules) {
        final JSONObject o = new JSONObject().put("effect", r.deny ? "deny" : "grant").put("action", "readProperty")
            .put("properties", new JSONArray(r.names));
        if (r.where != null)
          o.put("where", r.where.json());
        list.add(o.toString());
      }
      if (!updateDenies.isEmpty())
        list.add(new JSONObject().put("effect", "deny").put("action", "updateProperty").put("properties", new JSONArray(new ArrayList<>(updateDenies)))
            .toString());
      return list;
    }
  }

  static Cond randomCond(final Random rnd) {
    final String property = PROPS[rnd.nextInt(PROPS.length)];
    final String op = OPS[rnd.nextInt(OPS.length)];
    // a: INTEGER, b: STRING, c: BOOLEAN, s: STRING. Boolean has no ordering the rules rely on
    final boolean ordered = !property.equals("c");
    String chosen = op;
    if (!ordered && (op.equals("<") || op.equals("<=") || op.equals(">") || op.equals(">=")))
      chosen = "=";
    final boolean mismatch = rnd.nextInt(6) == 0;
    Object value = null;
    if (chosen.equals("in") || chosen.equals("notIn")) {
      final List<Object> list = new ArrayList<>();
      for (int i = 0; i < 1 + rnd.nextInt(3); i++)
        list.add(randomValue(rnd, property, mismatch));
      value = list;
    } else if (!chosen.equals("isNull") && !chosen.equals("isNotNull"))
      value = randomValue(rnd, property, mismatch);
    return new Cond(property, chosen, value);
  }

  static Object randomValue(final Random rnd, final String property, final boolean mismatch) {
    final int kind = switch (property) {
      case "a" -> 0;
      case "c" -> 2;
      default -> 1;
    };
    final int use = mismatch ? (kind + 1) % 3 : kind;
    return switch (use) {
      case 0 -> rnd.nextInt(6);
      case 1 -> String.valueOf((char) ('x' + rnd.nextInt(3)));
      default -> rnd.nextBoolean();
    };
  }

  static Model randomModel(final Random rnd) {
    final Model m = new Model();
    m.readByAccess = rnd.nextBoolean();
    for (int i = 0; i < rnd.nextInt(3); i++)
      m.readDenies.add(randomCond(rnd));
    for (int i = 0; i < rnd.nextInt(3); i++)
      m.readGrants.add(randomCond(rnd));
    if (!m.readByAccess && m.readGrants.isEmpty())
      m.readGrants.add(randomCond(rnd));
    for (int i = 0; i < rnd.nextInt(4); i++) {
      final List<String> names = new ArrayList<>();
      for (final String p : PROPS)
        if (rnd.nextInt(3) == 0)
          names.add(p);
      if (names.isEmpty())
        names.add(PROPS[rnd.nextInt(PROPS.length)]);
      m.propRules.add(new PropRule(rnd.nextInt(3) != 0, names, rnd.nextInt(3) == 0 ? randomCond(rnd) : null));
    }
    // the indexed property no rule hides: in whitelist mode it has to be granted, or the index over it is refused by design
    for (final PropRule r : new ArrayList<>(m.propRules))
      if (!r.deny) {
        m.propRules.add(new PropRule(false, List.of("k"), null));
        break;
      }
    return m;
  }

  // ---- the test -----------------------------------------------------------------------------------------------------------

  /** The seed the run starts from, {@code -Dfgac.fuzz.seed=N} to replay a failure (every assertion message names its seed). */
  private static final long FIRST_SEED = Long.getLong("fgac.fuzz.seed", 1L);

  @Test
  void smokeSeedsAgreeWithTheReferenceModel() {
    for (long seed = FIRST_SEED; seed < FIRST_SEED + 20; seed++)
      runSeed(seed);
  }

  @Test
  @Tag("slow")
  void manySeedsAgreeWithTheReferenceModel() {
    for (long seed = FIRST_SEED; seed < FIRST_SEED + 250; seed++)
      runSeed(seed);
  }

  private void runSeed(final long seed) {
    final Random rnd = new Random(seed);
    final String ctx = "seed " + seed;
    final DatabaseFactory factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    final Database db = factory.create();
    try {
      final VertexType f = db.getSchema().createVertexType("F");
      f.createProperty("a", Type.INTEGER);
      f.createProperty("b", Type.STRING);
      f.createProperty("c", Type.BOOLEAN);
      f.createProperty("s", Type.STRING);
      f.createProperty("k", Type.INTEGER);
      db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "F", "k");
      db.getSchema().createEdgeType("E");
      db.getSchema().buildEdgeType().withName("L").withLightweight(true).create();

      final int n = 25;
      final List<RID> rids = new ArrayList<>();
      final Map<RID, Map<String, Object>> data = new LinkedHashMap<>();
      db.transaction(() -> {
        final List<MutableVertex> vs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
          final MutableVertex v = db.newVertex("F");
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
          for (final Map.Entry<String, Object> e : rec.entrySet())
            v.set(e.getKey(), e.getValue());
          v.save();
          vs.add(v);
          rids.add(v.getIdentity());
          data.put(v.getIdentity(), rec);
        }
      });
      final Map<RID, Set<RID>> out = new LinkedHashMap<>(), in = new LinkedHashMap<>();
      final Set<String> edges = new HashSet<>();
      db.transaction(() -> {
        for (final RID r : rids) {
          out.put(r, new HashSet<>());
          in.put(r, new HashSet<>());
        }
        for (int i = 0; i < 60; i++) {
          final RID x = rids.get(rnd.nextInt(n)), y = rids.get(rnd.nextInt(n));
          if (x.equals(y) || !edges.add(x + ">" + y))
            continue;
          final String type = rnd.nextInt(4) == 0 ? "L" : "E";
          db.lookupByRID(x, true).asVertex().modify().newEdge(type, db.lookupByRID(y, true));
          out.get(x).add(y);
          in.get(y).add(x);
        }
      });

      final Model model = randomModel(rnd);
      final String[] accessNames = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
      final String[] access = model.readByAccess ? accessNames : new String[] { "createRecord", "updateRecord", "deleteRecord" };
      PolicyTestUser.forDatabase(db).type("F", access, model.privileges().toArray(new String[0])).bind();
      final String why = ctx + " privileges=" + model.privileges();

      final Set<RID> visible = new HashSet<>();
      for (final RID r : rids)
        if (model.readable(data.get(r)))
          visible.add(r);

      // lookups
      for (final RID r : rids)
        for (final boolean load : new boolean[] { false, true })
          if (visible.contains(r))
            assertThat(db.lookupByRID(r, load)).as(why).isNotNull();
          else
            assertThatThrownBy(() -> db.lookupByRID(r, load)).as(why + " " + r).isInstanceOf(RecordNotFoundException.class);

      // scans, iterators, SQL, counts
      db.begin();
      final Set<RID> iterated = new HashSet<>();
      for (final Iterator<Record> it = db.iterateType("F", true); it.hasNext(); )
        iterated.add(it.next().getIdentity());
      assertThat(iterated).as(why + " iterateType").isEqualTo(visible);
      final Set<RID> scanned = new HashSet<>();
      db.scanType("F", true, r -> scanned.add(r.getIdentity()) || true);
      assertThat(scanned).as(why + " scanType").isEqualTo(visible);
      final Set<RID> sql = new HashSet<>();
      try (final ResultSet rs = db.query("sql", "SELECT FROM F")) {
        while (rs.hasNext())
          sql.add(rs.next().getIdentity().get());
      }
      assertThat(sql).as(why + " SELECT").isEqualTo(visible);
      assertThat(db.countType("F", true)).as(why + " countType").isEqualTo(visible.size());
      try (final ResultSet rs = db.query("sql", "SELECT count(*) AS c FROM F")) {
        assertThat(((Number) rs.next().getProperty("c")).intValue()).as(why + " count(*)").isEqualTo(visible.size());
      }
      try (final ResultSet rs = db.query("opencypher", "MATCH (n:F) RETURN count(n) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).intValue()).as(why + " cypher count").isEqualTo(visible.size());
      }
      // an index on a property no rule mentions: every key answers with the visible records of the key
      for (int key = 0; key < 4; key++) {
        final int k = key;
        final Set<RID> expected = new HashSet<>();
        for (final RID r : visible)
          if (data.get(r).get("k").equals(k))
            expected.add(r);
        final Set<RID> got = new HashSet<>();
        try (final ResultSet rs = db.query("sql", "SELECT FROM F WHERE k = " + k)) {
          while (rs.hasNext())
            got.add(rs.next().getIdentity().get());
        }
        assertThat(got).as(why + " index k=" + k).isEqualTo(expected);
        try (final ResultSet rs = db.query("sql", "SELECT count(*) AS c FROM F WHERE k = " + k)) {
          assertThat(((Number) rs.next().getProperty("c")).intValue()).as(why + " index count k=" + k).isEqualTo(expected.size());
        }
      }

      // properties of the visible records, through every accessor
      for (final RID r : visible) {
        final Map<String, Object> stored = data.get(r);
        final Set<String> hidden = model.hidden(stored);
        final Document d = db.lookupByRID(r, true).asDocument();
        final Set<String> expectedNames = new TreeSet<>(stored.keySet());
        expectedNames.removeAll(hidden);
        assertThat(new TreeSet<>(d.getPropertyNames())).as(why + " names " + r).isEqualTo(expectedNames);
        assertThat(new TreeSet<>(d.toMap(false).keySet())).as(why + " toMap " + r).isEqualTo(expectedNames);
        assertThat(new TreeSet<>(d.propertiesAsMap().keySet())).as(why + " propertiesAsMap " + r).isEqualTo(expectedNames);
        assertThat(new TreeSet<>(d.toJSON(false).keySet())).as(why + " toJSON " + r).isEqualTo(expectedNames);
        for (final String p : PROPS) {
          if (hidden.contains(p) || !stored.containsKey(p)) {
            assertThat(d.get(p)).as(why + " get " + p + " " + r).isNull();
            assertThat(d.has(p)).as(why + " has " + p + " " + r).isFalse();
          } else
            assertThat(d.get(p)).as(why + " get " + p + " " + r).isEqualTo(stored.get(p));
        }
      }

      // traversals: an edge is readable when both endpoints are
      for (final RID r : visible) {
        final Vertex v = db.lookupByRID(r, true).asVertex();
        final Set<RID> expOut = new HashSet<>(), expIn = new HashSet<>();
        for (final RID o : out.get(r))
          if (visible.contains(o))
            expOut.add(o);
        for (final RID o : in.get(r))
          if (visible.contains(o))
            expIn.add(o);
        final Set<RID> gotOut = new HashSet<>(), gotIn = new HashSet<>(), edgeOut = new HashSet<>();
        for (final Vertex x : v.getVertices(Vertex.DIRECTION.OUT))
          gotOut.add(x.getIdentity());
        for (final Vertex x : v.getVertices(Vertex.DIRECTION.IN))
          gotIn.add(x.getIdentity());
        for (final Edge e : v.getEdges(Vertex.DIRECTION.OUT))
          edgeOut.add(e.getIn());
        assertThat(gotOut).as(why + " out " + r).isEqualTo(expOut);
        assertThat(gotIn).as(why + " in " + r).isEqualTo(expIn);
        assertThat(edgeOut).as(why + " outE " + r).isEqualTo(expOut);
        assertThat(v.countEdges(Vertex.DIRECTION.OUT)).as(why + " countEdges out " + r).isEqualTo(expOut.size());
        assertThat(v.countEdges(Vertex.DIRECTION.IN)).as(why + " countEdges in " + r).isEqualTo(expIn.size());
      }
      db.rollback();

      // writes: the visible properties update, the hidden ones can neither change nor be lost, the index follows
      int updated = 0;
      for (final RID r : visible) {
        final Map<String, Object> stored = data.get(r);
        final Set<String> hidden = model.hidden(stored);
        final int newKey = rnd.nextInt(4);
        try {
          db.transaction(() -> db.command("sql", "UPDATE " + r + " SET k = " + newKey).close());
        } catch (final RuntimeException e) {
          throw new AssertionError(why + " update of visible " + r + " " + stored, e);
        }
        stored.put("k", newKey);
        ++updated;
        if (!hidden.isEmpty()) {
          final String victim = hidden.iterator().next();
          assertThatThrownBy(() -> db.transaction(() -> db.command("sql", "UPDATE " + r + " SET " + victim + " = null").close()))
              .as(why + " set hidden " + victim + " of " + r).isInstanceOf(SecurityException.class);
          assertThatThrownBy(() -> db.transaction(() -> db.command("sql", "UPDATE " + r + " REMOVE " + victim).close()))
              .as(why + " remove hidden " + victim + " of " + r).isInstanceOf(SecurityException.class);
        }
      }
      PolicyTestUser.unbind(db);
      for (final RID r : rids) {
        final Document d = db.lookupByRID(r, true).asDocument();
        final Map<String, Object> stored = data.get(r);
        for (final String p : new String[] { "a", "b", "c", "s", "k" })
          assertThat(d.get(p)).as(ctx + " stored " + p + " of " + r).isEqualTo(stored.get(p));
      }
      for (int key = 0; key < 4; key++) {
        int expected = 0;
        for (final Map<String, Object> rec : data.values())
          if (rec.get("k").equals(key))
            ++expected;
        final IndexCursor cursor = db.getSchema().getIndexByName("F[k]").get(new Object[] { key });
        int entries = 0;
        while (cursor.hasNext()) {
          cursor.next();
          ++entries;
        }
        assertThat(entries).as(ctx + " index entries k=" + key + " after " + updated + " updates").isEqualTo(expected);
      }
    } finally {
      PolicyTestUser.unbind(db);
      if (db.isTransactionActive())
        db.rollback();
      db.drop();
      factory.close();
    }
  }
}
