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
package com.arcadedb.schema;

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A record keeps the type instance it was loaded or created with, and a schema load, which is how a follower gets the changes of its leader,
 * replaces that instance (issue #16329). A save has to obey the schema as it is then, whatever the record is older than.
 * <p>
 * Every case runs three times: with the change made by a statement on the same database, which changes the type in place and is what the
 * node that runs the DDL answers, and with the change brought by an incremental and by a full schema load. The three must agree.
 */
class StaleRecordAfterSchemaLoadTest {
  private static final String LEADER_PATH  = "target/databases/StaleRecordAfterSchemaLoad-leader";
  private static final String REPLICA_PATH = "target/databases/StaleRecordAfterSchemaLoad-replica";

  private enum Change {IN_PLACE, INCREMENTAL_LOAD, FULL_LOAD}

  private final ExecutorService  applyThread = Executors.newSingleThreadExecutor();
  private       DatabaseInternal leader;
  private       DatabaseInternal replica;

  @BeforeEach
  void createLeader() {
    FileUtils.deleteRecursively(new File(LEADER_PATH));
    FileUtils.deleteRecursively(new File(REPLICA_PATH));
    leader = (DatabaseInternal) new DatabaseFactory(LEADER_PATH).create();
    onLeader("CREATE DOCUMENT TYPE Base", "CREATE DOCUMENT TYPE Emb", "CREATE PROPERTY Emb.x INTEGER", "CREATE DOCUMENT TYPE Other",
        "CREATE DOCUMENT TYPE Log", "CREATE DOCUMENT TYPE T", "CREATE PROPERTY T.id INTEGER", "CREATE PROPERTY T.n INTEGER",
        "CREATE PROPERTY T.s STRING", "CREATE PROPERTY T.e EMBEDDED", "CREATE PROPERTY T.l LIST", "CREATE PROPERTY T.k LINK",
        "CREATE PROPERTY T.m MAP", "CREATE VERTEX TYPE V", "CREATE PROPERTY V.n INTEGER", "CREATE EDGE TYPE L",
        "CREATE PROPERTY L.n INTEGER");
  }

  @AfterEach
  void dropBoth() throws Exception {
    applyThread.shutdown();
    assertThat(applyThread.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
    if (replica != null) {
      if (replica.isTransactionActive())
        replica.rollback();
      replica.drop();
    }
    leader.drop();
  }

  /** One constraint: what is declared before the record is loaded, what changes, the write, and whether it is refused after the change. */
  private record Constraint(String name, String before, String change, Consumer<MutableDocument> write, boolean refused) {
    @Override
    public String toString() {
      return name;
    }
  }

  private static final List<Constraint> CONSTRAINTS = List.of(
      // added
      new Constraint("MAX added", null, "ALTER PROPERTY T.n MAX 10", d -> d.set("n", 11), true),
      new Constraint("MIN added", null, "ALTER PROPERTY T.n MIN 1", d -> d.set("n", 0), true),
      new Constraint("MANDATORY added", null, "ALTER PROPERTY T.n MANDATORY true", d -> d.remove("n"), true),
      new Constraint("NOTNULL added", null, "ALTER PROPERTY T.n NOTNULL true", d -> d.set("n", null), true),
      new Constraint("READONLY added", null, "ALTER PROPERTY T.n READONLY true", d -> d.set("n", 6), true),
      new Constraint("REGEXP added", null, "ALTER PROPERTY T.s REGEXP 'a+'", d -> d.set("s", "b"), true),
      new Constraint("LIST OF added", null, "DROP PROPERTY T.l; CREATE PROPERTY T.l LIST OF INTEGER", d -> d.set("l", new ArrayList<>(List.of("x"))), true),
      new Constraint("MAP OF added", null, "DROP PROPERTY T.m; CREATE PROPERTY T.m MAP OF Emb", d -> d.newEmbeddedDocument("Other", "m", "key"), true),
      new Constraint("EMBEDDED OF added", null, "DROP PROPERTY T.e; CREATE PROPERTY T.e EMBEDDED OF Emb", d -> d.newEmbeddedDocument("Other", "e"), true),
      new Constraint("LINK OF added", null, "DROP PROPERTY T.k; CREATE PROPERTY T.k LINK OF Emb", d -> d.set("k", d.getIdentity()), true),
      new Constraint("property declared with a constraint", null, "CREATE PROPERTY T.z INTEGER (max 10)", d -> d.set("z", 11), true),
      new Constraint("property declared as a type", null, "CREATE PROPERTY T.z EMBEDDED", d -> d.set("z", 5), true),
      // still satisfied
      new Constraint("MAX added and met", null, "ALTER PROPERTY T.n MAX 10", d -> d.set("n", 9), false),
      // changed
      new Constraint("MAX lowered", "ALTER PROPERTY T.n MAX 100", "ALTER PROPERTY T.n MAX 10", d -> d.set("n", 11), true),
      new Constraint("MAX raised", "ALTER PROPERTY T.n MAX 10", "ALTER PROPERTY T.n MAX 100", d -> d.set("n", 11), false),
      new Constraint("MIN raised", "ALTER PROPERTY T.n MIN 1", "ALTER PROPERTY T.n MIN 3", d -> d.set("n", 2), true),
      new Constraint("MIN lowered", "ALTER PROPERTY T.n MIN 3", "ALTER PROPERTY T.n MIN 1", d -> d.set("n", 2), false),
      new Constraint("REGEXP changed", "ALTER PROPERTY T.s REGEXP 'a+'", "ALTER PROPERTY T.s REGEXP '[ab]+'", d -> d.set("s", "b"), false),
      // removed
      new Constraint("MANDATORY removed", "ALTER PROPERTY T.n MANDATORY true", "ALTER PROPERTY T.n MANDATORY false", d -> d.remove("n"), false),
      new Constraint("NOTNULL removed", "ALTER PROPERTY T.n NOTNULL true", "ALTER PROPERTY T.n NOTNULL false", d -> d.set("n", null), false),
      new Constraint("READONLY removed", "ALTER PROPERTY T.n READONLY true", "ALTER PROPERTY T.n READONLY false", d -> d.set("n", 6), false),
      new Constraint("property with MAX dropped", "ALTER PROPERTY T.n MAX 10", "DROP PROPERTY T.n", d -> d.set("n", 11), false),
      new Constraint("property with REGEXP dropped", "ALTER PROPERTY T.s REGEXP 'a+'", "DROP PROPERTY T.s", d -> d.set("s", "b"), false),
      // through the hierarchy
      new Constraint("super type with a constraint added", "CREATE PROPERTY Base.b INTEGER (max 10)", "ALTER TYPE T SUPERTYPE +Base",
          d -> d.set("b", 11), true),
      new Constraint("constraint of the super type added", "ALTER TYPE T SUPERTYPE +Base", "CREATE PROPERTY Base.b INTEGER (max 10)",
          d -> d.set("b", 11), true),
      new Constraint("super type removed", "CREATE PROPERTY Base.b INTEGER (max 10); ALTER TYPE T SUPERTYPE +Base",
          "ALTER TYPE T SUPERTYPE -Base", d -> d.set("b", 11), false));

  static Stream<Arguments> constraints() {
    return CONSTRAINTS.stream().flatMap(c -> Stream.of(Change.values()).map(how -> Arguments.of(c, how)));
  }

  /** The case of the issue: the record is of an earlier transaction, and is changed after the constraint arrived. */
  @ParameterizedTest
  @MethodSource("constraints")
  void aLaterTransactionIsHeldToTheConstraint(final Constraint constraint, final Change how) throws Exception {
    final Document loaded = startWith(constraint);
    change(how, constraint.change.split("; "));
    assertSaved(constraint, () -> replica.transaction(() -> {
      final MutableDocument document = loaded.modify();
      constraint.write.accept(document);
      document.save();
    }, false, 1));
  }

  /** The values are assigned before the constraint arrives, so only the save can see it. */
  @ParameterizedTest
  @MethodSource("constraints")
  void aSaveOfValuesAssignedBeforeIsHeldToTheConstraint(final Constraint constraint, final Change how) throws Exception {
    final MutableDocument document = startWith(constraint).modify();
    constraint.write.accept(document);
    change(how, constraint.change.split("; "));
    assertSaved(constraint, () -> replica.transaction(document::save, false, 1));
  }

  /** The transaction was open when the constraint arrived, and had read the record only: the save answers, not the commit. */
  @ParameterizedTest
  @MethodSource("constraints")
  void anOpenTransactionIsHeldToTheConstraint(final Constraint constraint, final Change how) throws Exception {
    startWith(constraint);
    replica.begin();
    final Document loaded = load();
    change(how, constraint.change.split("; "));
    assertSaved(constraint, () -> {
      final MutableDocument document = loaded.modify();
      constraint.write.accept(document);
      document.save();
      replica.commit();
    });
  }

  /** A record never saved, built before the constraint arrived. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aNewRecordBuiltBeforeIsHeldToTheConstraints(final Change how) throws Exception {
    startReplica();
    final MutableDocument tooHigh = replica.newDocument("T").set("id", 2).set("n", 11);
    final MutableDocument incomplete = replica.newDocument("T").set("id", 3).set("n", 1);
    final MutableDocument complete = replica.newDocument("T").set("id", 4).set("n", 1).set("s", "x");
    change(how, "ALTER PROPERTY T.n MAX 10", "ALTER PROPERTY T.s MANDATORY true");

    assertThat(catchThrowable(() -> replica.transaction(tooHigh::save, false, 1))).isInstanceOf(ValidationException.class);
    assertThat(catchThrowable(() -> replica.transaction(incomplete::save, false, 1))).isInstanceOf(ValidationException.class);
    replica.transaction(complete::save, false, 1);
    assertThat(ids()).containsExactlyInAnyOrder(1, 4);
  }

  /** The type object was taken before the change, and its records are created after it. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aRecordOfATypeObjectTakenBeforeIsHeldToTheConstraints(final Change how) throws Exception {
    startReplica();
    final DocumentType type = replica.getSchema().getType("T");
    final DocumentType vertexType = replica.getSchema().getType("V");
    change(how, "ALTER PROPERTY T.n MAX 10", "ALTER PROPERTY V.n MAX 10", "ALTER TYPE T NAME T2", "ALTER TYPE V NAME V2");

    assertThat(catchThrowable(() -> replica.transaction(() -> type.newRecord().set("n", 11).save(), false, 1)))
        .isInstanceOf(ValidationException.class);
    assertThat(catchThrowable(() -> replica.transaction(() -> vertexType.newRecord().set("n", 11).save(), false, 1)))
        .isInstanceOf(ValidationException.class);
    replica.transaction(() -> type.newRecord().set("n", 9).save(), false, 1);
    replica.transaction(() -> vertexType.newRecord().set("n", 9).save(), false, 1);
    assertThat(count("T2")).isEqualTo(2);
    assertThat(count("V2")).isEqualTo(1);
  }

  /** A value assigned after a property was declared, or declared with another type, is converted to it. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aValueIsConvertedToTheDeclaredType(final Change how) throws Exception {
    onLeader("CREATE PROPERTY T.w INTEGER");
    startReplica();
    final Document loaded = load();
    final MutableDocument created = replica.newDocument("T").set("id", 2);
    change(how, "CREATE PROPERTY T.z INTEGER", "DROP PROPERTY T.w", "CREATE PROPERTY T.w STRING");
    replica.transaction(() -> loaded.modify().set("z", "7").set("w", 8).save(), false, 1);
    replica.transaction(() -> created.set("z", "7").set("w", 8).save(), false, 1);

    for (int id = 1; id <= 2; id++)
      try (final ResultSet rs = replica.query("sql", "SELECT FROM T WHERE id = " + id)) {
        final Document stored = rs.next().getElement().orElseThrow();
        assertThat(stored.get("z")).isEqualTo(7);
        assertThat(stored.get("w")).isEqualTo("8");
      }
  }

  /** The defaults are the ones the type has when the record is created, for a record and for an embedded document. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aNewRecordTakesTheDefaultsOfNow(final Change how) throws Exception {
    startReplica();
    onLeader("ALTER PROPERTY T.n DEFAULT 1");
    change(Change.INCREMENTAL_LOAD);
    final MutableDocument created = replica.newDocument("T").set("id", 2);
    created.newEmbeddedDocument("Emb", "e");
    created.set("l", new ArrayList<>());
    created.newEmbeddedDocument("Emb", "l");
    change(how, "ALTER PROPERTY T.n DEFAULT 5", "ALTER PROPERTY T.s DEFAULT 'x'", "ALTER PROPERTY Emb.x DEFAULT 7");
    replica.transaction(created::save, false, 1);

    try (final ResultSet rs = replica.query("sql", "SELECT FROM T WHERE id = 2")) {
      final Document stored = rs.next().getElement().orElseThrow();
      assertThat(stored.getInteger("n")).isEqualTo(5);
      assertThat(stored.getString("s")).isEqualTo("x");
      assertThat(stored.getEmbedded("e").getInteger("x")).isEqualTo(7);
      assertThat(((EmbeddedDocument) stored.getList("l").getFirst()).getInteger("x")).isEqualTo(7);
    }
  }

  /** An embedded document has a type of its own, that no bucket leads to. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void anEmbeddedDocumentIsHeldToTheConstraintsOfItsType(final Change how) throws Exception {
    startReplica();
    replica.transaction(() -> {
      final MutableDocument owner = replica.newDocument("T").set("id", 2);
      owner.newEmbeddedDocument("Emb", "e").set("x", 1);
      owner.set("l", new ArrayList<>());
      owner.newEmbeddedDocument("Emb", "l").set("x", 1);
      owner.save();
    });
    final MutableDocument inProperty = load(2).modify();
    final MutableEmbeddedDocument property = (MutableEmbeddedDocument) inProperty.getEmbedded("e").modify();
    final MutableDocument inList = load(2).modify();
    final MutableEmbeddedDocument element = (MutableEmbeddedDocument) ((EmbeddedDocument) inList.getList("l").getFirst()).modify();
    final MutableDocument created = replica.newDocument("T").set("id", 3);
    created.newEmbeddedDocument("Emb", "e").set("x", 11);
    change(how, "ALTER PROPERTY Emb.x MAX 10");

    property.set("x", 11);
    inProperty.set("e", property);
    assertThat(catchThrowable(() -> replica.transaction(inProperty::save, false, 1))).isInstanceOf(ValidationException.class);
    element.set("x", 11);
    inList.set("l", new ArrayList<>(List.of(element)));
    assertThat(catchThrowable(() -> replica.transaction(inList::save, false, 1))).isInstanceOf(ValidationException.class);
    assertThat(catchThrowable(() -> replica.transaction(created::save, false, 1))).isInstanceOf(ValidationException.class);
  }

  /** Whether an embedded document is of the declared type is asked of its type, whose super types can have changed. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void anEmbeddedDocumentIsOfTheSuperTypeItsTypeGotMeanwhile(final Change how) throws Exception {
    startReplica();
    final MutableDocument created = replica.newDocument("T").set("id", 2);
    created.newEmbeddedDocument("Emb", "e").set("x", 1);
    created.set("l", new ArrayList<>());
    created.newEmbeddedDocument("Emb", "l").set("x", 1);
    final MutableDocument older = replica.newDocument("T");
    older.newEmbeddedDocument("Emb", "e").set("x", 1);
    older.set("l", new ArrayList<>());
    older.newEmbeddedDocument("Emb", "l").set("x", 1);
    change(how, "ALTER TYPE Emb SUPERTYPE +Base", "DROP PROPERTY T.e", "CREATE PROPERTY T.e EMBEDDED OF Base",
        "DROP PROPERTY T.l", "CREATE PROPERTY T.l LIST OF Base");
    // of an owner built before, and of one built after, which knows the declaration
    replica.transaction(created::save, false, 1);
    final MutableDocument since = replica.newDocument("T").set("id", 3).set("e", older.get("e")).set("l", older.get("l"));
    replica.transaction(since::save, false, 1);
    assertThat(ids()).containsExactlyInAnyOrder(1, 2, 3);
  }

  /** Vertices and edges: updated, and edges created on a vertex loaded before. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void verticesAndEdgesAreHeldToTheConstraints(final Change how) throws Exception {
    startReplica();
    final RID[] rids = new RID[2];
    replica.transaction(() -> {
      final MutableVertex from = replica.newVertex("V").set("n", 1).save();
      rids[0] = from.getIdentity();
      rids[1] = from.newEdge("L", replica.newVertex("V").set("n", 2).save(), "n", 1).getIdentity();
    });
    final Vertex vertex = replica.lookupByRID(rids[0], true).asVertex();
    final Edge edge = replica.lookupByRID(rids[1], true).asEdge();
    final Edge walked = vertex.getEdges(Vertex.DIRECTION.OUT, "L").iterator().next();
    change(how, "ALTER PROPERTY V.n MAX 10", "ALTER PROPERTY L.n MAX 10");

    assertRefused(() -> vertex.modify().set("n", 11).save());
    assertRefused(() -> edge.modify().set("n", 11).save());
    assertRefused(() -> walked.modify().set("n", 11).save());
    assertRefused(() -> vertex.newEdge("L", vertex, "n", 11));
    replica.transaction(() -> {
      vertex.modify().set("n", 9).save();
      edge.modify().set("n", 9).save();
    }, false, 1);
    replica.transaction(() -> vertex.newEdge("L", vertex, "n", 9), false, 1);
    assertThat(replica.lookupByRID(rids[0], true).asVertex().getInteger("n")).isEqualTo(9);
    assertThat(replica.lookupByRID(rids[1], true).asEdge().getInteger("n")).isEqualTo(9);
    assertThat(count("L")).isEqualTo(2);
  }

  /** The asynchronous API picks the worker and validates the record outside the lock. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void theAsynchronousApiIsHeldToTheConstraints(final Change how) throws Exception {
    startReplica();
    final MutableDocument updated = load().modify();
    final MutableDocument created = replica.newDocument("T").set("id", 2).set("n", 11);
    change(how, "ALTER PROPERTY T.n MAX 10");
    final AtomicInteger refused = new AtomicInteger();
    replica.async().createRecord(created, record -> {}, e -> refused.incrementAndGet());
    replica.async().waitCompletion();
    updated.set("n", 11);
    replica.async().updateRecord(updated, null, e -> refused.incrementAndGet());
    replica.async().waitCompletion();
    assertThat(refused.get()).isEqualTo(2);
    assertThat(ids()).containsExactly(1);
    assertThat(load().getInteger("n")).isEqualTo(5);
  }

  /** The buckets of a type and how one is picked are asked of the type too. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aNewRecordGoesToABucketOfNow(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE P BUCKETS 1", "CREATE PROPERTY P.id INTEGER");
    startReplica();
    final List<MutableDocument> created = new ArrayList<>();
    for (int i = 0; i < 20; i++)
      created.add(replica.newDocument("P").set("id", i));
    change(how, "CREATE INDEX ON P (id) UNIQUE", "ALTER TYPE P BUCKET +P_more", "ALTER TYPE P BucketSelectionStrategy `partitioned('id')`");
    replica.transaction(() -> created.forEach(MutableDocument::save), false, 1);
    assertThat(count("P")).isEqualTo(20);
    assertThat(replica.countBucket("P_more")).as("the new bucket is in use").isPositive();
    for (int i = 0; i < 20; i++)
      try (final ResultSet rs = replica.query("sql", "SELECT FROM P WHERE id = " + i)) {
        assertThat(rs.stream().count()).as("record %d", i).isEqualTo(1);
      }
  }

  /** Partitioned by its key, a record of a type renamed meanwhile is routed as one of the renamed type. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void theAsynchronousApiRoutesARecordOfARenamedPartitionedType(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE P BUCKETS 4", "CREATE PROPERTY P.id INTEGER", "CREATE INDEX ON P (id) UNIQUE",
        "ALTER TYPE P BucketSelectionStrategy `partitioned('id')`");
    startReplica();
    final MutableDocument created = replica.newDocument("P").set("id", 7);
    change(how, "ALTER TYPE P NAME Q");
    final AtomicInteger refused = new AtomicInteger();
    replica.async().createRecord(created, record -> {}, e -> refused.incrementAndGet());
    replica.async().waitCompletion();
    assertThat(refused.get()).isZero();
    assertThat(count("Q")).isEqualTo(1);
  }

  /** A bucket given to another type is no rename: what has no bucket yet, and the listeners, stay with the type of the name. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aBucketGivenToAnotherTypeTakesNothingAlong(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE A BUCKETS 2");
    startReplica();
    final List<String> buckets = replica.getSchema().getType("A").getBuckets(false).stream().map(Bucket::getName).toList();
    final DocumentType type = replica.getSchema().getType("A");
    final MutableDocument created = replica.newDocument("A");
    final AtomicInteger creations = new AtomicInteger();
    type.getEvents().registerListener((AfterRecordCreateListener) record -> creations.incrementAndGet());

    // all in one change of the schema: both buckets leave the type, and a new type takes one of them
    change(how, "ALTER TYPE A BUCKET +A_more", "ALTER TYPE A BUCKET -" + buckets.get(0), "ALTER TYPE A BUCKET -" + buckets.get(1),
        "CREATE DOCUMENT TYPE B BUCKET " + buckets.get(0));
    replica.transaction(() -> replica.newDocument("B").save(), false, 1);
    assertThat(creations.get()).isZero();
    replica.transaction(() -> {
      created.save();
      type.newRecord().save();
    }, false, 1);
    assertThat(creations.get()).isEqualTo(2);
    assertThat(count("A")).isEqualTo(2);
    assertThat(count("B")).isEqualTo(1);
  }

  /** The same one change at a time, when the instance held shares no bucket with its type any more and its only one is of another. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aBucketGivenToAnotherTypeLaterTakesNothingAlong(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE A BUCKETS 1");
    startReplica();
    final DocumentType type = replica.getSchema().getType("A");
    final String bucket = type.getBuckets(false).getFirst().getName();
    final MutableDocument created = replica.newDocument("A");
    change(how, "ALTER TYPE A BUCKET +A_more");
    change(how, "ALTER TYPE A BUCKET -" + bucket);
    change(how, "CREATE DOCUMENT TYPE B BUCKET " + bucket);
    replica.transaction(() -> {
      created.save();
      type.newRecord().save();
    }, false, 1);
    assertThat(count("A")).isEqualTo(2);
    assertThat(count("B")).isZero();
  }

  /** A property made EXTERNAL meanwhile is stored in the paired bucket. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aPropertyMadeExternalIsSavedAsSuch(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE X BUCKETS 1", "CREATE PROPERTY X.big STRING", "CREATE PROPERTY X.old STRING (external true)");
    leader.transaction(() -> onLeader("INSERT INTO X SET big = 'a', old = 'b'"));
    startReplica();
    final Document loaded = replica.iterateType("X", false).next().asDocument();
    assertThat(externalValues()).isEqualTo(1);
    change(how, "ALTER PROPERTY X.big EXTERNAL true");
    replica.transaction(() -> loaded.modify().set("big", "c").set("old", "d").save(), false, 1);

    assertThat(externalValues()).isEqualTo(2);
    final Document stored = replica.lookupByRID(loaded.getIdentity(), true).asDocument();
    assertThat(stored.getString("big")).isEqualTo("c");
    assertThat(stored.getString("old")).isEqualTo("d");
  }

  private long externalValues() {
    long values = 0;
    for (final Bucket bucket : replica.getSchema().getBuckets())
      if (((LocalBucket) bucket).getPurpose() == LocalBucket.Purpose.EXTERNAL_PROPERTY)
        values += bucket.count();
    return values;
  }

  private record TriggerCase(String timing, String event, boolean dropped, boolean sameTransaction) {
  }

  static Stream<Arguments> triggers() {
    final List<Arguments> cases = new ArrayList<>();
    for (final String timing : new String[] { "BEFORE", "AFTER" })
      for (final String event : new String[] { "CREATE", "UPDATE", "DELETE" })
        for (final boolean dropped : new boolean[] { false, true })
          for (final boolean sameTransaction : new boolean[] { false, true })
            for (final Change how : Change.values())
              cases.add(Arguments.of(new TriggerCase(timing, event, dropped, sameTransaction), how));
    return cases.stream();
  }

  /**
   * A trigger created meanwhile runs, and one dropped meanwhile does not. In one transaction the same record, or another one of the type,
   * was saved before the change too: that save obeyed the schema it found.
   */
  @ParameterizedTest
  @MethodSource("triggers")
  void aTriggerOfNowRuns(final TriggerCase trigger, final Change how) throws Exception {
    final String create = "CREATE TRIGGER audit " + trigger.timing + " " + trigger.event
        + " ON TYPE T EXECUTE SQL 'INSERT INTO Log SET what = 1'";
    // without another trigger in the database nobody looks for the ones of a type
    onLeader("CREATE TRIGGER other BEFORE CREATE ON TYPE Other EXECUTE SQL 'SELECT 1'");
    if (trigger.dropped)
      onLeader(create);
    startReplica();
    if (trigger.sameTransaction)
      replica.begin();
    final Document loaded = load();
    final MutableDocument created = replica.newDocument("T").set("id", 2);
    if (trigger.sameTransaction && trigger.event.equals("UPDATE"))
      loaded.modify().set("n", 6).save();
    else if (trigger.sameTransaction)
      replica.newDocument("T").set("id", 3).save();
    final long before = count("Log");

    change(how, trigger.dropped ? "DROP TRIGGER audit" : create);
    if (!trigger.sameTransaction)
      replica.begin();
    switch (trigger.event) {
    case "CREATE" -> created.save();
    case "UPDATE" -> loaded.modify().set("n", 7).save();
    default -> loaded.delete();
    }
    assertThat(count("Log") - before).isEqualTo(trigger.dropped ? 0 : 1);
    replica.commit();
    assertThat(count("Log") - before).isEqualTo(trigger.dropped ? 0 : 1);
  }

  /** Of a super type, on vertices and edges, whose delete takes the edges along. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aTriggerOnVerticesAndEdgesRuns(final Change how) throws Exception {
    onLeader("CREATE VERTEX TYPE VBase", "ALTER TYPE V SUPERTYPE +VBase");
    startReplica();
    final RID[] rids = new RID[5];
    replica.transaction(() -> {
      final MutableVertex to = replica.newVertex("V").set("n", 2).save();
      for (int i = 0; i < 2; i++) {
        final MutableVertex from = replica.newVertex("V").set("n", 1).save();
        rids[i] = from.getIdentity();
        rids[2 + i] = from.newEdge("L", to, "n", 1).getIdentity();
      }
      rids[4] = replica.newVertex("V").set("n", 3).save().newEdge("L", to, "n", 1).getIdentity();
    });
    final Vertex updatedVertex = replica.lookupByRID(rids[0], true).asVertex();
    final Vertex deletedVertex = replica.lookupByRID(rids[1], true).asVertex();
    final Edge updatedEdge = replica.lookupByRID(rids[2], true).asEdge();
    final Edge deletedEdge = replica.lookupByRID(rids[4], true).asEdge();
    change(how, "CREATE TRIGGER v1 BEFORE UPDATE ON TYPE VBase EXECUTE SQL 'INSERT INTO Log SET what = 1'",
        "CREATE TRIGGER v2 AFTER DELETE ON TYPE VBase EXECUTE SQL 'INSERT INTO Log SET what = 1'",
        "CREATE TRIGGER e1 AFTER UPDATE ON TYPE L EXECUTE SQL 'INSERT INTO Log SET what = 1'",
        "CREATE TRIGGER e2 BEFORE DELETE ON TYPE L EXECUTE SQL 'INSERT INTO Log SET what = 1'");

    replica.transaction(() -> updatedEdge.modify().set("n", 3).save(), false, 1);
    assertThat(count("Log")).isEqualTo(1);
    replica.transaction(() -> updatedVertex.modify().set("n", 3).save(), false, 1);
    assertThat(count("Log")).isEqualTo(2);
    replica.transaction(deletedEdge::delete, false, 1);
    assertThat(count("Log")).isEqualTo(3);
    replica.transaction(deletedVertex::delete, false, 1);
    assertThat(count("Log")).as("the vertex and its edge").isEqualTo(5);
  }

  /** A read asks the type that has the bucket now, on every node: nothing of the record that is read again is stale. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aReadTriggerOfNowRuns(final Change how) throws Exception {
    startReplica();
    final Document loaded = load();
    final MutableDocument mutable = load().modify();
    change(how, "CREATE TRIGGER r1 BEFORE READ ON TYPE T EXECUTE SQL 'INSERT INTO Log SET what = 1'",
        "CREATE TRIGGER r2 AFTER READ ON TYPE T EXECUTE SQL 'INSERT INTO Log SET what = 1'");
    replica.transaction(loaded::reload, false, 1);
    final long first = count("Log");
    assertThat(first).isPositive();
    replica.transaction(mutable::reload, false, 1);
    final long second = count("Log");
    assertThat(second).isGreaterThan(first);

    change(how, "DROP TRIGGER r1", "DROP TRIGGER r2");
    replica.transaction(loaded::reload, false, 1);
    assertThat(count("Log")).isEqualTo(second);
  }

  /** A listener registered from Java is no part of the schema document, and stays with the type as it does where the DDL runs. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aListenerRegisteredFromJavaStays(final Change how) throws Exception {
    startReplica();
    final Document stale = load();
    final AtomicInteger updates = new AtomicInteger();
    final AtomicInteger reads = new AtomicInteger();
    final AfterRecordUpdateListener onUpdate = record -> updates.incrementAndGet();
    final BeforeRecordReadListener onRead = rid -> reads.incrementAndGet() > 0;
    final DocumentType before = replica.getSchema().getType("T");
    before.getEvents().registerListener(onUpdate).registerListener(onRead);
    change(how, "ALTER PROPERTY T.n MAX 10", "ALTER TYPE T NAME T2");

    replica.transaction(() -> stale.modify().set("n", 6).save(), false, 1);
    assertThat(updates.get()).as("a record loaded before").isEqualTo(1);
    reads.set(0);
    replica.transaction(() -> replica.lookupByRID(stale.getIdentity(), true).asDocument().modify().set("n", 7).save(), false, 1);
    assertThat(updates.get()).as("a record loaded after").isEqualTo(2);
    assertThat(reads.get()).isPositive();

    // through the type taken before the change, which is what the application kept to unregister with
    before.getEvents().unregisterListener(onUpdate).unregisterListener(onRead);
    reads.set(0);
    replica.transaction(() -> replica.lookupByRID(stale.getIdentity(), true).asDocument().modify().set("n", 8).save(), false, 1);
    assertThat(updates.get()).isEqualTo(2);
    assertThat(reads.get()).isZero();
    assertThat(replica.getEvents()).extracting("databaseBeforeReadListeners").hasToString("0");
  }

  /** The listeners go with a dropped type, and are not those of a new one under its name; a rename takes them along. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aListenerGoesWithItsType(final Change how) throws Exception {
    startReplica();
    final AtomicInteger reads = new AtomicInteger();
    replica.getSchema().getType("Other").getEvents().registerListener((BeforeRecordReadListener) rid -> reads.incrementAndGet() > 0);
    change(how, "ALTER TYPE Other NAME Renamed", "CREATE DOCUMENT TYPE Other");
    replica.transaction(() -> replica.newDocument("Other").save(), false, 1);
    replica.iterateType("Other", false).next();
    assertThat(reads.get()).isZero();
    replica.transaction(() -> replica.newDocument("Renamed").save(), false, 1);
    replica.iterateType("Renamed", false).next();
    assertThat(reads.get()).isPositive();
    assertThat(replica.getEvents()).extracting("databaseBeforeReadListeners").hasToString("1");

    change(how, "DROP TYPE Renamed");
    assertThat(replica.getEvents()).extracting("databaseBeforeReadListeners").hasToString("0");
  }

  /** Dropped and created again in one change of the schema, it is another type, and has no listener of the first. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aTypeCreatedAgainInTheSameChangeHasNoListenerOfTheDroppedOne(final Change how) throws Exception {
    startReplica();
    final AtomicInteger creations = new AtomicInteger();
    replica.getSchema().getType("Other").getEvents().registerListener((AfterRecordCreateListener) record -> creations.incrementAndGet());
    change(how, "DROP TYPE Other", "CREATE DOCUMENT TYPE Other");
    replica.transaction(() -> replica.newDocument("Other").save(), false, 1);
    assertThat(creations.get()).isZero();
    assertThat(count("Other")).isEqualTo(1);
  }

  /** A type that survives with none of the buckets it had keeps them. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aTypeWithOnlyNewBucketsKeepsItsListeners(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE A BUCKETS 1");
    startReplica();
    final String bucket = replica.getSchema().getType("A").getBuckets(false).getFirst().getName();
    final AtomicInteger creations = new AtomicInteger();
    replica.getSchema().getType("A").getEvents().registerListener((AfterRecordCreateListener) record -> creations.incrementAndGet());
    change(how, "ALTER TYPE A BUCKET +A_more", "ALTER TYPE A BUCKET -" + bucket);
    replica.transaction(() -> replica.newDocument("A").save(), false, 1);
    assertThat(creations.get()).isEqualTo(1);
  }

  /** A name that was an alias is given to a new type: that one took the place of nothing. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aTypeNamedAsAFormerAliasReplacesNothing(final Change how) throws Exception {
    // no bucket to tell them by, and enough of them that the map of the types serves some new type before the old one
    for (int i = 0; i < 16; i++)
      onLeader("CREATE DOCUMENT TYPE Bare" + i + " BUCKETS 0", "ALTER TYPE Bare" + i + " ALIASES Former" + i);
    startReplica();
    final List<LocalDocumentType> held = new ArrayList<>();
    for (int i = 0; i < 16; i++)
      held.add((LocalDocumentType) replica.getSchema().getType("Bare" + i));
    final List<String> statements = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      statements.add("ALTER TYPE Bare" + i + " ALIASES NULL");
      statements.add("CREATE DOCUMENT TYPE Former" + i + " BUCKETS 0");
    }
    change(how, statements.toArray(String[]::new));
    for (int i = 0; i < 16; i++)
      assertThat(held.get(i).getCurrent(null).getName()).isEqualTo("Bare" + i);
  }

  /** An instance the application holds reaches the current one without keeping the ones in between, and none once the type is dropped. */
  @ParameterizedTest
  @EnumSource(value = Change.class, names = "IN_PLACE", mode = EnumSource.Mode.EXCLUDE)
  void aHeldInstanceReachesTheCurrentOneAtOnce(final Change how) throws Exception {
    startReplica();
    final LocalDocumentType held = (LocalDocumentType) replica.getSchema().getType("Other");
    change(how, "ALTER TYPE Other NAME Second");
    final LocalDocumentType between = (LocalDocumentType) replica.getSchema().getType("Second");
    change(how, "ALTER TYPE Second NAME Third");
    final LocalDocumentType last = (LocalDocumentType) replica.getSchema().getType("Third");
    assertThat(held.getCurrent(null)).isSameAs(last);
    assertThat(between.getCurrent(null)).isSameAs(last);
    assertThat(held).extracting("incarnation.current").isSameAs(last);

    change(how, "DROP TYPE Third", "CREATE DOCUMENT TYPE Third");
    assertThat(held.getCurrent(null)).isSameAs(held);
    // the type that has the name, as for any instance whose type is gone
    assertThat(last.getCurrent(null)).isSameAs(replica.getSchema().getType("Third"));
  }

  /** A record survives any number of changes of its type, and of its name. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aRecordOlderThanSeveralChangesFindsTheLastOne(final Change how) throws Exception {
    startReplica();
    final Document loaded = load();
    change(how, "ALTER PROPERTY T.n MAX 100");
    change(how, "ALTER TYPE T NAME T2");
    change(how, "ALTER PROPERTY T2.n MAX 10");
    assertRefused(() -> loaded.modify().set("n", 11).save());
    replica.transaction(() -> loaded.modify().set("n", 9).save(), false, 1);
    assertThat(replica.lookupByRID(loaded.getIdentity(), true).asDocument().getInteger("n")).isEqualTo(9);
  }

  /** The bucket left the type with the record: the type the record says it is of is the one it is held to. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aRecordWhoseBucketLeftTheTypeIsHeldToTheTypeOfItsName(final Change how) throws Exception {
    startReplica();
    final Document loaded = load();
    final String bucket = replica.getSchema().getBucketById(loaded.getIdentity().getBucketId()).getName();
    change(how, "ALTER PROPERTY T.n MAX 10", "ALTER TYPE T BUCKET -" + bucket);
    assertRefused(() -> loaded.modify().set("n", 11).save());
    replica.transaction(() -> loaded.modify().set("n", 9).save(), false, 1);
  }

  private record Move(boolean vertex, boolean delete, boolean onlyBucket, boolean oneLoad, boolean setBefore) {
  }

  static Stream<Arguments> moves() {
    final List<Arguments> cases = new ArrayList<>();
    for (int i = 0; i < 32; i++) {
      final Move move = new Move((i & 1) != 0, (i & 2) != 0, (i & 4) != 0, (i & 8) != 0, (i & 16) != 0);
      if (!move.delete || !move.setBefore)
        for (final Change how : Change.values())
          cases.add(Arguments.of(move, how));
    }
    return cases.stream();
  }

  /** The bucket went to another type while the record was held: it is not written as one of that type, on any node (issue #16348). */
  @ParameterizedTest
  @MethodSource("moves")
  void aRecordWhoseBucketWentToAnotherTypeIsRefused(final Move move, final Change how) throws Exception {
    final String kind = move.vertex ? "VERTEX" : "DOCUMENT";
    onLeader("CREATE " + kind + " TYPE A BUCKETS " + (move.onlyBucket ? 1 : 2), "CREATE PROPERTY A.n INTEGER",
        "CREATE " + kind + " TYPE B BUCKETS 1", "CREATE PROPERTY B.n INTEGER", "CREATE INDEX ON B (n) UNIQUE",
        "CREATE TRIGGER audit BEFORE UPDATE ON TYPE B EXECUTE SQL 'INSERT INTO Log SET what = 1'");
    leader.transaction(() -> onLeader("INSERT INTO A SET n = 1"));
    startReplica();
    final Document loaded = replica.iterateType("A", false).next().asDocument();
    final RID rid = loaded.getIdentity();
    final MutableDocument changed = move.setBefore ? loaded.modify().set("n", 2) : null;
    final String bucket = replica.getSchema().getBucketById(rid.getBucketId()).getName();
    if (move.oneLoad)
      change(how, "ALTER TYPE A BUCKET -" + bucket, "ALTER TYPE B BUCKET +" + bucket);
    else {
      change(how, "ALTER TYPE A BUCKET -" + bucket);
      change(how, "ALTER TYPE B BUCKET +" + bucket);
    }

    assertOfTheWrongType(() -> {
      if (move.delete)
        loaded.delete();
      else if (move.setBefore)
        changed.save();
      else
        loaded.modify().set("n", 2).save();
    });
    assertThat(count("Log")).isZero();
    assertThat(replica.lookupByRID(rid, true).asDocument().getInteger("n")).isEqualTo(1);

    // read again it is of the other type
    replica.transaction(() -> replica.lookupByRID(rid, true).asDocument().modify().set("n", 3).save(), false, 1);
    assertThat(count("Log")).isEqualTo(1);
    try (final ResultSet rs = replica.query("sql", "SELECT FROM B WHERE n = 3")) {
      assertThat(rs.next().getIdentity()).contains(rid);
    }
  }

  /** The type exists under another name, and the name is of another type: neither makes the record one of the type that got the bucket. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aRecordOfARenamedTypeWhoseBucketWentToAnotherTypeIsRefused(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE A BUCKETS 2", "CREATE DOCUMENT TYPE B BUCKETS 1");
    leader.transaction(() -> onLeader("INSERT INTO A SET n = 1", "INSERT INTO A SET n = 2"));
    startReplica();
    final Document moved = ofType("A", 1);
    final Document stayed = ofType("A", 2);
    assertThat(moved.getIdentity().getBucketId()).isNotEqualTo(stayed.getIdentity().getBucketId());
    change(how, "ALTER TYPE A NAME C", "CREATE DOCUMENT TYPE A");
    replica.transaction(() -> moved.modify().set("m", 1).save(), false, 1);

    final String bucket = replica.getSchema().getBucketById(moved.getIdentity().getBucketId()).getName();
    change(how, "ALTER TYPE C BUCKET -" + bucket, "ALTER TYPE B BUCKET +" + bucket);
    assertOfTheWrongType(() -> moved.modify().set("m", 2).save());
    replica.transaction(() -> stayed.modify().set("m", 2).save(), false, 1);
    assertThat(ofType("C", 2).getInteger("m")).isEqualTo(2);
  }

  /** In one change with the rename the schema does not say which type is the renamed one: what stayed in it is saved whichever it is. */
  @ParameterizedTest
  @CsvSource({ "IN_PLACE,false", "INCREMENTAL_LOAD,false", "FULL_LOAD,false", "IN_PLACE,true", "INCREMENTAL_LOAD,true", "FULL_LOAD,true" })
  void aRecordOfATypeRenamedAndSplitAtOnceIsOfTheTypeOfItsBucket(final Change how, final boolean nameUsedAgain) throws Exception {
    // several, as the order the types are met in is the one of their names in a map
    for (int i = 0; i < 8; i++)
      onLeader("CREATE DOCUMENT TYPE A" + i + " BUCKETS 0", "CREATE BUCKET left" + i, "CREATE BUCKET kept" + i,
          "ALTER TYPE A" + i + " BUCKET +left" + i, "ALTER TYPE A" + i + " BUCKET +kept" + i);
    leader.transaction(() -> {
      for (int i = 0; i < 8; i++)
        onLeader("INSERT INTO BUCKET:kept" + i + " SET n = 1");
    });
    startReplica();
    final List<Document> kept = new ArrayList<>();
    final List<MutableDocument> created = new ArrayList<>();
    final List<String> statements = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      kept.add(ofType("A" + i, 1));
      statements.addAll(List.of("ALTER TYPE A" + i + " NAME B" + i, "ALTER TYPE B" + i + " BUCKET -left" + i,
          "CREATE DOCUMENT TYPE C" + i + " BUCKET left" + i));
      if (nameUsedAgain)
        statements.add("CREATE DOCUMENT TYPE A" + i);
      created.add(replica.newDocument("A" + i));
    }
    change(how, statements.toArray(String[]::new));
    for (int i = 0; i < 8; i++) {
      final Document record = kept.get(i);
      replica.transaction(() -> record.modify().set("m", 2).save(), false, 1);
      assertThat(ofType("B" + i, 1).getInteger("m")).isEqualTo(2);
      // which type a record that has no bucket is of cannot be told, but it is one
      replica.transaction(created.get(i)::save, false, 1);
    }

    // the split is over: a bucket that leaves the type later leaves its records behind, held since before the split or since after it
    final List<String> moves = new ArrayList<>();
    final List<Document> heldSince = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      heldSince.add(ofType("B" + i, 1));
      moves.addAll(List.of("ALTER TYPE B" + i + " BUCKET +more" + i, "ALTER TYPE B" + i + " BUCKET -kept" + i,
          "ALTER TYPE C" + i + " BUCKET +kept" + i));
    }
    change(how, moves.toArray(String[]::new));
    for (int i = 0; i < 8; i++) {
      final Document before = kept.get(i);
      final Document since = heldSince.get(i);
      assertOfTheWrongType(() -> before.modify().set("m", 3).save());
      assertOfTheWrongType(() -> since.modify().set("m", 3).save());
    }
  }

  /** The bucket left the type in the change that renamed it, and another type got it only later. */
  @ParameterizedTest
  @EnumSource(Change.class)
  void aRecordWhoseBucketWasDetachedByTheRenameAndWentToAnotherTypeLaterIsRefused(final Change how) throws Exception {
    onLeader("CREATE DOCUMENT TYPE A BUCKETS 0", "CREATE BUCKET left", "CREATE BUCKET kept", "ALTER TYPE A BUCKET +left",
        "ALTER TYPE A BUCKET +kept", "CREATE DOCUMENT TYPE B BUCKETS 1");
    leader.transaction(() -> onLeader("INSERT INTO BUCKET:left SET n = 1", "INSERT INTO BUCKET:kept SET n = 2"));
    startReplica();
    final Document left = ofType("A", 1);
    final Document kept = ofType("A", 2);
    change(how, "ALTER TYPE A NAME C", "ALTER TYPE C BUCKET -left");
    change(how, "ALTER TYPE B BUCKET +left");
    assertOfTheWrongType(() -> left.modify().set("m", 1).save());
    replica.transaction(() -> kept.modify().set("m", 1).save(), false, 1);
    assertThat(ofType("C", 2).getInteger("m")).isEqualTo(1);
  }

  private Document ofType(final String type, final int n) {
    for (final var records = replica.iterateType(type, false); records.hasNext(); ) {
      final Document record = records.next().asDocument();
      if (record.getInteger("n") == n)
        return record;
    }
    throw new IllegalStateException("No record " + n + " of type " + type);
  }

  private void assertOfTheWrongType(final Runnable write) {
    assertThat(catchThrowable(() -> replica.transaction(write::run, false, 1))).hasStackTraceContaining(
        "refusing to dispatch it to the listeners of the wrong type");
  }

  private Document startWith(final Constraint constraint) {
    if (constraint.before != null)
      onLeader(constraint.before.split("; "));
    startReplica();
    return load();
  }

  private void assertSaved(final Constraint constraint, final ThrowingCallable save) {
    final Throwable refusal = catchThrowable(save);
    if (constraint.refused)
      // the conversion of an assignment refuses a value of another type before the validation can
      assertThat(refusal).isInstanceOfAny(ValidationException.class, IllegalArgumentException.class);
    else
      assertThat(refusal).isNull();
  }

  private void assertRefused(final Runnable write) {
    assertThat(catchThrowable(() -> replica.transaction(write::run, false, 1))).isInstanceOf(ValidationException.class);
  }

  private Document load() {
    return load(1);
  }

  private Document load(final int id) {
    for (final var records = replica.iterateType("T", true); records.hasNext(); ) {
      final Document record = records.next().asDocument();
      if (record.getInteger("id") == id)
        return record;
    }
    throw new IllegalStateException("No record " + id);
  }

  private List<Integer> ids() {
    final List<Integer> ids = new ArrayList<>();
    for (final var records = replica.iterateType("T", true); records.hasNext(); )
      ids.add(records.next().asDocument().getInteger("id"));
    return ids;
  }

  private long count(final String type) {
    long count = 0;
    for (final var records = replica.iterateType(type, true); records.hasNext(); records.next())
      ++count;
    return count;
  }

  private void startReplica() {
    leader.transaction(() -> onLeader("INSERT INTO T SET id = 1, n = 5, s = 'a'"));
    leader.close();
    FileUtils.deleteRecursively(new File(REPLICA_PATH));
    try {
      FileUtils.copyDirectory(new File(LEADER_PATH), new File(REPLICA_PATH));
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
    leader = (DatabaseInternal) new DatabaseFactory(LEADER_PATH).open();
    replica = (DatabaseInternal) new DatabaseFactory(REPLICA_PATH).open();
  }

  private void onLeader(final String... statements) {
    for (final String statement : statements)
      leader.command("sql", statement).close();
  }

  /** On another thread than the one with the transaction, as the thread that applies the changes of the leader. */
  private void change(final Change how, final String... statements) throws Exception {
    applyThread.submit(() -> {
      if (how == Change.IN_PLACE)
        for (final String statement : statements)
          replica.command("sql", statement).close();
      else {
        onLeader(statements);
        applySchemaChange(how == Change.FULL_LOAD);
      }
      return null;
    }).get(2, TimeUnit.MINUTES);
  }

  /** What a follower does with a schema entry: the files with their pages, the schema document, then the load. */
  private void applySchemaChange(final boolean fullLoad) throws IOException {
    leader.getPageManager().waitAllPagesOfDatabaseAreFlushed(leader);

    boolean renamed = false;
    final Set<Integer> held = fileIds(replica);
    for (final ComponentFile file : leader.getFileManager().getFiles())
      if (file != null) {
        final String name = new File(file.getFilePath()).getName();
        if (!held.contains(file.getFileId())) {
          final Path target = Path.of(REPLICA_PATH, name);
          Files.copy(Path.of(file.getFilePath()), target, StandardCopyOption.REPLACE_EXISTING);
          replica.getFileManager().getOrCreateFile(file.getFileId(), replica.getDatabasePath() + File.separator + target.getFileName());
        } else if (!replica.getFileManager().getFile(file.getFileId()).getComponentName().equals(file.getComponentName())) {
          ((PaginatedComponent) replica.getSchema().getEmbedded().getFileById(file.getFileId())).rename(file.getComponentName());
          renamed = true;
        }
      }

    final Set<Integer> retired = new HashSet<>(held);
    retired.removeAll(fileIds(leader));

    final LocalSchema schema = replica.getSchema().getEmbedded();
    schema.update(leader.getSchema().getEmbedded().toJSON());
    if (fullLoad || renamed || !schema.loadIncremental(ComponentFile.MODE.READ_WRITE, retired, Set.of()))
      schema.load(ComponentFile.MODE.READ_WRITE, true, false, retired);

    for (final Integer fileId : retired) {
      replica.getPageManager().deleteFile(replica, fileId);
      replica.getFileManager().dropFile(fileId);
      schema.removeFile(fileId);
    }
  }

  private static Set<Integer> fileIds(final DatabaseInternal database) {
    final Set<Integer> ids = new HashSet<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null)
        ids.add(file.getFileId());
    return ids;
  }
}
