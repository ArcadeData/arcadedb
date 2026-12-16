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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Property-level read and write privileges: a property the user may not read behaves as if the record did not have it, wherever it
 * is read from, and a record can neither be saved over it nor made to leak it.
 */
class FineGrainedPropertyAccessTest {
  private static final String   PATH = "target/databases/FineGrainedPropertyAccessTest";
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private static final String DENY_SSN     = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\",\"salary\"]}";
  private static final String DENY_OWNER_UPDATE = "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"ownerId\"]}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             ridOne;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    for (final String typeName : new String[] { "Person", "Indexed" }) {
      final DocumentType type = database.getSchema().createDocumentType(typeName);
      type.createProperty("name", Type.STRING);
      type.createProperty("ssn", Type.STRING);
      type.createProperty("salary", Type.INTEGER);
      type.createProperty("address", Type.STRING);
      type.createProperty("public", Type.BOOLEAN);
      type.createProperty("copy", Type.STRING);
      type.createProperty("ownerId", Type.INTEGER);
    }
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Indexed", "ssn");

    database.transaction(() -> {
      ridOne = database.newDocument("Person").set("name", "n1").set("ssn", "1").set("salary", 10).set("address", "a1")
          .set("public", true).set("ownerId", 7).save().getIdentity();
      database.newDocument("Person").set("name", "n2").set("ssn", "2").set("salary", 20).set("address", "a2").set("public", false)
          .set("ownerId", 8).save();
      database.newDocument("Indexed").set("name", "x").set("ssn", "1").set("salary", 1).set("ownerId", 1).save();
      database.newDocument("Indexed").set("name", "y").set("ssn", "2").set("salary", 2).set("ownerId", 2).save();
    });
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private List<Result> rows(final String sql) {
    final List<Result> list = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        list.add(rs.next());
    }
    return list;
  }

  /** How many entries the index over Indexed.ssn holds for {@code key}, read from the index itself. */
  private int indexEntries(final String key) {
    int count = 0;
    final IndexCursor cursor = database.getSchema().getIndexByName("Indexed[ssn]").get(new Object[] { key });
    while (cursor.hasNext()) {
      cursor.next();
      ++count;
    }
    return count;
  }

  private Document person(final String name) {
    for (final Result r : rows("SELECT FROM Person WHERE name = '" + name + "'"))
      return r.getElement().get().asDocument();
    throw new IllegalStateException(name);
  }

  @Test
  void aHiddenPropertyIsAbsentFromEveryAccessor() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    final Document p = person("n1");
    assertThat(p.getString("name")).isEqualTo("n1");
    assertThat(p.get("ssn")).isNull();
    assertThat(p.has("ssn")).isFalse();
    assertThat(p.has("salary")).isFalse();
    assertThat(p.getPropertyNames()).contains("name", "address").doesNotContain("ssn", "salary");
    assertThat(p.toMap().keySet()).doesNotContain("ssn", "salary");
    assertThat(p.toMap(false).keySet()).doesNotContain("ssn", "salary");
    assertThat(p.propertiesAsMap().keySet()).doesNotContain("ssn", "salary");
    assertThat(p.toJSON().toString()).doesNotContain("ssn").doesNotContain("salary").contains("n1");
    assertThat(p.toString()).doesNotContain("ssn");

    final Result row = rows("SELECT name, ssn, salary FROM Person WHERE name = 'n1'").getFirst();
    assertThat((String) row.getProperty("name")).isEqualTo("n1");
    assertThat((Object) row.getProperty("ssn")).isNull();
    assertThat((Object) row.getProperty("salary")).isNull();

    // filtering on an unindexed hidden property matches nothing: the masked value reads as null
    assertThat(rows("SELECT FROM Person WHERE ssn = '1'")).isEmpty();
    assertThat(rows("SELECT FROM Person WHERE ssn IS NULL")).hasSize(2);
    // a record found through the graph of detached copies is masked too
    assertThat(rows("SELECT FROM Person").getFirst().toJSON().toString()).doesNotContain("ssn");
    assertThat(p.detach().has("ssn")).isFalse();

    // the unrestricted user is not affected
    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE ssn = '1'")).hasSize(1);
  }

  @Test
  void aConditionalPropertyGrantExposesThePropertyOnMatchingRecordsOnly() {
    PolicyTestUser.forDatabase(database).type("Person", ALL,
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}",
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"address\"],"
            + "\"where\":{\"property\":\"public\",\"operator\":\"=\",\"value\":true}}").bind();

    final Document open = person("n1");
    assertThat(open.getString("address")).isEqualTo("a1");
    // the condition read the stored value of a property that is itself hidden
    assertThat(open.get("public")).isNull();
    assertThat(open.get("ssn")).isNull();

    final Document closed = person("n2");
    assertThat(closed.get("address")).isNull();
    assertThat(closed.getString("name")).isEqualTo("n2");
  }

  @Test
  void aWhitelistHidesEverythingNotGranted() {
    PolicyTestUser.forDatabase(database).type("Person", ALL,
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}").bind();

    final Document p = person("n1");
    assertThat(p.getPropertyNames()).containsExactly("name");
    assertThat(p.toMap(false)).containsOnlyKeys("name");
  }

  @Test
  void aHiddenValueCannotBeCopiedIntoAnotherProperty() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    database.transaction(() -> database.command("sql", "UPDATE Person SET copy = ssn").close());

    PolicyTestUser.unbind(database);
    for (final Result r : rows("SELECT FROM Person"))
      assertThat((Object) r.getProperty("copy")).isNull();
    // and the stored value is still there
    assertThat((String) rows("SELECT FROM Person WHERE name = 'n1'").getFirst().getProperty("ssn")).isEqualTo("1");
  }

  @Test
  void anIndexOverAHiddenPropertyIsRefused() {
    PolicyTestUser.forDatabase(database).type("Indexed", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> rows("SELECT FROM Indexed WHERE ssn = '1'")).isInstanceOf(SecurityException.class)
        .hasMessageContaining("ssn");
    assertThatThrownBy(() -> rows("SELECT count(*) FROM Indexed WHERE ssn = '1'")).isInstanceOf(SecurityException.class);
    // a query that does not use the index is answered
    assertThat(rows("SELECT FROM Indexed WHERE name = 'x'")).hasSize(1);

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Indexed WHERE ssn = '1'")).hasSize(1);
  }

  @Test
  void aDeniedPropertyCannotBeSetOnCreateOrChangedOnUpdate() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_OWNER_UPDATE).bind();

    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Person").set("name", "n3").set("ownerId", 1).save()))
        .isInstanceOf(SecurityException.class).hasMessageContaining("ownerId");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Person SET ownerId = 99 WHERE name = 'n1'").close()))
        .isInstanceOf(SecurityException.class).hasMessageContaining("ownerId");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Person REMOVE ownerId WHERE name = 'n1'").close()))
        .isInstanceOf(SecurityException.class);

    // creating without it, and changing something else, are fine; the value of ownerId is untouched
    database.transaction(() -> {
      database.newDocument("Person").set("name", "n3").save();
      database.command("sql", "UPDATE Person SET address = 'changed' WHERE name = 'n1'").close();
    });
    PolicyTestUser.unbind(database);
    assertThat((Integer) rows("SELECT FROM Person WHERE name = 'n1'").getFirst().getProperty("ownerId")).isEqualTo(7);
    assertThat((String) rows("SELECT FROM Person WHERE name = 'n1'").getFirst().getProperty("address")).isEqualTo("changed");
  }

  @Test
  void updatingAVisiblePropertyKeepsTheHiddenOnesAndTheirIndexEntries() {
    PolicyTestUser.forDatabase(database).type("Indexed", ALL, DENY_SSN).bind();

    database.transaction(() -> database.command("sql", "UPDATE Indexed SET name = 'renamed' WHERE name = 'x'").close());
    // an update through the API on the masked record, too
    database.transaction(() -> {
      final Document y = rows("SELECT FROM Indexed WHERE name = 'y'").getFirst().getElement().get().asDocument();
      y.modify().set("address", "somewhere").save();
    });

    PolicyTestUser.unbind(database);
    final Result r = rows("SELECT FROM Indexed WHERE ssn = '1'").getFirst();
    assertThat((String) r.getProperty("name")).isEqualTo("renamed");
    assertThat((Integer) r.getProperty("salary")).isEqualTo(1);
    assertThat(indexEntries("1")).isEqualTo(1);
    assertThat(indexEntries("2")).isEqualTo(1);
    final Result y = rows("SELECT FROM Indexed WHERE ssn = '2'").getFirst();
    assertThat((String) y.getProperty("address")).isEqualTo("somewhere");
    assertThat((Integer) y.getProperty("salary")).isEqualTo(2);
  }

  @Test
  void aHiddenPropertyCanBeNeitherSetNorRemoved() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Person SET ssn = 'x' WHERE name = 'n1'").close()))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Person REMOVE ssn WHERE name = 'n1'").close()))
        .isInstanceOf(SecurityException.class);

    PolicyTestUser.unbind(database);
    assertThat((String) rows("SELECT FROM Person WHERE name = 'n1'").getFirst().getProperty("ssn")).isEqualTo("1");
  }

  @Test
  void writingTheStoredValueOfAHiddenPropertyIsRefusedAsWellSoAGuessIsNoOracle() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    // n1 holds ssn '1': the right guess and a wrong one must fail the same way
    for (final String guess : new String[] { "1", "nope" })
      assertThatThrownBy(
          () -> database.transaction(() -> database.command("sql", "UPDATE Person SET ssn = '" + guess + "' WHERE name = 'n1'").close()))
          .isInstanceOf(SecurityException.class);
    // the same for a record that has no value for it
    database.transaction(() -> database.newDocument("Person").set("name", "n3").save());
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "UPDATE Person SET ssn = 'x' WHERE name = 'n3'").close()))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "UPDATE Person REMOVE ssn WHERE name = 'n3'").close()))
        .isInstanceOf(SecurityException.class);
    // CONTENT naming a hidden property is refused whatever it holds
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Person CONTENT {\"name\":\"n1\",\"ssn\":\"1\"} WHERE name = 'n1'").close()))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void aNewRecordMayNotCarryAHiddenPropertySoAUniqueKeyAnswersNoGuess() {
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Person", "ssn");
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    // n1 holds ssn '1': the colliding guess and a free one are refused alike, before the unique index is consulted
    for (final String guess : new String[] { "1", "nope" }) {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sql", "INSERT INTO Person SET name = 'n3', ssn = '" + guess + "'").close()))
          .as(guess).isInstanceOf(SecurityException.class).hasMessageContaining("ssn");
      assertThatThrownBy(() -> database.transaction(
          () -> database.newDocument("Person").set("name", "n3").set("ssn", guess).save()))
          .as(guess).isInstanceOf(SecurityException.class).hasMessageContaining("ssn");
    }
    database.transaction(() -> database.newDocument("Person").set("name", "n3").save());

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE name = 'n3'")).hasSize(1);
    assertThat((Object) rows("SELECT FROM Person WHERE name = 'n3'").getFirst().getProperty("ssn")).isNull();
  }

  @Test
  void aNewRecordIsJudgedByTheReadRulesItsOwnValuesMatch() {
    PolicyTestUser.forDatabase(database).type("Person", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"address\"],"
            + "\"where\":{\"property\":\"public\",\"operator\":\"=\",\"value\":false}}").bind();

    database.transaction(() -> database.newDocument("Person").set("name", "open").set("public", true).set("address", "a").save());
    assertThatThrownBy(() -> database.transaction(
        () -> database.newDocument("Person").set("name", "closed").set("public", false).set("address", "a").save()))
        .isInstanceOf(SecurityException.class).hasMessageContaining("address");
    // an unknown condition hides, as on a read
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Person").set("name", "unknown").set("address", "a").save()))
        .isInstanceOf(SecurityException.class);

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE name IN ['open', 'closed', 'unknown']")).hasSize(1);
  }

  @Test
  void aNewRecordUnderAWhitelistMayCarryOnlyTheGrantedProperties() {
    PolicyTestUser.forDatabase(database).type("Person", ALL,
        "{\"effect\":\"grant\",\"action\":\"readProperty\",\"properties\":[\"name\"]}").bind();

    database.transaction(() -> database.newDocument("Person").set("name", "n3").save());
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Person").set("name", "n4").set("address", "a").save()))
        .isInstanceOf(SecurityException.class).hasMessageContaining("address");
  }

  @Test
  void aValidationErrorAndSizeDoNotRevealTheHiddenValues() {
    database.getSchema().getType("Person").getProperty("copy").setMax("3");
    database.transaction(() -> database.command("sql", "UPDATE Person SET ssn = 'TOPSECRET-1234' WHERE name = 'n1'").close());
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Person SET copy = 'far too long' WHERE name = 'n1'").close()))
        .satisfies(e -> {
          for (Throwable t = e; t != null; t = t.getCause())
            assertThat(String.valueOf(t.getMessage())).doesNotContain("TOPSECRET").doesNotContain("salary");
        });

    final Result r = rows("SELECT @this.size() AS s FROM Person WHERE name = 'n1'").getFirst();
    assertThat((Integer) r.getProperty("s")).isEqualTo(person("n1").getPropertyNames().size());
  }

  @Test
  void aHiddenPropertyFailingItsMaxIsReportedWithoutItsValue() {
    // stored salary=10, then a lowered MAX the record no longer meets: the Java API does not re-check existing records
    database.getSchema().getType("Person").getProperty("salary").setMax("5");
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Person SET name = 'renamed' WHERE name = 'n1'").close()))
        .satisfies(e -> {
          final ValidationException v = validationCause(e);
          assertThat(v.getKind()).isEqualTo(ValidationException.Kind.MAX);
          assertThat(v.getMessage()).contains("Person.salary").contains("failed validation");
          for (Throwable t = e; t != null; t = t.getCause())
            assertThat(String.valueOf(t.getMessage())).doesNotContain("10").doesNotContain("greater");
        });

    PolicyTestUser.unbind(database);
    final Result r = rows("SELECT FROM Person WHERE @rid = " + ridOne).getFirst();
    assertThat((String) r.getProperty("name")).isEqualTo("n1");
    assertThat((Integer) r.getProperty("salary")).isEqualTo(10);
  }

  @Test
  void aHiddenPropertyFailingItsRegexpIsReportedWithoutItsValue() {
    database.transaction(() -> database.command("sql", "UPDATE Person SET ssn = 'SENTINEL-ZQX' WHERE name = 'n1'").close());
    database.getSchema().getType("Person").getProperty("ssn").setRegexp("[0-9]+");
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Person SET name = 'renamed' WHERE name = 'n1'").close()))
        .satisfies(e -> {
          final ValidationException v = validationCause(e);
          assertThat(v.getKind()).isEqualTo(ValidationException.Kind.REGEXP);
          assertThat(v.getMessage()).contains("Person.ssn").contains("failed validation");
          for (Throwable t = e; t != null; t = t.getCause())
            assertThat(String.valueOf(t.getMessage())).doesNotContain("SENTINEL-ZQX").doesNotContain("[0-9]+");
        });

    PolicyTestUser.unbind(database);
    final Result r = rows("SELECT FROM Person WHERE @rid = " + ridOne).getFirst();
    assertThat((String) r.getProperty("name")).isEqualTo("n1");
    assertThat((String) r.getProperty("ssn")).isEqualTo("SENTINEL-ZQX");
  }

  @Test
  void aVisiblePropertyFailingItsRegexpKeepsItsDetailButNotTheHiddenValues() {
    database.transaction(() -> database.command("sql", "UPDATE Person SET ssn = 'SENTINEL-ZQX' WHERE name = 'n1'").close());
    database.getSchema().getType("Person").getProperty("copy").setRegexp("[0-9]+");
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Person SET copy = 'letters' WHERE name = 'n1'").close()))
        .satisfies(e -> {
          final ValidationException v = validationCause(e);
          assertThat(v.getKind()).isEqualTo(ValidationException.Kind.REGEXP);
          assertThat(v.getMessage()).contains("does not match the regular expression").contains("letters");
          for (Throwable t = e; t != null; t = t.getCause())
            assertThat(String.valueOf(t.getMessage())).doesNotContain("SENTINEL-ZQX").doesNotContain("salary");
        });
  }

  private static ValidationException validationCause(final Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause())
      if (t instanceof ValidationException v)
        return v;
    throw new AssertionError("no ValidationException in " + e, e);
  }

  @Test
  void updateContentWithoutTheHiddenPropertyKeepsItsStoredValue() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    database.transaction(() -> database.command("sql", "UPDATE Person CONTENT {\"name\":\"renamed\"} WHERE name = 'n1'").close());

    PolicyTestUser.unbind(database);
    final Result r = rows("SELECT FROM Person WHERE name = 'renamed'").getFirst();
    assertThat((String) r.getProperty("ssn")).isEqualTo("1");
    assertThat((Integer) r.getProperty("salary")).isEqualTo(10);
  }

  @Test
  void aHiddenRecordCannotBeUpdatedOrDeletedByRid() {
    PolicyTestUser.unbind(database);
    final RID n2 = rows("SELECT FROM Person WHERE name = 'n2'").getFirst().getIdentity().get();
    PolicyTestUser.forDatabase(database).type("Person", ALL,
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"public\",\"operator\":\"=\",\"value\":false}}")
        .bind();

    final String target = "#" + n2.getBucketId() + ":" + n2.getPosition();
    try {
      database.transaction(() -> database.command("sql", "UPDATE " + target + " SET name = 'hacked'").close());
    } catch (final RecordNotFoundException ignored) {
      // refused as not found
    }
    try {
      database.transaction(() -> database.command("sql", "DELETE FROM " + target).close());
    } catch (final RecordNotFoundException ignored) {
      // refused as not found
    }
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(n2, true).asDocument().modify().set("name", "hacked").save()))
        .isInstanceOf(RecordNotFoundException.class);
    assertThatThrownBy(() -> database.transaction(() -> database.deleteRecord(database.lookupByRID(n2, false)))).isInstanceOf(
        RecordNotFoundException.class);

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Person WHERE name = 'n2'")).hasSize(1);
    assertThat(rows("SELECT FROM Person WHERE name = 'hacked'")).isEmpty();
  }

  @Test
  void deletingAMaskedIndexedRecordRemovesItsIndexEntry() {
    PolicyTestUser.forDatabase(database).type("Indexed", ALL, DENY_SSN).bind();

    database.transaction(() -> database.command("sql", "DELETE FROM Indexed WHERE name = 'x'").close());

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Indexed WHERE ssn = '1'")).isEmpty();
    assertThat(rows("SELECT FROM Indexed")).hasSize(1);
    // the entry itself is gone, not only hidden by the dangling record behind it being skipped
    assertThat(indexEntries("1")).isZero();
    assertThat(indexEntries("2")).isEqualTo(1);
  }

  @Test
  void aUserWithOnlyPlainAccessHasNoPolicyAndPaysNothing() {
    final PolicyTestUser user = PolicyTestUser.forDatabase(database).type("Person", ALL).bind();
    final int file = database.getSchema().getType("Person").getBuckets(false).getFirst().getFileId();
    assertThat(user.getAccessPolicy(file)).isNull();
    assertThat(user.hasRecordReadPolicies()).isFalse();
    assertThat(person("n1").get("ssn")).isEqualTo("1");
    assertThat(ridOne).isNotNull();
  }

  @Test
  void aHiddenValueDoesNotSurfaceAfterTheUserUpdatedTheRecordInTheSameTransaction() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    database.transaction(() -> {
      // the update queues the record in the transaction: its cache must not hand the stored value back
      database.command("sql", "UPDATE Person SET name = 'renamed' WHERE name = 'n1'").close();

      assertThat((Object) rows("SELECT ssn FROM #" + ridOne.getBucketId() + ":" + ridOne.getPosition()).getFirst().getProperty("ssn"))
          .isNull();
      assertThat(database.lookupByRID(ridOne, true).asDocument().has("ssn")).isFalse();
      assertThat(database.lookupByRID(ridOne, true).asDocument().toJSON().toString()).doesNotContain("ssn");

      // a second update in the same transaction evaluates against the cached copy too
      database.command("sql", "UPDATE Person SET copy = ssn WHERE name = 'renamed'").close();
      try (final ResultSet rs = database.command("sql", "UPDATE Person SET address = 'z' RETURN AFTER WHERE name = 'renamed'")) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          assertThat((Object) r.getProperty("ssn")).isNull();
          assertThat(r.toJSON().toString()).doesNotContain("\"ssn\"");
        }
      }
    });

    PolicyTestUser.unbind(database);
    final Result r = rows("SELECT FROM Person WHERE name = 'renamed'").getFirst();
    assertThat((Object) r.getProperty("copy")).isNull();
    assertThat((String) r.getProperty("ssn")).isEqualTo("1");
    assertThat((String) r.getProperty("address")).isEqualTo("z");
  }

  @Test
  void aVertexWithHiddenPropertiesCannotBeMoved() {
    database.getSchema().createVertexType("VP").createProperty("ssn", Type.STRING);
    database.getSchema().createVertexType("VP2").createProperty("ssn", Type.STRING);
    database.transaction(() -> database.newVertex("VP").set("name", "v").set("ssn", "9").save());
    PolicyTestUser.forDatabase(database).type("VP", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM VP) TO TYPE:VP2").close()))
        .isInstanceOf(SecurityException.class);

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM VP")).hasSize(1);
    assertThat(rows("SELECT FROM VP2")).isEmpty();
    assertThat((String) rows("SELECT FROM VP").getFirst().getProperty("ssn")).isEqualTo("9");
  }

  @Test
  void aFullTextSearchOverAHiddenPropertyIsRefused() {
    final DocumentType docs = database.getSchema().createDocumentType("Docs");
    docs.createProperty("body", Type.STRING);
    docs.createProperty("title", Type.STRING);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "Docs", "body");
    database.transaction(() -> database.newDocument("Docs").set("body", "secret launch codes").set("title", "t").save());
    PolicyTestUser.forDatabase(database).type("Docs", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"body\"]}").bind();

    assertThatThrownBy(() -> rows("SELECT FROM Docs WHERE SEARCH_INDEX('Docs[body]', 'launch') = true"))
        .isInstanceOf(SecurityException.class);
    assertThat(rows("SELECT FROM Docs WHERE title = 't'")).hasSize(1);

    PolicyTestUser.unbind(database);
    assertThat(rows("SELECT FROM Docs WHERE SEARCH_INDEX('Docs[body]', 'launch') = true")).hasSize(1);
  }

  @Test
  void aStaleHandleOfAHiddenRecordCannotBeSavedOrDeleted() {
    final String denyPrivate =
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"public\",\"operator\":\"=\",\"value\":false}}";
    final RID hidden = rows("SELECT FROM Person WHERE name = 'n2'").getFirst().getIdentity().get();

    // a mutable copy taken while the user could read the record is saved after a rule hides it: the write is refused as not found
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument copy = database.lookupByRID(hidden, true).asDocument().modify();
      PolicyTestUser.forDatabase(database).type("Person", ALL, denyPrivate).bind();
      copy.set("name", "hacked").save();
    })).isInstanceOf(RecordNotFoundException.class);
    PolicyTestUser.unbind(database);

    assertThatThrownBy(() -> database.transaction(() -> {
      final Document handle = database.lookupByRID(hidden, true).asDocument();
      PolicyTestUser.forDatabase(database).type("Person", ALL, denyPrivate).bind();
      database.deleteRecord(handle);
    })).isInstanceOf(RecordNotFoundException.class);
    PolicyTestUser.unbind(database);

    assertThat(rows("SELECT FROM Person WHERE name = 'n2'")).hasSize(1);
  }

  @Test
  void copyingAMaskedRecordIsRefusedByTheHelper() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();
    final Document masked = person("n1");
    assertThatThrownBy(() -> SecurityHelper.requireFullyReadable(masked, "copy")).isInstanceOf(SecurityException.class);
    PolicyTestUser.unbind(database);
    SecurityHelper.requireFullyReadable(person("n1"), "copy");
  }
}
