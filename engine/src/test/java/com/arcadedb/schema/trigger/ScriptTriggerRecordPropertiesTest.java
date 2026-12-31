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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The trigger documentation reads and writes the properties of the record as members of the script object: {@code record.email},
 * {@code record.role = "user"}, {@code record["@rid"]}. A JavaScript trigger saw {@code undefined} for all of them and its assignments
 * were silently dropped, so the documented validation trigger rejected every record (or none) and the documented defaults were never set.
 */
class ScriptTriggerRecordPropertiesTest extends TestHelper {
  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE User").close();
    database.command("sql", "CREATE DOCUMENT TYPE Audit").close();
  }

  private void insert(final String sql) {
    database.transaction(() -> database.command("sql", sql).close());
  }

  private Object scalar(final String sql, final String property) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty(property);
    }
  }

  @Test
  void aValidationTriggerFromTheDocumentationSeesTheProperties() {
    database.command("sql", "CREATE TRIGGER validate_email BEFORE CREATE ON TYPE User EXECUTE JAVASCRIPT "
        + "'if (!record.email || !record.email.includes(\"@\")) { throw new Error(\"Invalid email address\"); }'").close();

    insert("INSERT INTO User SET email = 'a@b.c'");
    final Throwable refused = catchThrowable(() -> insert("INSERT INTO User SET email = 'nope'"));

    assertThat(refused).hasMessageContaining("Invalid email address");
    assertThat(database.countType("User", false)).isEqualTo(1);
  }

  @Test
  void aBeforeCreateTriggerCanSetDefaultsByAssignment() {
    database.command("sql", "CREATE TRIGGER set_defaults BEFORE CREATE ON TYPE User EXECUTE JAVASCRIPT "
        + "'record.createdAt = new Date(); if (!record.role) { record.role = \"user\"; } record.level = 3;'").close();

    insert("INSERT INTO User SET name = 'a'");
    insert("INSERT INTO User SET name = 'b', role = 'admin'");

    assertThat(scalar("SELECT role FROM User WHERE name = 'a'", "role")).isEqualTo("user");
    assertThat(scalar("SELECT role FROM User WHERE name = 'b'", "role")).isEqualTo("admin");
    assertThat(scalar("SELECT level FROM User WHERE name = 'a'", "level")).isEqualTo(3);
    assertThat(scalar("SELECT createdAt FROM User WHERE name = 'a'", "createdAt")).isNotNull();
  }

  @Test
  void bracketAccessAttributesAndMethodsOfTheRecordApiWork() {
    database.command("sql", "CREATE TRIGGER audit AFTER CREATE ON TYPE User EXECUTE JAVASCRIPT "
        + "'database.command(\"sql\", \"INSERT INTO Audit SET a = ?, b = ?, c = ?, d = ?, e = ?\", "
        + "record[\"name\"], record.get(\"name\"), record[\"@rid\"].toString(), record[\"@type\"], String(record.missing))'").close();

    insert("INSERT INTO User SET name = 'n'");

    assertThat(scalar("SELECT a FROM Audit", "a")).isEqualTo("n");
    assertThat(scalar("SELECT b FROM Audit", "b")).isEqualTo("n");
    assertThat((String) scalar("SELECT c FROM Audit", "c")).startsWith("#");
    assertThat(scalar("SELECT d FROM Audit", "d")).isEqualTo("User");
    assertThat(scalar("SELECT e FROM Audit", "e")).isEqualTo("undefined");
  }

  /** Creates a trigger whose JavaScript body is written with double quotes only. */
  private void trigger(final String name, final String event, final String type, final String script) {
    database.command("sql", "CREATE TRIGGER " + name + " " + event + " ON TYPE " + type + " EXECUTE JAVASCRIPT '" + script + "'").close();
  }

  /**
   * What a script assigns is stored as Java values. A script object or array kept as the view GraalVM gives of it would stay bound to
   * the context of the trigger: the record is serialized at the commit, outside that context, and after it may have been closed.
   */
  @Test
  void anAssignedObjectOrArrayIsStoredAsACopyThatHoldsNothingOfTheScript() {
    trigger("shape", "BEFORE CREATE", "User",
        "record.tags = [\"a\", \"b\"]; record.meta = {x: 1, ratio: 1.5, on: true, none: null, at: new Date(86400000), inner: {y: [1, [2, 3]]}};");

    database.begin();
    final MutableDocument user = database.newDocument("User").set("name", "a");
    user.save();
    final Object tags = user.get("tags");
    final Object meta = user.get("meta");
    // the trigger and its context are gone before the record is written
    database.command("sql", "DROP TRIGGER shape").close();
    database.commit();

    assertThat(tags).isInstanceOf(ArrayList.class).isEqualTo(List.of("a", "b"));
    assertThat(meta).isInstanceOf(LinkedHashMap.class);

    final Document stored = database.query("sql", "SELECT FROM User").next().toElement();
    assertThat(stored.getList("tags")).isEqualTo(List.of("a", "b"));
    final Map<String, Object> storedMeta = stored.getMap("meta");
    assertThat(storedMeta.get("x")).isEqualTo(1);
    assertThat(storedMeta.get("ratio")).isEqualTo(1.5D);
    assertThat(storedMeta.get("on")).isEqualTo(true);
    assertThat(storedMeta).containsKey("none");
    assertThat(storedMeta.get("none")).isNull();
    assertThat(storedMeta.get("at")).isNotNull().isNotInstanceOf(Map.class);
    assertThat(((Map<?, ?>) storedMeta.get("inner")).get("y")).isEqualTo(List.of(1, List.of(2, 3)));
  }

  @Test
  void aValueThatCannotBeStoredIsRefusedWithTheNameOfTheProperty() {
    trigger("fn", "BEFORE CREATE", "User", "if (record.name == \"fn\") record.callback = function () { return 1; };"
        + " if (record.name == \"loop\") { var o = {}; o.self = o; record.loop = o; }");

    assertThat(catchThrowable(() -> insert("INSERT INTO User SET name = 'fn'"))).hasMessageContaining("callback")
        .hasMessageContaining("a function cannot be stored");
    assertThat(catchThrowable(() -> insert("INSERT INTO User SET name = 'loop'"))).hasMessageContaining("loop")
        .hasMessageContaining("holds itself");
    insert("INSERT INTO User SET name = 'fine'");
    assertThat(database.countType("User", false)).isEqualTo(1);
  }

  @Test
  void deleteRemovesTheProperty() {
    trigger("strip", "BEFORE CREATE", "User", "delete record.secret; delete record.neverThere;");

    insert("INSERT INTO User SET name = 'a', secret = 's'");

    final Document stored = database.query("sql", "SELECT FROM User").next().toElement();
    assertThat(stored.has("secret")).isFalse();
    assertThat(stored.getString("name")).isEqualTo("a");
  }

  @Test
  void aBeforeUpdateTriggerReadsTheOldRecordAndAssignsTheNewOne() {
    trigger("track", "BEFORE UPDATE", "User",
        "if (oldRecord.name != record.name) { record.previous = $oldRecord.name; $record.renames = ($record.renames || 0) + 1; }");

    insert("INSERT INTO User SET name = 'a'");
    insert("UPDATE User SET name = 'b'");
    insert("UPDATE User SET name = 'c'");
    insert("UPDATE User SET age = 3");

    assertThat(scalar("SELECT previous FROM User", "previous")).isEqualTo("b");
    assertThat(scalar("SELECT renames FROM User", "renames")).isEqualTo(2);
    assertThat(scalar("SELECT name FROM User", "name")).isEqualTo("c");
  }

  /** The assignment was dropped in silence when the record was the Java object: a write that changes nothing has to say so. */
  @Test
  void anAssignmentOnTheOldRecordIsRefused() {
    trigger("rewrite", "BEFORE UPDATE", "User", "if (record.name == \"b\") oldRecord.name = \"x\"; else delete oldRecord.name;");
    insert("INSERT INTO User SET name = 'a'");

    final Throwable refused = catchThrowable(() -> insert("UPDATE User SET name = 'b'"));
    final Throwable refusedDelete = catchThrowable(() -> insert("UPDATE User SET name = 'c'"));

    assertThat(refused).hasMessageContaining("Cannot assign property 'name'").hasMessageContaining("read only");
    assertThat(refusedDelete).hasMessageContaining("Cannot delete property 'name'").hasMessageContaining("read only");
    assertThat(scalar("SELECT name FROM User", "name")).isEqualTo("a");
  }

  /**
   * The members that are not properties are the ones the record answers under the host access policy of the context: what the sandbox
   * refuses on the record, and on what the record hands out, is refused through {@code record.<member>} too.
   */
  @Test
  void whatTheSandboxRefusesOnTheRecordStaysRefused() {
    trigger("engines", "BEFORE CREATE", "User",
        "if (record.name == \"engine\") record.getDatabase().getQueryEngine(\"java\").registerFunctions(\"java.lang.Math\");"
            + " if (record.name == \"loader\") record.getClass().getClassLoader();"
            + " if (record.name == \"user\") record.getDatabase().getContext().getCurrentUser();"
            + " if (record.name == \"embedded\") record.address.getClass().getClassLoader();");
    database.command("sql", "CREATE DOCUMENT TYPE Address").close();

    assertThat(catchThrowable(() -> insert("INSERT INTO User SET name = 'engine'"))).hasMessageContaining("registerFunctions");
    assertThat(catchThrowable(() -> insert("INSERT INTO User SET name = 'loader'"))).hasMessageContaining("getClassLoader");
    assertThat(catchThrowable(() -> insert("INSERT INTO User SET name = 'user'"))).hasMessageContaining("getCurrentUser");
    assertThat(catchThrowable(
        () -> insert("INSERT INTO User SET name = 'embedded', address = {\"@type\": \"Address\", \"city\": \"Rome\"}"))).hasMessageContaining(
        "getClassLoader");
    // positive control: the same trigger lets a record through when no refused member is asked
    insert("INSERT INTO User SET name = 'fine'");
    assertThat(database.countType("User", false)).isEqualTo(1);
  }

  /** A script that is not a trigger hands its values to Java methods as it did: only the record of a trigger is read through a proxy. */
  @Test
  void aScriptCommandStillPassesItsValuesToJavaMethods() {
    insert("INSERT INTO User SET name = 'n'");
    final Document user = database.query("sql", "SELECT FROM User").next().toElement();

    // the script runs on a thread of its own: the transaction is the script's
    database.command("js", "database.begin();"
        + " database.command('sql', 'INSERT INTO Audit SET k = ?, ref = ?, n = ?, f = ?, b = ?', 'js', doc, 5, 1.5, true);"
        + " database.newDocument('Audit').set('k', 'set').set('ref', doc).set('n', 7).save();"
        + " database.commit();", Map.of("doc", user)).close();

    assertThat(((Identifiable) scalar("SELECT ref FROM Audit WHERE k = 'js'", "ref")).getIdentity()).isEqualTo(user.getIdentity());
    assertThat(scalar("SELECT n FROM Audit WHERE k = 'js'", "n")).isEqualTo(5);
    assertThat(scalar("SELECT f FROM Audit WHERE k = 'js'", "f")).isEqualTo(1.5D);
    assertThat(scalar("SELECT b FROM Audit WHERE k = 'js'", "b")).isEqualTo(true);
    assertThat(((Identifiable) scalar("SELECT ref FROM Audit WHERE k = 'set'", "ref")).getIdentity()).isEqualTo(user.getIdentity());
    assertThat(scalar("SELECT n FROM Audit WHERE k = 'set'", "n")).isEqualTo(7);
  }

  /** A trigger that is not on an update has no old record: the name is not bound at all. */
  @Test
  void thereIsNoOldRecordOutsideAnUpdate() {
    trigger("kinds", "BEFORE CREATE", "User", "record.old = typeof oldRecord; record.oldDollar = typeof $oldRecord;");

    insert("INSERT INTO User SET name = 'a'");

    assertThat(scalar("SELECT old FROM User", "old")).isEqualTo("undefined");
    assertThat(scalar("SELECT oldDollar FROM User", "oldDollar")).isEqualTo("undefined");
  }

  /** The identity and the type are read as members and are not properties: the record refuses to store one, as it does for set(). */
  @Test
  void anAttributeCannotBeAssigned() {
    trigger("meta", "BEFORE CREATE", "User", "record[\"@rid\"] = \"#1:1\";");

    final Throwable refused = catchThrowable(() -> insert("INSERT INTO User SET name = 'a'"));

    assertThat(refused).hasMessageContaining("@rid").hasMessageContaining("it is record metadata, not a property");
    assertThat(database.countType("User", false)).isZero();
  }

  /** An AFTER trigger is handed the record that was written: what it assigns is neither refused nor stored, as with set(). */
  @Test
  void anAssignmentInAnAfterTriggerDoesNotFailTheWrite() {
    trigger("late", "AFTER CREATE", "User", "record.late = 1;");
    trigger("lateUpdate", "AFTER UPDATE", "User", "record.lateUpdate = 1;");

    insert("INSERT INTO User SET name = 'a'");
    insert("UPDATE User SET name = 'b'");

    final Document stored = database.query("sql", "SELECT FROM User").next().toElement();
    assertThat(stored.getString("name")).isEqualTo("b");
  }

  /** A script hands the record to Java code as before: the method receives the record, never the object the script reads it through. */
  @Test
  void theRecordPassedToAJavaMethodIsTheRecord() {
    database.command("sql", "CREATE VERTEX TYPE Person").close();
    database.command("sql", "CREATE EDGE TYPE Knows").close();
    trigger("link", "AFTER CREATE", "Person",
        // an argument of a statement, a value typed Object, a parameter typed with an interface of the record
        "database.command(\"sql\", \"INSERT INTO Audit SET k = ?, ref = ?\", \"arg\", record);"
            + " database.newDocument(\"Audit\").set(\"k\", \"set\").set(\"ref\", record).save();"
            + " record.asVertex().newEdge(\"Knows\", record);"
            + " database.command(\"sql\", \"INSERT INTO Audit SET k = ?, same = ?\", \"eq\", record.equals(record) && record.getIdentity().equals($record[\"@rid\"]));");

    insert("CREATE VERTEX Person SET name = 'p'");

    final RID person = database.query("sql", "SELECT FROM Person").next().getIdentity().get();
    assertThat(((Identifiable) scalar("SELECT ref FROM Audit WHERE k = 'arg'", "ref")).getIdentity()).isEqualTo(person);
    assertThat(((Identifiable) scalar("SELECT ref FROM Audit WHERE k = 'set'", "ref")).getIdentity()).isEqualTo(person);
    assertThat(scalar("SELECT same FROM Audit WHERE k = 'eq'", "same")).isEqualTo(true);
    assertThat(scalar("SELECT out(\"Knows\").size() AS n FROM Person", "n")).isEqualTo(1);
  }

  /**
   * A property is read before a method of the record API of the same name, the way an own property of a script object hides a method
   * of its prototype: nothing else can be read with the syntax of the documentation. The methods no property is named after stay.
   */
  @Test
  void aPropertyNamedAsAMethodOfTheRecordIsTheProperty() {
    trigger("shadow", "AFTER CREATE", "User",
        "database.command(\"sql\", \"INSERT INTO Audit SET a = ?, b = ?, c = ?, d = ?\", record.size, typeof record.has, record.get(\"name\"), typeof record.toJSON)");

    insert("INSERT INTO User SET name = 'n', size = 7, has = 'yes'");

    assertThat(scalar("SELECT a FROM Audit", "a")).isEqualTo(7);
    assertThat(scalar("SELECT b FROM Audit", "b")).isEqualTo("string");
    assertThat(scalar("SELECT c FROM Audit", "c")).isEqualTo("n");
    assertThat(scalar("SELECT d FROM Audit", "d")).isEqualTo("function");
  }

  /** The properties are what a script enumerates; the attributes and the methods answer by name without being listed. */
  @Test
  void thePropertiesAreTheMembersAScriptEnumerates() {
    trigger("list", "AFTER CREATE", "User",
        "var seen = []; for (var k in record) seen.push(k + \"=\" + record[k]);"
            + " database.command(\"sql\", \"INSERT INTO Audit SET keys = ?, seen = ?, rid = ?, method = ?, unknown = ?, attribute = ?\", "
            + "Object.keys(record).sort().join(\",\"), seen.sort().join(\",\"), \"@rid\" in record, \"get\" in record, \"nope\" in record, "
            + "String(record[\"@nope\"]))");

    insert("INSERT INTO User SET name = 'n', age = 3");

    assertThat(scalar("SELECT keys FROM Audit", "keys")).isEqualTo("age,name");
    assertThat(scalar("SELECT seen FROM Audit", "seen")).isEqualTo("age=3,name=n");
    assertThat(scalar("SELECT rid FROM Audit", "rid")).isEqualTo(true);
    assertThat(scalar("SELECT method FROM Audit", "method")).isEqualTo(true);
    assertThat(scalar("SELECT unknown FROM Audit", "unknown")).isEqualTo(false);
    assertThat(scalar("SELECT attribute FROM Audit", "attribute")).isEqualTo("undefined");
  }

  /** What a property holds reads the way the record does, one level down. */
  @Test
  void anEmbeddedDocumentAndAMapReadByMember() {
    database.command("sql", "CREATE DOCUMENT TYPE Address").close();
    trigger("deep", "AFTER CREATE", "User",
        "database.command(\"sql\", \"INSERT INTO Audit SET city = ?, type = ?, viaGet = ?, x = ?, first = ?\", "
            + "record.address.city, record.address[\"@type\"], record.address.get(\"city\"), record.meta.x, record.tags[0]);"
            + " database.newDocument(\"Audit\").set(\"k\", \"copy\").set(\"address\", record.address).save();");

    insert("INSERT INTO User SET name = 'n', address = {\"@type\": \"Address\", \"city\": \"Rome\"}, meta = {\"x\": 5}, tags = ['t']");

    assertThat(scalar("SELECT city FROM Audit WHERE city IS NOT NULL", "city")).isEqualTo("Rome");
    assertThat(scalar("SELECT type FROM Audit WHERE city IS NOT NULL", "type")).isEqualTo("Address");
    assertThat(scalar("SELECT viaGet FROM Audit WHERE city IS NOT NULL", "viaGet")).isEqualTo("Rome");
    assertThat(scalar("SELECT x FROM Audit WHERE city IS NOT NULL", "x")).isEqualTo(5);
    assertThat(scalar("SELECT first FROM Audit WHERE city IS NOT NULL", "first")).isEqualTo("t");
    assertThat(scalar("SELECT address.city AS city FROM Audit WHERE k = 'copy'", "city")).isEqualTo("Rome");
  }
}
