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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14768: READONLY was enforced on a record, never on an embedded document: {@code UPDATE P SET a.code = ...} and
 * {@code UPDATE P REMOVE a.code} changed a READONLY property of an embedded document already stored, while MAX on the same type was
 * enforced. The same holds for an embedded document held in a LIST or a MAP property, and for one nested in another. An embedded
 * document written as a whole new value is a new document, whose READONLY values are its first ones.
 */
class Issue14768EmbeddedReadonlyTest extends TestHelper {
  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE Addr");
    database.command("sql", "CREATE PROPERTY Addr.code STRING (READONLY true)");
    database.command("sql", "CREATE PROPERTY Addr.n INTEGER (MAX 5)");
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE PROPERTY P.a EMBEDDED OF Addr");
    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1, a = {\"@type\": \"Addr\", \"code\": \"c1\", \"n\": 1}"));
  }

  @Test
  void changingAReadonlyPropertyOfAStoredEmbeddedDocumentIsRefused() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P SET a.code = 'c2' WHERE k = 1")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(embedded().getString("code")).isEqualTo("c1");
  }

  @Test
  void removingAReadonlyPropertyOfAStoredEmbeddedDocumentIsRefused() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P REMOVE a.code WHERE k = 1")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
    assertThat(embedded().getString("code")).isEqualTo("c1");
  }

  @Test
  void otherPropertiesOfTheEmbeddedDocumentStayWritable() {
    database.transaction(() -> database.command("sql", "UPDATE P SET a.n = 2 WHERE k = 1"));
    database.transaction(() -> database.command("sql", "UPDATE P SET a.code = 'c1' WHERE k = 1"));

    assertThat(embedded().getInteger("n")).isEqualTo(2);
    assertThat(embedded().getString("code")).isEqualTo("c1");
  }

  @Test
  void aNewEmbeddedDocumentTakesItsFirstValues() {
    database.transaction(() -> database.command("sql", "UPDATE P SET a = {\"@type\": \"Addr\", \"code\": \"c9\"} WHERE k = 1"));
    assertThat(embedded().getString("code")).isEqualTo("c9");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 2, a = {\"@type\": \"Addr\", \"code\": \"x\"}"));
    assertThat(database.query("sql", "SELECT a.code AS c FROM P WHERE k = 2").next().<String>getProperty("c")).isEqualTo("x");
  }

  @Test
  void nestedEmbeddedDocumentIsCheckedToo() {
    database.command("sql", "CREATE DOCUMENT TYPE Inner");
    database.command("sql", "CREATE PROPERTY Inner.z STRING (READONLY true)");
    database.command("sql", "CREATE PROPERTY Addr.inner EMBEDDED OF Inner");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 3, a = {\"@type\": \"Addr\", \"code\": \"c3\", \"inner\": {\"@type\": \"Inner\", \"z\": \"z1\"}}"));

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument p = database.query("sql", "SELECT FROM P WHERE k = 3").next().getRecord().get().asDocument().modify();
      final MutableDocument a = ((EmbeddedDocument) p.get("a")).modify();
      ((EmbeddedDocument) a.get("inner")).modify().set("z", "z2");
      p.save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Inner.z");

    final EmbeddedDocument a = (EmbeddedDocument) database.query("sql", "SELECT FROM P WHERE k = 3").next().getRecord().get().asDocument()
        .get("a");
    assertThat(((EmbeddedDocument) a.get("inner")).getString("z")).isEqualTo("z1");
  }

  @Test
  void aReadonlyPropertyOfAStoredListElementIsRefused() {
    database.command("sql", "CREATE PROPERTY P.l LIST OF Addr");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 4, l = [{\"@type\": \"Addr\", \"code\": \"l1\", \"n\": 1}]"));

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument p = record(4).modify();
      ((EmbeddedDocument) p.getList("l").getFirst()).modify().set("code", "l2");
      p.save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(listElement().getString("code")).isEqualTo("l1");

    database.transaction(() -> {
      final MutableDocument p = record(4).modify();
      ((EmbeddedDocument) p.getList("l").getFirst()).modify().set("n", 3);
      p.save();
    });
    assertThat(listElement().getInteger("n")).isEqualTo(3);
    assertThat(listElement().getString("code")).isEqualTo("l1");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P REMOVE l[0].code WHERE k = 4")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(listElement().getString("code")).isEqualTo("l1");

    database.transaction(() -> database.command("sql", "UPDATE P REMOVE l[0].n WHERE k = 4"));
    assertThat(listElement().has("n")).isFalse();
    assertThat(listElement().getString("code")).isEqualTo("l1");
  }

  @Test
  void aReadonlyPropertyOfAStoredMapValueIsRefused() {
    database.command("sql", "CREATE PROPERTY P.m MAP OF Addr");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 5, m = {\"x\": {\"@type\": \"Addr\", \"code\": \"m1\", \"n\": 1}}"));

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument p = record(5).modify();
      ((EmbeddedDocument) p.getMap("m").get("x")).modify().set("code", "m2");
      p.save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(mapValue().getString("code")).isEqualTo("m1");

    database.transaction(() -> {
      final MutableDocument p = record(5).modify();
      ((EmbeddedDocument) p.getMap("m").get("x")).modify().set("n", 3);
      p.save();
    });
    assertThat(mapValue().getInteger("n")).isEqualTo(3);
    assertThat(mapValue().getString("code")).isEqualTo("m1");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE P REMOVE m['x'].code WHERE k = 5")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("Addr.code").hasMessageContaining("immutable");
    assertThat(mapValue().getString("code")).isEqualTo("m1");

    database.transaction(() -> database.command("sql", "UPDATE P REMOVE m['x'].n WHERE k = 5"));
    assertThat(mapValue().has("n")).isFalse();
    assertThat(mapValue().getString("code")).isEqualTo("m1");
  }

  private Document record(final int k) {
    return database.query("sql", "SELECT FROM P WHERE k = ?", k).next().getRecord().get().asDocument();
  }

  private EmbeddedDocument listElement() {
    final List<?> list = record(4).getList("l");
    return (EmbeddedDocument) list.getFirst();
  }

  private EmbeddedDocument mapValue() {
    final Map<String, Object> map = record(5).getMap("m");
    return (EmbeddedDocument) map.get("x");
  }

  private EmbeddedDocument embedded() {
    return (EmbeddedDocument) database.query("sql", "SELECT FROM P WHERE k = 1").next().getRecord().get().asDocument().get("a");
  }
}
