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
import com.arcadedb.database.MutableEmbeddedDocument;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14767: the DEFAULT values of a document type were applied to a record of that type, never to an embedded document of it. A
 * MANDATORY property with a DEFAULT refused every embedded document that left it out, and an optional one stayed unset. An embedded
 * document created by the write takes the defaults as a record does; one already stored is not touched.
 */
class Issue14767EmbeddedDefaultValuesTest extends TestHelper {
  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE Addr");
    database.command("sql", "CREATE PROPERTY Addr.country STRING (DEFAULT 'IT')");
    database.command("sql", "CREATE PROPERTY Addr.created DATETIME (MANDATORY true, DEFAULT sysdate())");
    database.command("sql", "CREATE PROPERTY Addr.n INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE PROPERTY P.a EMBEDDED OF Addr");
    database.command("sql", "CREATE PROPERTY P.l LIST OF Addr");
    database.command("sql", "CREATE PROPERTY P.m MAP OF Addr");
  }

  @Test
  void embeddedPropertyTakesTheDefaults() {
    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1, a = {\"@type\": \"Addr\"}"));

    final EmbeddedDocument a = (EmbeddedDocument) load(1).get("a");
    assertThat(a.getString("country")).isEqualTo("IT");
    assertThat(a.get("created")).isNotNull();
  }

  @Test
  void listAndMapElementsTakeTheDefaults() {
    database.transaction(() -> database.command("sql",
        "INSERT INTO P CONTENT {\"k\": 2, \"l\": [{\"created\": \"2020-01-01 00:00:00\"}], \"m\": {\"x\": {\"n\": 1}}}"));

    final Document p = load(2);
    final EmbeddedDocument element = (EmbeddedDocument) ((List<?>) p.get("l")).getFirst();
    assertThat(element.getString("country")).isEqualTo("IT");
    final EmbeddedDocument value = (EmbeddedDocument) ((Map<?, ?>) p.get("m")).get("x");
    assertThat(value.getString("country")).isEqualTo("IT");
    assertThat(value.get("created")).isNotNull();
  }

  @Test
  void explicitNullStaysNull() {
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET k = 3, a = {\"@type\": \"Addr\", \"country\": null, \"created\": sysdate()}"));

    final EmbeddedDocument a = (EmbeddedDocument) load(3).get("a");
    assertThat(a.has("country")).isTrue();
    assertThat(a.get("country")).isNull();
  }

  @Test
  void embeddedDocumentCreatedThroughTheJavaApiTakesTheDefaults() {
    database.transaction(() -> {
      final MutableDocument p = database.newDocument("P").set("k", 4);
      final MutableEmbeddedDocument a = p.newEmbeddedDocument("Addr", "a");
      a.set("n", 1);
      p.save();
    });

    final EmbeddedDocument a = (EmbeddedDocument) load(4).get("a");
    assertThat(a.getString("country")).isEqualTo("IT");
    assertThat(a.get("created")).isNotNull();
  }

  @Test
  void storedEmbeddedDocumentIsNotFilledIn() {
    database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 5, a = {\"@type\": \"Addr\", \"n\": 1}"));
    // a default declared after the embedded document was stored
    database.command("sql", "CREATE PROPERTY Addr.zip STRING (DEFAULT 'Z')");

    database.transaction(() -> database.command("sql", "UPDATE P SET k = 6 WHERE k = 5"));
    assertThat(((EmbeddedDocument) load(6).get("a")).has("zip")).isFalse();

    database.transaction(() -> database.command("sql", "UPDATE P SET a.n = 2 WHERE k = 6"));
    final EmbeddedDocument a = (EmbeddedDocument) load(6).get("a");
    assertThat(a.getInteger("n")).isEqualTo(2);
    assertThat(a.has("zip")).isFalse();
  }

  private Document load(final int k) {
    return database.query("sql", "SELECT FROM P WHERE k = ?", k).next().getRecord().get().asDocument();
  }
}
