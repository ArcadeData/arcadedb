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
import com.arcadedb.exception.SchemaException;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A property cannot be declared under a name no record can hold a value under: none, or one of the record metadata names, which
 * every setter refuses and every reader answers with the metadata instead. Any other name is an ordinary property.
 */
class PropertyNameValidationTest extends TestHelper {

  @Test
  void metadataNamesAreRefused() {
    final DocumentType type = database.getSchema().createVertexType("V");
    for (final String name : new String[] { "@rid", "@type", "@cat", "@in", "@out", "@props", "@this" }) {
      assertThatThrownBy(() -> type.createProperty(name, Type.STRING)).isInstanceOf(SchemaException.class)
          .hasMessageContaining("record metadata");
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY V.`" + name + "` STRING")).hasMessageContaining("record metadata");
    }
    assertThat(type.getPropertyNames()).isEmpty();
  }

  @Test
  void emptyAndNullNamesAreRefused() {
    final DocumentType type = database.getSchema().createVertexType("V");
    assertThatThrownBy(() -> type.createProperty("", Type.STRING)).isInstanceOf(SchemaException.class).hasMessageContaining("needs a name");
    assertThatThrownBy(() -> type.createProperty(null, Type.STRING)).isInstanceOf(SchemaException.class).hasMessageContaining("needs a name");
    assertThat(type.getPropertyNames()).isEmpty();
  }

  @Test
  void renameToAMetadataNameIsRefused() {
    final DocumentType type = database.getSchema().createVertexType("V");
    type.createProperty("p", Type.STRING);
    assertThatThrownBy(() -> type.getProperty("p").rename("@rid")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("record metadata");
    assertThat(type.getPropertyNames()).containsExactly("p");
  }

  @Test
  void sqlRenameToAMetadataNameIsRefused() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.p STRING").close();
    for (final String name : new String[] { "@rid", "@type", "@cat", "@in", "@out", "@props", "@this" })
      assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY V.p NAME `" + name + "`")).hasMessageContaining("record metadata");
    assertThat(database.getSchema().getType("V").getPropertyNames()).containsExactly("p");
  }

  @Test
  void renameOfAMissingPropertyReportsItIsMissing() {
    final DocumentType type = database.getSchema().createVertexType("V");
    assertThatThrownBy(() -> type.renameProperty("missing", "@rid")).isInstanceOf(SchemaException.class)
        .hasMessageContaining("does not exist");
  }

  /**
   * A schema an earlier release wrote, with a property declared under a metadata name, still opens with it, and the property can be
   * renamed away, dropped, and its type copied.
   */
  @Test
  void aSchemaThatAlreadyDeclaresAMetadataNameStillOpens() throws Exception {
    database.getSchema().createDocumentType("D").createProperty("p", Type.STRING);
    database.close();

    final Path schemaFile = Path.of(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    final JSONObject schemaJson = new JSONObject(Files.readString(schemaFile));
    final JSONObject properties = schemaJson.getJSONObject("types").getJSONObject("D").getJSONObject("properties");
    properties.put("@rid", new JSONObject(properties.getJSONObject("p").toString()));
    properties.put("@type", new JSONObject(properties.getJSONObject("p").toString()));
    Files.writeString(schemaFile, schemaJson.toString());

    database = factory.open();

    final DocumentType type = database.getSchema().getType("D");
    assertThat(type.getPropertyNames()).containsExactlyInAnyOrder("p", "@rid", "@type");

    // renaming it to itself is a no-op, and the copy of the type leaves the metadata names behind
    assertThat(type.renameProperty("@rid", "@rid").getName()).isEqualTo("@rid");
    database.getSchema().copyType("D", "DCopy", LocalDocumentType.class, 1, 65_536, 1_000);
    assertThat(database.getSchema().getType("DCopy").getPropertyNames()).containsExactly("p");

    type.renameProperty("@rid", "legacyRid");
    database.command("sql", "DROP PROPERTY D.`@type`").close();
    assertThat(type.getPropertyNames()).containsExactlyInAnyOrder("p", "legacyRid");
  }

  @Test
  void otherNamesStayOrdinaryProperties() {
    final DocumentType type = database.getSchema().createVertexType("V");
    type.createProperty("@special", Type.STRING);
    type.createProperty("a b", Type.STRING);
    type.createProperty("a.b", Type.STRING);
    assertThat(type.getPropertyNames()).containsExactlyInAnyOrder("@special", "a b", "a.b");
  }

  @Test
  void edgeEndpointsRemainDeclarableOnAnEdgeType() {
    final DocumentType type = database.getSchema().createEdgeType("E");
    type.createProperty("@out", Type.LINK);
    type.createProperty("@in", Type.LINK);
    assertThat(type.getPropertyNames()).containsExactlyInAnyOrder("@out", "@in");
    database.command("sql", "CREATE EDGE TYPE U UNIQUE").close();
  }
}
