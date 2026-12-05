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
import org.junit.jupiter.api.Test;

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
