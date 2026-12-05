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
package com.arcadedb.server.http.handler.batch;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonlBatchRecordStreamTest {

  @Test
  void parseVertexWithProperties() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"Person\",\"@id\":\"t1\",\"name\":\"Alice\",\"age\":30}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.kind).isEqualTo(BatchRecord.Kind.VERTEX);
      assertThat(rec.typeName).isEqualTo("Person");
      assertThat(rec.tempId).isEqualTo("t1");
      assertThat(rec.propertyCount).isEqualTo(2);
      assertThat(rec.properties[0]).isEqualTo("name");
      assertThat(rec.properties[1]).isEqualTo("Alice");
      assertThat(rec.properties[2]).isEqualTo("age");
      assertThat(rec.properties[3]).isEqualTo(30);

      assertThat(stream.hasNext()).isFalse();
    }
  }

  @Test
  void parseEdge() throws Exception {
    final String input = "{\"@type\":\"edge\",\"@class\":\"KNOWS\",\"@from\":\"t1\",\"@to\":\"#5:0\",\"since\":2020}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.kind).isEqualTo(BatchRecord.Kind.EDGE);
      assertThat(rec.typeName).isEqualTo("KNOWS");
      assertThat(rec.fromRef).isEqualTo("t1");
      assertThat(rec.toRef).isEqualTo("#5:0");
      assertThat(rec.propertyCount).isEqualTo(1);
      assertThat(rec.properties[0]).isEqualTo("since");
      assertThat(rec.properties[1]).isEqualTo(2020);

      assertThat(stream.hasNext()).isFalse();
    }
  }

  @Test
  void skipBlankLines() throws Exception {
    final String input = "\n{\"@type\":\"vertex\",\"@class\":\"Person\",\"@id\":\"t1\"}\n\n{\"@type\":\"vertex\",\"@class\":\"Person\",\"@id\":\"t2\"}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      assertThat(stream.next().tempId).isEqualTo("t1");

      assertThat(stream.hasNext()).isTrue();
      assertThat(stream.next().tempId).isEqualTo("t2");

      assertThat(stream.hasNext()).isFalse();
    }
  }

  @Test
  void shortTypeAliases() throws Exception {
    final String input = "{\"@type\":\"v\",\"@class\":\"Person\",\"@id\":\"t1\"}\n{\"@type\":\"e\",\"@class\":\"KNOWS\",\"@from\":\"t1\",\"@to\":\"t1\"}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      assertThat(stream.next().kind).isEqualTo(BatchRecord.Kind.VERTEX);
      assertThat(stream.hasNext()).isTrue();
      assertThat(stream.next().kind).isEqualTo(BatchRecord.Kind.EDGE);
      assertThat(stream.hasNext()).isFalse();
    }
  }

  @Test
  void vertexWithoutTempId() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"Person\",\"name\":\"Bob\"}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();
      assertThat(rec.tempId).isNull();
      assertThat(rec.propertyCount).isEqualTo(1);
    }
  }

  @Test
  void unknownTypeThrows() {
    final String input = "{\"@type\":\"unknown\",\"@class\":\"Foo\"}\n";

    assertThatThrownBy(() -> {
      try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
        stream.hasNext();
      }
    }).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown @type");
  }

  @Test
  void lineNumberTracking() throws Exception {
    final String input = "\n\n{\"@type\":\"vertex\",\"@class\":\"Person\",\"@id\":\"t1\"}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      assertThat(stream.getLineNumber()).isEqualTo(3);
    }
  }

  @Test
  void recordIsReused() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"Person\",\"@id\":\"t1\"}\n{\"@type\":\"vertex\",\"@class\":\"Person\",\"@id\":\"t2\"}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      stream.hasNext();
      final BatchRecord rec1 = stream.next();
      stream.hasNext();
      final BatchRecord rec2 = stream.next();
      // Same object reused
      assertThat(rec1).isSameAs(rec2);
    }
  }

  /**
   * Regression for issue #4069: a JSON array property must be exposed as a {@link List},
   * not as a {@code JSONArray} (which is not a {@link java.util.Collection} and so trips
   * up downstream {@code Type.convert} for {@code LIST OF STRING} schema validation).
   */
  @Test
  void parseVertexWithListProperty() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"EntityA\",\"@id\":\"a\",\"names\":[\"FOO\",\"BAR\"]}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.propertyCount).isEqualTo(1);
      assertThat(rec.properties[0]).isEqualTo("names");
      assertThat(rec.properties[1]).isInstanceOf(List.class);
      final List<Object> names = (List<Object>) rec.properties[1];
      assertThat(names).containsExactly("FOO", "BAR");
    }
  }

  /**
   * Sibling regression: nested JSON objects must also be unwrapped to {@link Map} so
   * {@code MutableDocument.set} can route them through the embedded-document path.
   */
  @Test
  void parseVertexWithNestedObjectProperty() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"EntityB\",\"@id\":\"b\",\"meta\":{\"k\":\"v\"}}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.propertyCount).isEqualTo(1);
      assertThat(rec.properties[0]).isEqualTo("meta");
      assertThat(rec.properties[1]).isInstanceOf(Map.class);
      final Map<String, Object> meta = (Map<String, Object>) rec.properties[1];
      assertThat(meta).containsEntry("k", "v");
    }
  }

  // Issue #15232: a bare NaN or Infinity token is read by the lenient JSON reader as the STRING "NaN" or "Infinity", so the line
  // carries a non-finite number as the same typed marker the command route reads ({"$double": "NaN"}, {"$float": ...}).

  @Test
  void parseNonFiniteMarkersAsTheNumbersTheyStandFor() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"V\",\"@id\":\"a\",\"d\":{\"$double\":\"NaN\"},"
        + "\"f\":{\"$float\":\"NegInfinity\"},\"p\":{\"$double\":\"PosInfinity\"},\"ok\":1.5}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.propertyCount).isEqualTo(4);
      assertThat(rec.properties[0]).isEqualTo("d");
      assertThat(rec.properties[1]).isInstanceOf(Double.class);
      assertThat((Double) rec.properties[1]).isNaN();
      assertThat(rec.properties[3]).isInstanceOf(Float.class).isEqualTo(Float.NEGATIVE_INFINITY);
      assertThat(rec.properties[5]).isInstanceOf(Double.class).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat(((Number) rec.properties[7]).doubleValue()).isEqualTo(1.5);
    }
  }

  @Test
  void parseNonFiniteMarkersInAList() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"V\",\"@id\":\"a\","
        + "\"emb\":[1.5,{\"$float\":\"NaN\"},{\"$double\":\"PosInfinity\"},2]}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      final List<Object> emb = (List<Object>) rec.properties[1];
      assertThat(emb).hasSize(4);
      assertThat(((Number) emb.get(0)).doubleValue()).isEqualTo(1.5);
      assertThat(emb.get(1)).isInstanceOf(Float.class);
      assertThat((Float) emb.get(1)).isNaN();
      assertThat(emb.get(2)).isInstanceOf(Double.class).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat(((Number) emb.get(3)).intValue()).isEqualTo(2);
    }
  }

  @Test
  void parseNonFiniteMarkersNestedInMapsAndLists() throws Exception {
    final String input = "{\"@type\":\"vertex\",\"@class\":\"V\",\"@id\":\"a\","
        + "\"m\":{\"x\":{\"$double\":\"NegInfinity\"},\"l\":[[{\"$float\":\"NaN\"}]],\"y\":1}}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      final Map<String, Object> m = (Map<String, Object>) rec.properties[1];
      assertThat(m.get("x")).isInstanceOf(Double.class).isEqualTo(Double.NEGATIVE_INFINITY);
      final List<Object> inner = (List<Object>) ((List<Object>) m.get("l")).get(0);
      assertThat((Float) inner.get(0)).isNaN();
      assertThat(((Number) m.get("y")).intValue()).isEqualTo(1);
    }
  }

  @Test
  void parseNonFiniteMarkerOnAnEdge() throws Exception {
    final String input = "{\"@type\":\"edge\",\"@class\":\"E\",\"@from\":\"a\",\"@to\":\"b\",\"w\":{\"$double\":\"PosInfinity\"}}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.kind).isEqualTo(BatchRecord.Kind.EDGE);
      assertThat(rec.properties[1]).isInstanceOf(Double.class).isEqualTo(Double.POSITIVE_INFINITY);
    }
  }

  @Test
  void aQuotedNonFiniteTextAndAnObjectThatIsNotAMarkerStayAsTheyWere() throws Exception {
    // a STRING property that says "NaN" is text, and an object with a "$double" key among others is data, not a marker
    final String input = "{\"@type\":\"vertex\",\"@class\":\"V\",\"@id\":\"a\",\"s\":\"NaN\","
        + "\"o\":{\"$double\":\"NaN\",\"other\":1}}\n";

    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
      assertThat(stream.hasNext()).isTrue();
      final BatchRecord rec = stream.next();

      assertThat(rec.properties[1]).isEqualTo("NaN");
      final Map<String, Object> o = (Map<String, Object>) rec.properties[3];
      assertThat(o).hasSize(2).containsEntry("$double", "NaN");
    }
  }

  @Test
  void refuseNonFiniteMarkerThatDoesNotDecode() {
    for (final String payload : new String[] { "\"nope\"", "1.5", "null", "[\"NaN\"]", "\"nan\"" }) {
      final String input = "{\"@type\":\"vertex\",\"@class\":\"V\",\"@id\":\"a\",\"d\":{\"$double\":" + payload + "}}\n";

      assertThatThrownBy(() -> {
        try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(toStream(input))) {
          stream.hasNext();
        }
      }).isInstanceOf(IllegalArgumentException.class)
          .isNotInstanceOf(MalformedBatchRecordException.class)
          .hasMessageContaining("line 1")
          .hasMessageContaining("$double");
    }
  }

  private static ByteArrayInputStream toStream(final String s) {
    return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
  }
}
