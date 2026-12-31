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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15280, the follow-up of #14363: a record that never gets a RID (a detached copy of an unsaved document or of an embedded
 * document) used to be equal to any other such record, whatever its type and content, while its hash code was its identity hash
 * code. Such a record is now equal to itself only, unless it is an embedded document or a copy of one, which is equal by content
 * to another one, in both directions and with the same hash code.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RecordWithoutIdentityEqualsTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Note");
    database.getSchema().createDocumentType("Other");
  }

  @Test
  void detachedCopiesOfUnsavedRecordsAreEqualToThemselvesOnly() {
    final DetachedDocument a = database.newDocument("Note").set("n", 1).detach();
    final DetachedDocument b = database.newDocument("Other").set("x", "y").detach();

    assertThat(a.getIdentity()).isNull();
    assertThat(b.getIdentity()).isNull();
    assertThat(a).isEqualTo(a).isNotEqualTo(b);
    assertThat(b).isEqualTo(b).isNotEqualTo(a);
    assertThat(new HashSet<>(List.of(a, b))).hasSize(2);

    // NOT EVEN BY CONTENT: A DOCUMENT THAT WAS NOT SAVED HAS AN IDENTITY OF ITS OWN TO COME, WHICH ITS COPIES DO NOT SHARE
    final MutableDocument unsaved = database.newDocument("Note").set("n", 1);
    final DetachedDocument first = unsaved.detach();
    final DetachedDocument second = unsaved.detach();
    assertThat(first.toMap()).isEqualTo(second.toMap());
    assertThat(first).isNotEqualTo(second);
    assertThat(second).isNotEqualTo(first);
    assertThat(first).isNotEqualTo(unsaved);
    assertThat(unsaved).isNotEqualTo(first);
  }

  @Test
  void aDetachedEmbeddedDocumentIsEqualToItsSourceInBothDirections() {
    final MutableDocument host = database.newDocument("Note");
    final MutableEmbeddedDocument embedded = host.newEmbeddedDocument("Note", "emb");
    embedded.set("n", 1);

    final DetachedDocument detached = embedded.detach();
    assertThat(detached.getIdentity()).isNull();

    assertThat(detached).isEqualTo(embedded).hasSameHashCodeAs(embedded);
    assertThat(embedded).isEqualTo(detached);
    assertThat(new HashSet<>(List.of(embedded, detached))).hasSize(1);
    assertThat(Set.of(embedded).contains(detached)).isTrue();
    assertThat(Set.of(detached).contains(embedded)).isTrue();

    // A COPY OF THE COPY IS STILL A COPY OF AN EMBEDDED DOCUMENT, WITH ITS PROPERTIES (IT USED TO HAVE NONE)
    final DetachedDocument copyOfCopy = detached.detach();
    assertThat(copyOfCopy.getInteger("n")).isEqualTo(1);
    assertThat(detached.propertiesAsMap()).containsExactly(Map.entry("n", 1));
    assertThat(copyOfCopy).isEqualTo(detached).isEqualTo(embedded).hasSameHashCodeAs(embedded);
    assertThat(embedded).isEqualTo(copyOfCopy);

    // ANOTHER CONTENT IS ANOTHER DOCUMENT, IN BOTH DIRECTIONS
    final MutableEmbeddedDocument different = host.newEmbeddedDocument("Note", "different");
    different.set("n", 2);
    final DetachedDocument detachedDifferent = different.detach();
    assertThat(detachedDifferent).isNotEqualTo(detached).isNotEqualTo(embedded);
    assertThat(detached).isNotEqualTo(detachedDifferent).isNotEqualTo(different);
    assertThat(embedded).isNotEqualTo(detachedDifferent);

    // THE SAME PROPERTIES IN ANOTHER TYPE ARE ANOTHER DOCUMENT TOO
    final MutableEmbeddedDocument otherType = host.newEmbeddedDocument("Other", "otherType");
    otherType.set("n", 1);
    assertThat(otherType.detach()).isNotEqualTo(detached);
    assertThat(detached).isNotEqualTo(otherType.detach());
  }

  @Test
  void aStoredEmbeddedDocumentIsEqualToItsDetachedCopyInBothDirections() {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument host = database.newDocument("Note");
      host.newEmbeddedDocument("Note", "emb").set("n", 1).set("s", "text");
      rid[0] = host.save().getIdentity();
    });

    database.transaction(() -> {
      final Document host = database.lookupByRID(rid[0], true).asDocument();
      final EmbeddedDocument stored = (EmbeddedDocument) host.get("emb");
      assertThat(stored).isInstanceOf(ImmutableEmbeddedDocument.class);

      final DetachedDocument detached = stored.detach();
      assertThat(detached).isEqualTo(stored).hasSameHashCodeAs(stored);
      assertThat(stored).isEqualTo(detached);

      // A DETACHED COPY OF THE WHOLE RECORD HOLDS A DETACHED COPY OF THE EMBEDDED DOCUMENT, EQUAL TO IT IN BOTH DIRECTIONS
      final Object nested = host.detach().get("emb");
      assertThat(nested).isInstanceOf(DetachedDocument.class);
      assertThat(nested).isEqualTo(stored).hasSameHashCodeAs(stored);
      assertThat(stored).isEqualTo(nested);
    });
  }

  @Test
  void anEmbeddedCopyAndAnUnsavedDocumentWithTheSameContentAreNotEqualInEitherDirection() {
    final MutableDocument host = database.newDocument("Note");
    final MutableEmbeddedDocument embedded = host.newEmbeddedDocument("Note", "emb");
    embedded.set("n", 1);
    final DetachedDocument detachedEmbedded = embedded.detach();

    final MutableDocument unsaved = database.newDocument("Note").set("n", 1);
    final DetachedDocument detachedUnsaved = unsaved.detach();

    // SAME CONTENT: ONLY WHAT THE RECORDS ARE TELLS THEM APART
    assertThat(detachedEmbedded.toMap()).isEqualTo(unsaved.toMap()).isEqualTo(detachedUnsaved.toMap());

    assertThat(detachedEmbedded).isNotEqualTo(unsaved).isNotEqualTo(detachedUnsaved);
    assertThat(unsaved).isNotEqualTo(detachedEmbedded);
    assertThat(detachedUnsaved).isNotEqualTo(detachedEmbedded).isNotEqualTo(embedded);
    // THE ASYMMETRY OF THE ISSUE: THE EMBEDDED DOCUMENT USED TO COMPARE ITS CONTENT WITH ANY DOCUMENT
    assertThat(embedded).isNotEqualTo(detachedUnsaved);
  }

  @Test
  void binaryValuesOfEmbeddedDocumentsAreComparedByTheirBytes() {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument host = database.newDocument("Note");
      final MutableEmbeddedDocument embedded = host.newEmbeddedDocument("Note", "emb");
      embedded.set("bytes", new byte[] { 1, 2, 3 });
      embedded.set("list", new ArrayList<>(List.of(new byte[] { 4 })));
      embedded.set("map", new HashMap<>(Map.of("k", new byte[] { 5 })));
      rid[0] = host.save().getIdentity();
    });

    database.transaction(() -> {
      final EmbeddedDocument first = (EmbeddedDocument) database.lookupByRID(rid[0], true).asDocument().get("emb");
      final EmbeddedDocument second = (EmbeddedDocument) database.lookupByRID(rid[0], true).asDocument().get("emb");
      // EVERY READ DESERIALIZES ITS OWN ARRAYS
      assertThat(first.get("bytes")).isNotSameAs(second.get("bytes"));

      assertThat(first).isEqualTo(second).hasSameHashCodeAs(second);
      final DetachedDocument a = first.detach();
      final DetachedDocument b = second.detach();
      assertThat(a).isEqualTo(b).hasSameHashCodeAs(b).isEqualTo(second);
      assertThat(second).isEqualTo(a);

      final MutableEmbeddedDocument changed = database.newDocument("Note").newEmbeddedDocument("Note", "emb");
      changed.set("bytes", new byte[] { 1, 2, 4 });
      changed.set("list", List.of(new byte[] { 4 }));
      changed.set("map", Map.of("k", new byte[] { 5 }));
      assertThat(changed).isNotEqualTo(first);
      assertThat(a).isNotEqualTo(changed.detach());
    });
  }

  @Test
  void aDetachedEmbeddedDocumentDoesNotChangeWithItsSource() {
    final MutableDocument host = database.newDocument("Note");
    final MutableEmbeddedDocument embedded = host.newEmbeddedDocument("Note", "emb");
    final List<Object> tags = new ArrayList<>(List.of("a"));
    embedded.set("tags", tags);

    final DetachedDocument detached = embedded.detach();
    final int hashCode = detached.hashCode();
    final Set<DetachedDocument> set = new HashSet<>(List.of(detached));

    embedded.getList("tags").add("b");

    assertThat(detached.getList("tags")).containsExactly("a");
    assertThat(detached.hashCode()).isEqualTo(hashCode);
    assertThat(set.contains(detached)).isTrue();
    assertThat(detached).isNotEqualTo(embedded);
  }

  @Test
  void detachingADocumentLeavesItsEmbeddedDocumentsInPlace() {
    final MutableDocument host = database.newDocument("Note");
    host.set("list", new ArrayList<>());
    host.set("map", new HashMap<>());
    host.newEmbeddedDocument("Note", "list").set("n", 1);
    host.newEmbeddedDocument("Note", "map", "k").set("n", 2);

    final DetachedDocument detached = host.detach();

    assertThat(((List<?>) detached.get("list")).getFirst()).isInstanceOf(DetachedDocument.class);
    assertThat(((Map<?, ?>) detached.get("map")).get("k")).isInstanceOf(DetachedDocument.class);

    // THE SOURCE STILL HOLDS ITS EMBEDDED DOCUMENTS, NOT THE DETACHED COPIES
    assertThat(host.getList("list").getFirst()).isInstanceOf(MutableEmbeddedDocument.class);
    assertThat(host.getMap("map").get("k")).isInstanceOf(MutableEmbeddedDocument.class);
  }
}
