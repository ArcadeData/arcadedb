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

import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.schema.DocumentType;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class ImmutableEmbeddedDocument extends ImmutableDocument implements EmbeddedDocument {
  private final EmbeddedModifier modifier;

  protected ImmutableEmbeddedDocument(final Database database, final DocumentType type, final Binary buffer, final EmbeddedModifier owner) {
    super(database, type, null, buffer);
    this.modifier = owner;
  }

  @Override
  public byte getRecordType() {
    return EmbeddedDocument.RECORD_TYPE;
  }

  public  MutableEmbeddedDocument modify() {
    if (modifier == null)
      throw new DatabaseOperationException("Cannot modify a detached embedded record");

    modifier.getOwner().modify();
    final EmbeddedDocument mostRecent = modifier.getEmbeddedDocument(this);
    if (mostRecent == null)
      throw new DatabaseOperationException("Cannot modify an embedded record that its owner no longer holds");

    if (mostRecent == this) {
      // CURRENT RECORD IS THE MOST RECENT IN TX, CREATE A MUTABLE DOC, REPLACE ITSELF IN THE OWNER DOCUMENT AND RETURN IT
      checkForLazyLoading();
      final Binary content = requireBuffer("modify");
      content.rewind();
      final MutableEmbeddedDocument newRecord = new MutableEmbeddedDocument(database, type, content.copyOfContent(), modifier);
      modifier.setEmbeddedDocument(this, newRecord);
      return newRecord;
    } else if (mostRecent instanceof MutableEmbeddedDocument document) {
      // A MUTABLE VERSION IS ALREADY ATTACHED TO THE OWNER, USE THIS
      return document;
    }

    // NEWEST IMMUTABLE VERSION, DELEGATE THE MODIFY TO THIS
    return (MutableEmbeddedDocument) mostRecent.modify();
  }

  @Override
  protected boolean isEmbeddedContent() {
    return true;
  }

  @Override
  public boolean equals(final Object o) {
    return equals(this, o);
  }

  @Override
  public int hashCode() {
    return contentHashCode(this);
  }

  static boolean equals(final EmbeddedDocument me, final Object o) {
    if (me == o)
      return true;
    // ONLY ANOTHER EMBEDDED DOCUMENT, OR A COPY OF ONE, IS COMPARED BY CONTENT (ISSUE #15280): ANY OTHER RECORD IS EQUAL BY IDENTITY, SO
    // COMPARING ITS CONTENT HERE WOULD MAKE THE EQUALITY ONE-WAY (A NEW RECORD, #14363, OR A DETACHED COPY OF A RECORD NEVER SAVED)
    if (!(o instanceof BaseRecord record) || !record.isEmbeddedContent())
      return false;
    return sameContent(me, (Document) record);
  }

  /**
   * The content equality of two documents with no identity: same type, same properties. An array value (a BINARY property is a
   * {@code byte[]}) is compared by its items, in a list or a map too: two reads of one embedded document hold two arrays.
   */
  static boolean sameContent(final Document me, final Document that) {
    return sameValue(me.toMap(), that.toMap());
  }

  /**
   * The hash code that goes with {@link #sameContent(Document, Document)}.
   */
  static int contentHashCode(final Document me) {
    int hash = 0;
    for (final Object value : me.toMap().values())
      hash += valueHashCode(value);
    return hash;
  }

  private static boolean sameValue(final Object a, final Object b) {
    if (a == b)
      return true;
    if (a instanceof List<?> listA && b instanceof List<?> listB) {
      final int size = listA.size();
      if (size != listB.size())
        return false;
      for (int i = 0; i < size; i++)
        if (!sameValue(listA.get(i), listB.get(i)))
          return false;
      return true;
    }
    if (a instanceof Map<?, ?> mapA && b instanceof Map<?, ?> mapB) {
      if (mapA.size() != mapB.size())
        return false;
      for (final Map.Entry<?, ?> entry : mapA.entrySet()) {
        final Object other = mapB.get(entry.getKey());
        if (other == null && !mapB.containsKey(entry.getKey()))
          return false;
        if (!sameValue(entry.getValue(), other))
          return false;
      }
      return true;
    }
    // Objects.deepEquals: equals() for a scalar, item by item for an array
    return Objects.deepEquals(a, b);
  }

  private static int valueHashCode(final Object value) {
    if (value == null)
      return 0;
    if (value instanceof List<?> list) {
      int hash = 1;
      for (final Object item : list)
        hash = 31 * hash + valueHashCode(item);
      return hash;
    }
    if (value instanceof Map<?, ?> map) {
      int hash = 0;
      for (final Map.Entry<?, ?> entry : map.entrySet())
        hash += Objects.hashCode(entry.getKey()) ^ valueHashCode(entry.getValue());
      return hash;
    }
    if (value.getClass().isArray())
      // THE ITEMS OF THE ARRAY, AS Objects.deepEquals() COMPARES THEM
      return Arrays.deepHashCode(new Object[] { value });
    return value.hashCode();
  }
}
