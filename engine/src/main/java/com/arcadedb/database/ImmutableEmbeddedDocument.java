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

import java.util.Map;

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
  public boolean equals(final Object o) {
    return equals(this, o);
  }

  @Override
  public int hashCode() {
    return hashCode(this);
  }

  static boolean equals(final EmbeddedDocument me, final Object o) {
    if (me == o)
      return true;
    if (!(o instanceof Document))
      return false;
    // A NEW RECORD IS EQUAL TO ITSELF ONLY (ISSUE #14363): COMPARING IT BY CONTENT WOULD MAKE THE EQUALITY ONE-WAY
    if (o instanceof BaseRecord record && record.isAwaitingIdentity())
      return false;
    final Document that = (Document) o;

    final Map<String, Object> propsMap = me.toMap();
    final Map<String, Object> thatMap = that.toMap();
    return propsMap.equals(thatMap);
  }

  static int hashCode(final EmbeddedDocument me) {
    int hash = 0;
    for (final Map.Entry<String, Object> prop : me.toMap().entrySet()) {
      hash += prop.getValue() != null ? prop.getValue().hashCode() : 0;
    }
    return hash;
  }
}
