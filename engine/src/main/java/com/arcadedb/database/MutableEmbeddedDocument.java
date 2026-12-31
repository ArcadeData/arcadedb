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

import com.arcadedb.schema.DocumentType;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.UnaryOperator;

public class MutableEmbeddedDocument extends MutableDocument implements EmbeddedDocument {
  private final EmbeddedModifier modifier;
  // #14767: a document created now, not read from its owner's stored content, takes its type's defaults once, when it is first validated
  private       boolean          defaultsPending;

  /**
   * Creation constructor.
   */
  public MutableEmbeddedDocument(final Database db, final DocumentType type, final EmbeddedModifier modifier) {
    super(db, type, null);
    this.modifier = modifier;
    this.defaultsPending = true;
  }

  /**
   * Copy constructor from ImmutableVertex.modify().
   */
  public MutableEmbeddedDocument(final Database db, final DocumentType type, final Binary buffer, final EmbeddedModifier modifier) {
    super(db, type, null, buffer);
    this.modifier = modifier;
  }

  /**
   * A snapshot of {@code source}: a new embedded document of the same database and type, holding each of its properties passed
   * through {@code copyOfValue}, so that no change made in place to {@code source} afterwards reaches it. The properties are taken
   * as stored: no schema conversion runs on them (a value written before a property was declared on the type stays as it is), and
   * no name is filtered out (a non-reserved {@code @}-prefixed property is kept). The copy is detached: it has no owner, so it is
   * only read, never saved or reloaded.
   */
  public static MutableEmbeddedDocument detachedCopyOf(final EmbeddedDocument source, final UnaryOperator<Object> copyOfValue) {
    final MutableEmbeddedDocument copy = new MutableEmbeddedDocument(source.getDatabase(), source.getType(), null);
    final Map<String, Object> properties = source.toMap(false);
    final Map<String, Object> copied = new LinkedHashMap<>(properties.size());
    for (final Map.Entry<String, Object> entry : properties.entrySet())
      copied.put(entry.getKey(), copyOfValue.apply(entry.getValue()));
    copy.map = copied;
    // a copy of a document that exists already, never validated as part of an owner's save: no defaults to take
    copy.defaultsPending = false;
    return copy;
  }

  /**
   * Fills in the type's defaults on the properties this document does not carry, the first time only (issue #14767). Called by
   * {@link DocumentValidator} right before it validates the embedded document as part of its owner's save, the moment a record
   * create applies the defaults of the record, with the same rule ({@link DocumentType#applyDefaultValues}): a property set to null
   * on purpose stays null. A document read from the stored content of its owner is never filled in: it was created before. Kept out
   * of {@link #validate()}, which stays a check that changes nothing, as it is for a record.
   */
  void applyDefaultValuesOnCreation() {
    if (defaultsPending) {
      defaultsPending = false;
      useCurrentType();
      type.applyDefaultValues(this);
    }
  }

  @Override
  public MutableEmbeddedDocument save() {
    ((MutableDocument) modifier.getOwner()).save();
    return this;
  }

  @Override
  public MutableEmbeddedDocument save(final String bucketName) {
    ((MutableDocument) modifier.getOwner()).save(bucketName);
    return this;
  }

  @Override
  public boolean saveReportingVeto() {
    return ((MutableDocument) modifier.getOwner()).saveReportingVeto();
  }

  @Override
  public boolean saveReportingVeto(final String bucketName) {
    return ((MutableDocument) modifier.getOwner()).saveReportingVeto(bucketName);
  }

  @Override
  public void reload() {
    modifier.getOwner().reload();
  }

  @Override
  public MutableEmbeddedDocument modify() {
    return this;
  }

  @Override
  public byte getRecordType() {
    return EmbeddedDocument.RECORD_TYPE;
  }

  @Override
  protected boolean isEmbeddedContent() {
    return true;
  }

  @Override
  public boolean equals(final Object o) {
    return ImmutableEmbeddedDocument.equals(this, o);
  }

  @Override
  public int hashCode() {
    return ImmutableEmbeddedDocument.contentHashCode(this);
  }
}
