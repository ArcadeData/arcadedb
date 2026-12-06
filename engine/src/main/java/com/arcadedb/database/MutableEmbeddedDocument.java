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

import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.DocumentType;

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
   * Fills in the type's defaults on the properties this document does not carry before validating it, the first time only (issue
   * #14767). An embedded document is validated when its owner is saved, so this is the moment a record create applies the defaults of
   * the record, and the same rule ({@link DocumentType#applyDefaultValues}): a property set to null on purpose stays null. A document
   * read from the stored content of its owner is never filled in: it was created before.
   */
  @Override
  public void validate() throws ValidationException {
    if (defaultsPending) {
      defaultsPending = false;
      type.applyDefaultValues(this);
    }
    super.validate();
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
  public boolean equals(final Object o) {
    return ImmutableEmbeddedDocument.equals(this, o);
  }

  @Override
  public int hashCode() {
    return ImmutableEmbeddedDocument.hashCode(this);
  }
}
