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


import com.arcadedb.database.DocumentValidator.ExistenceConstraint;
import com.arcadedb.database.DocumentValidator.StoredValueConstraints;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.opencypher.query.CypherTypeConstraintCheck;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalProperty;
import com.arcadedb.schema.Property;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Holds the records a transaction is about to commit to the properties and the constraints declared after it saved them (issue #14770):
 * the half of {@link ExistingRecordsCheck} the statement that declared them could not do, because only the thread of the transaction can
 * read what it has not committed. The rule is the one of that check, so a record is accepted here if and only if the declaration would
 * have been accepted over it.
 * <p>
 * Only what was declared since is asked, not the whole schema of the record: its save validated the rest.
 */
final class PendingRecordsCheck {
  /**
   * @param constraints    what the value is held to, its type included when the property itself is new to the transaction
   * @param typeConstraint the openCypher type constraint that declared the property, which is stricter than its declared type (issue
   *                       #15560), or null
   */
  private record Declaration(Property property, long sequence, StoredValueConstraints constraints,
                             CypherTypeConstraintCheck typeConstraint) {
  }

  private final DatabaseInternal                     database;
  private final TransactionContext                   tx;
  private final long                                 sequenceAtBegin;
  // By identity: one entry per type the transaction wrote to, an empty list for one nothing was declared on
  private final Map<DocumentType, List<Declaration>> declarationsByType = new IdentityHashMap<>();

  PendingRecordsCheck(final DatabaseInternal database, final TransactionContext tx, final long sequenceAtBegin) {
    this.database = database;
    this.tx = tx;
    this.sequenceAtBegin = sequenceAtBegin;
  }

  /**
   * @param newRecords      the records the transaction created
   * @param updatedRecords  the updates its commit is going to write, null when there is none
   * @param immediateWrites the records it updated in their pages already, null when there is none
   *
   * @throws ValidationException naming the first violating record
   */
  void requireDeclarations(final TransactionNewRecords newRecords, final Map<RID, Record> updatedRecords,
      final RidHashSet immediateWrites) {
    // Whoever writes a record may not read it, and the record is given to nobody
    IndexMaintenanceReads.runWithoutPermissions(database, () -> {
      for (int i = 0; i < newRecords.size(); i++) {
        final RID rid = newRecords.getIdentity(i);
        if (rid != null && rid.getPosition() >= 0)
          requireOfWrittenRecord(rid, updatedRecords);
      }

      if (immediateWrites != null)
        immediateWrites.forEach((bucketId, position) -> requireOfWrittenRecord(new RID(bucketId, position), updatedRecords));

      if (updatedRecords != null)
        for (final Record record : updatedRecords.values())
          if (record instanceof Document document)
            requireOfUpdate(document);
    });
  }

  /** A record the pages of the transaction hold: the object it was saved from can hold values never saved, or be gone already. */
  private void requireOfWrittenRecord(final RID rid, final Map<RID, Record> updatedRecords) {
    if (tx.isDeletedInTransaction(rid))
      return;
    final List<Declaration> declarations = declarationsOf(database.getSchema().getTypeByBucketId(rid.getBucketId()));
    if (declarations.isEmpty())
      return;

    // An update queued for the commit is what the commit writes over the page
    Document document = updatedRecords != null && updatedRecords.get(rid) instanceof Document queued ? queued : null;
    if (document == null) {
      if (database.getTransactionIfExists() != tx)
        // From underneath another transaction the pages of this one cannot be read: refused rather than committed unchecked
        throw new ConcurrentModificationException("A property of the type of record " + rid
            + " was declared while this transaction was writing it. Please retry the transaction");
      document = read(rid);
    }
    if (document == null)
      return;
    final ValidationException violation = findViolation(document, declarations);
    if (violation != null)
      throw violation;
  }

  private void requireOfUpdate(final Document document) {
    final DocumentType owner = database.getSchema().getTypeByBucketId(document.getIdentity().getBucketId());
    final List<Declaration> declarations = declarationsOf(owner != null ? owner : document.getType());
    if (declarations.isEmpty())
      return;
    final ValidationException violation = findViolation(document, declarations);
    if (violation == null)
      return;

    // An edge attached to a vertex writes the vertex and none of its properties: one the Java schema API declared a constraint over, with
    // no check of the stored records, is as it was. An update that assigned a property is refused, as it would be if it were saved now
    if (document instanceof MutableDocument mutable && !mutable.arePropertiesAssigned()
        && findViolation(((LocalDatabase) database.getEmbedded()).getOriginalDocument(mutable), declarations) != null)
      return;
    throw violation;
  }

  private Document read(final RID rid) {
    try {
      final Binary content = ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getRecordWithoutEvents(rid);
      if (content == null)
        return null;
      final DocumentType type = database.getSchema().getTypeByBucketId(rid.getBucketId());
      return database.getRecordFactory().newImmutableRecord(database, type, rid, content, null) instanceof Document document ?
          document :
          null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  private ValidationException findViolation(final Document document, final List<Declaration> declarations) {
    final long validatedSince = tx.getValidatedSince(document.getIdentity().getBucketId());
    for (final Declaration declaration : declarations) {
      if (declaration.sequence() <= validatedSince)
        continue;

      final Property property = declaration.property();
      final ExistenceConstraint unmet = DocumentValidator.unmetExistenceConstraint(document, property);
      if (unmet != null)
        return refusal(document, property, ExistingRecordsCheck.kindOf(unmet),
            DocumentValidator.describeUnmetExistenceConstraint(document, property), null);
      try {
        DocumentValidator.validateStoredValue(document, property, declaration.constraints());
      } catch (final ValidationException e) {
        return refusal(document, property, e.getKind(), e.getMessage(), e);
      }
      final String notOfTheType = declaration.typeConstraint() != null ? declaration.typeConstraint().violationOf(document) : null;
      if (notOfTheType != null)
        return refusal(document, property, ValidationException.Kind.TYPE, notOfTheType, null);
    }
    return null;
  }

  private static ValidationException refusal(final Document document, final Property property, final ValidationException.Kind kind,
      final String reason, final ValidationException cause) {
    final String message = "Cannot commit the transaction: record " + document.getIdentity() + " violates the property '"
        + document.getTypeName() + "." + property.getName() + "', declared or altered while the transaction was open, " + reason;
    return cause != null ? new ValidationException(kind, message, cause) : new ValidationException(kind, message);
  }

  /** What was declared since the transaction began on the properties the records of {@code type} are held to, inherited ones included. */
  private List<Declaration> declarationsOf(final DocumentType type) {
    if (type == null)
      // the bucket was detached from its type, whose declarations do not reach its records any more
      return List.of();
    List<Declaration> declarations = declarationsByType.get(type);
    if (declarations != null)
      return declarations;

    declarations = List.of();
    for (final Property property : type.getPolymorphicProperties())
      if (property instanceof LocalProperty local) {
        final long sequence = Math.max(local.getDeclaredAt(), local.getConstrainedAt());
        if (sequence <= sequenceAtBegin)
          continue;
        if (declarations.isEmpty())
          declarations = new ArrayList<>(2);
        final boolean declaredSince = local.getDeclaredAt() > sequenceAtBegin;
        declarations.add(new Declaration(property, sequence,
            StoredValueConstraints.of(database, declaredSince, property.getMin(), property.getMax(), property.getRegexp()),
            declaredSince ? CypherTypeConstraintCheck.of(local) : null));
      }
    declarationsByType.put(type, declarations);
    return declarations;
  }
}
