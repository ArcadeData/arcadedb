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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.utility.RidHashSet;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * The nodes and relationships an openCypher statement has created whose type has a {@code READONLY} property, so that the same
 * statement can finish writing them (issue #14551).
 * <p>
 * A {@code READONLY} property may be given its value when the record is created and never altered afterwards. A {@code SET} of the
 * statement that creates the record is part of creating it, and used to be accepted or refused depending on how it was executed:
 * a {@code SET} whose value reads nothing the clause creates is written with the creation, any other (the value reads the new node,
 * a second {@code SET} clause, a relationship, a type that fills defaults) updates a record the statement has already saved, and the
 * update was refused as an alteration, where SQL {@code INSERT ... SET} and the map form of the pattern accept the same write. The
 * statement's own records are asked here, and saved under {@link DocumentValidator#deferReadonlyChecks}, which is the scope a write
 * that completes the creation of a record already has. A record the statement did not create, or a write of another statement, is an
 * alteration and is refused as before.
 * <p>
 * One instance is held per running <b>statement</b> - {@link #of(CommandContext)} keeps it on the command context - and shared by the
 * bodies of its subqueries through {@link #inherit}. It costs nothing to a statement that creates no such record: a type is looked at
 * once, and only a record of a type with a {@code READONLY} property is remembered, for the length of the statement, in a primitive
 * set ({@link RidHashSet}: about 16 bytes a record, where a {@code HashSet<RID>} costs more than 100 and a bulk {@code CREATE} would
 * hold them all until it ends). Not thread-safe: a statement applies its rows one at a time.
 * <p>
 * A label write gives the node a new record and re-creates each of its relationships with a new RID ({@link LabelReplacements#replace}):
 * the replacement of a record the statement created is the record it is still creating, so {@link #moved} carries the status over.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class CreatedReadonlyRecords {
  private static final String CONTEXT_KEY = "$cypher.createdReadonlyRecords";
  private static final Set<String> NONE   = Set.of();

  // The READONLY properties of each type met, by type name: a type is looked at once per statement
  private Map<String, Set<String>> readonlyByType;
  // The last type asked, which a run of records of one type (the usual CREATE or UNWIND) answers without a lookup
  private DocumentType             lastType;
  private Set<String>              lastReadonly;
  private RidHashSet               created;

  /**
   * The statement's instance, created on first use. A {@code null} context has no statement to share through, so the caller gets a
   * private instance: correct for a single step, only unshared.
   */
  public static CreatedReadonlyRecords of(final CommandContext context) {
    if (context == null)
      return new CreatedReadonlyRecords();
    if (context.getCachedValue(CONTEXT_KEY) instanceof CreatedReadonlyRecords existing)
      return existing;
    final CreatedReadonlyRecords created = new CreatedReadonlyRecords();
    context.setCachedValue(CONTEXT_KEY, created);
    return created;
  }

  /** The statement's instance, or {@code null} when no step of it created a record that has to be remembered: nothing is allocated. */
  public static CreatedReadonlyRecords existing(final CommandContext context) {
    return context != null && context.getCachedValue(CONTEXT_KEY) instanceof CreatedReadonlyRecords existing ? existing : null;
  }

  /**
   * Makes a nested plan's context answer {@link #of} with the enclosing statement's instance, so a record created in the body of a
   * {@code CALL { }} is completed by the outer clauses, and the other way round.
   */
  public static void inherit(final CommandContext inner, final CommandContext outer) {
    if (inner == null || outer == null)
      return;
    inner.setCachedValue(CONTEXT_KEY, of(outer));
  }

  /**
   * Notes that the statement created {@code record}, which has been saved. A record whose type has no {@code READONLY} property is
   * not remembered: nothing about it can be refused.
   */
  public void register(final Document record) {
    final RID rid = record.getIdentity();
    // A RID that addresses no record (a lightweight edge: negative position) has no properties, so nothing about it can be refused
    if (rid == null || rid.getPosition() < 0 || readonlyPropertiesOf(record).isEmpty())
      return;
    if (created == null)
      created = new RidHashSet(16);
    created.add(rid);
  }

  /** Whether the statement created the record {@code rid} names, and its type has a {@code READONLY} property. */
  public boolean contains(final RID rid) {
    return created != null && rid != null && rid.getPosition() >= 0 && created.contains(rid);
  }

  /** Notes that {@code replacement} holds the identity {@code original} had, which a label write gave to another record. */
  public void moved(final RID original, final Document replacement) {
    if (contains(original))
      register(replacement);
  }

  /**
   * Opens the scope in which {@code record}, which the statement created, may be written with values for its {@code READONLY}
   * properties. Close it after the save.
   *
   * @return the scope, or {@code null} when the statement did not create the record, which a try-with-resources skips
   */
  public DocumentValidator.ReadonlyDeferral completing(final MutableDocument record) {
    if (!contains(record.getIdentity()))
      return null;
    final Set<String> readonly = readonlyPropertiesOf(record);
    return readonly.isEmpty() ? null : DocumentValidator.deferReadonlyChecks(record, readonly);
  }

  private Set<String> readonlyPropertiesOf(final Document record) {
    final DocumentType type = record.getType();
    if (type == lastType)
      return lastReadonly;
    if (readonlyByType == null)
      readonlyByType = new HashMap<>(4);
    Set<String> names = readonlyByType.get(type.getName());
    if (names == null) {
      Set<String> found = null;
      for (final Property property : type.getPolymorphicProperties())
        if (property.isReadonly()) {
          if (found == null)
            found = new HashSet<>();
          found.add(property.getName());
        }
      names = found != null ? found : NONE;
      readonlyByType.put(type.getName(), names);
    }
    lastType = type;
    lastReadonly = names;
    return names;
  }
}
