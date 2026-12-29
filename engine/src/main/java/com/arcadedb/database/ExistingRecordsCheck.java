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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.TimeSeriesColumnConstraints;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.TimeBoundRegex;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Refuses to declare a constraint over records that already violate it (#8943, #9112). A record written before the
 * constraint stays legal, yet it can no longer take any update, and the planners trust MANDATORY + NOTNULL to mean "an
 * index on the property holds every record", so such a record silently vanishes from an index-ordered read.
 * <p>
 * Each check reads the whole type, polymorphically, and stops at the first offender, naming its RID. CREATE
 * PROPERTY and ALTER PROPERTY run it under the write lock that publishes the declaration, so no transaction commits between the two, and
 * the records of a transaction still open, which only its own thread can read, are checked by its commit ({@link PendingRecordsCheck},
 * issue #14770). The Java schema API ({@code Property.setMandatory()}) does not check the records already committed.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class ExistingRecordsCheck {
  private ExistingRecordsCheck() {
  }

  /**
   * @param mandatory true when MANDATORY is about to be declared
   * @param notNull   true when NOTNULL is about to be declared
   */
  public static void requireExistence(final Database db, final DocumentType type, final String propertyName,
      final boolean mandatory, final boolean notNull) {
    requireExistence(db, type, new String[] { propertyName }, mandatory, notNull);
  }

  /**
   * The same check for several properties in ONE pass over the type (a composite NODE KEY).
   */
  public static void requireExistence(final Database db, final DocumentType type, final String[] propertyNames,
      final boolean mandatory, final boolean notNull) {
    if (propertyNames.length == 0)
      return;
    if (type instanceof LocalTimeSeriesType tsType) {
      // null when neither flag is being declared: nothing is required of the samples then
      final ValidationException.Kind requiredBy = mandatory ? ValidationException.Kind.MANDATORY :
          notNull ? ValidationException.Kind.NOT_NULL : null;
      final String what = mandatory ? "MANDATORY" : "NOTNULL";
      for (final String propertyName : propertyNames)
        requireSamples(db, tsType, propertyName, requiredBy, null, null, null, what);
      return;
    }
    final Iterator<Record> records = db.iterateType(type.getName(), true);
    while (records.hasNext()) {
      if (!(records.next() instanceof Document document))
        continue;
      for (final String propertyName : propertyNames) {
        final DocumentValidator.ExistenceConstraint unmet = DocumentValidator.unmetExistenceConstraint(document, propertyName,
            mandatory, notNull);
        if (unmet != null)
          // a refusal of the declaration for the data it would leave violating it, the type a write refused by the same constraint
          // has: HTTP answers it as the caller's request, not as a server fault (issue #12037)
          throw new ValidationException(kindOf(unmet),
              "Cannot set " + (unmet == DocumentValidator.ExistenceConstraint.MANDATORY ? "MANDATORY" : "NOTNULL") + ": record "
                  + document.getIdentity() + " violates it, " + DocumentValidator.describeUnmetExistenceConstraint(document, propertyName,
                  unmet) + ". Fix or delete the non-conforming records first");
      }
    }
  }

  /**
   * @param what what is being declared, for the message (e.g. {@code "MAX 20"} or {@code "property"})
   */
  public static void requireValues(final Database db, final DocumentType type, final Property property,
      final DocumentValidator.StoredValueConstraints constraints, final String what) {
    if (type instanceof LocalTimeSeriesType tsType) {
      requireSamples(db, tsType, property.getName(), null, constraints.min(), constraints.max(), constraints.regexp(), what);
      return;
    }
    final Iterator<Record> records = db.iterateType(type.getName(), true);
    while (records.hasNext()) {
      if (!(records.next() instanceof Document document))
        continue;
      try {
        DocumentValidator.validateStoredValue(document, property, constraints);
      } catch (final ValidationException e) {
        throw new ValidationException(e.getKind(),
            "Cannot set " + what + ": record " + document.getIdentity() + " violates it, " + e.getMessage()
                + ". Fix or delete the non-conforming records first", e);
      }
    }
  }

  /**
   * The whole declaration of a property just created: existence flags, declared type, MIN, MAX and REGEXP, in one pass over
   * the type.
   */
  public static void requireDeclaration(final Database db, final DocumentType type, final Property property) {
    requireDeclaration(db, type, property, "Cannot create property '" + type.getName() + "." + property.getName() + "'",
        "Fix or delete the non-conforming records first");
  }

  /**
   * The declaration a rename moves to the new name, held to what the records store under it (issue #12930). A rename relabels the
   * schema and leaves every value under the old name (#7589), so a MANDATORY property of a type with records, or a constraint a
   * value already stored under the new name breaks, would leave records violating it, each of them refused at its next update.
   *
   * @param renamed the property as it would be after the rename, carrying the new name and every constraint of the old one. Asked
   *                before the rename changes anything, so it must be a copy that did not register the new name in the dictionary
   *                (a commit of its own that a refusal would leave behind, issues #12958, #13092)
   */
  public static void requireRename(final Database db, final DocumentType type, final String oldName, final Property renamed) {
    requireDeclaration(db, type, renamed, "Cannot rename property '" + type.getName() + "." + oldName + "' to '" + renamed.getName() + "'",
        "A rename leaves the values under '" + oldName + "': copy them first (UPDATE `" + type.getName() + "` SET `" + renamed.getName()
            + "` = `" + oldName + "`), or fix or delete the non-conforming records");
  }

  /**
   * Pre-flight validation for eager {@code ALTER PROPERTY <type>.<old> RENAME <new>} (issue #7648). Checks:
   * <ol>
   *   <li>For every type in {@code rewriteTypes}: removing {@code oldName} does not violate any retained MANDATORY
   *       declaration of {@code oldName} (including via diamond inheritance), and every record's effective post-rewrite
   *       value for {@code newName} satisfies every destination declaration governing {@code newName} on that type
   *       (both {@code renamed} when not shadowed and any pre-existing declaration on that subtype).</li>
   *   <li>For every excluded subtype in {@code excludedTypes} (which declared its own {@code oldName} and therefore
   *       will not have its records rewritten): if {@code renamed} is not shadowed on every path from that subtype to
   *       {@code ownerType}, its existing records already satisfy {@code renamed} on their stored {@code newName}.</li>
   * </ol>
   * Runs before any schema or record mutation.
   */
  public static void requireEagerRename(final Database db, final DocumentType ownerType,
      final Collection<? extends DocumentType> rewriteTypes, final Collection<? extends DocumentType> excludedTypes,
      final String oldName, final Property renamed) {
    final String refused = "Cannot rename property '" + ownerType.getName() + "." + oldName + "' to '" + renamed.getName() + "'";
    final String remedy = "Fix or delete the non-conforming records before renaming";
    final String newName = renamed.getName();
    final DocumentValidator.StoredValueConstraints renamedConstraints = DocumentValidator.StoredValueConstraints.of(db, renamed);
    final boolean renamedCheckable = renamed.isMandatory() || renamed.isNotNull() || renamedConstraints.canBeViolatedOn(renamed);

    for (final DocumentType targetType : rewriteTypes) {
      final DocumentType mandatoryOldOwner = findRetainedMandatoryOwner(targetType, ownerType, oldName);
      final List<Property> destProps = new ArrayList<>();
      final List<DocumentValidator.StoredValueConstraints> destConstraints = new ArrayList<>();

      for (final Property existing : targetType.getPolymorphicProperties()) {
        if (!newName.equals(existing.getName()))
          continue;
        final DocumentValidator.StoredValueConstraints c = DocumentValidator.StoredValueConstraints.of(db, existing);
        if (existing.isMandatory() || existing.isNotNull() || c.canBeViolatedOn(existing)) {
          destProps.add(existing);
          destConstraints.add(c);
        }
      }
      if (renamedCheckable && (targetType == ownerType || !redeclaredOnEveryPath(targetType, ownerType, newName))) {
        destProps.add(renamed);
        destConstraints.add(renamedConstraints);
      }

      if (mandatoryOldOwner == null && destProps.isEmpty())
        continue;

      for (final Bucket bucket : targetType.getBuckets(false)) {
        final Iterator<Record> records = db.iterateBucket(bucket.getName());
        while (records.hasNext()) {
          if (!(records.next() instanceof Document document))
            continue;
          if (mandatoryOldOwner != null)
            throw new ValidationException(ValidationException.Kind.MANDATORY,
                refusal(refused, document, "removing '" + oldName + "' would violate mandatory supertype property '"
                    + mandatoryOldOwner.getName() + "." + oldName + "'", remedy));
          if (destProps.isEmpty())
            continue;
          final boolean hasOld = document.has(oldName);
          final boolean effectiveHas = hasOld || document.has(newName);
          final Object effectiveVal = hasOld ? document.get(oldName) : document.get(newName);
          for (int i = 0; i < destProps.size(); i++) {
            final Property dest = destProps.get(i);
            if (dest.isMandatory() && !effectiveHas)
              throw new ValidationException(ValidationException.Kind.MANDATORY,
                  refusal(refused, document, "The property '" + dest.getName() + "' is mandatory, but not found on record: " + document,
                      remedy));
            if (dest.isNotNull() && effectiveHas && effectiveVal == null)
              throw new ValidationException(ValidationException.Kind.NOT_NULL,
                  refusal(refused, document, "The property '" + dest.getName() + "' cannot be null, record: " + document, remedy));
            if (effectiveVal != null) {
              try {
                DocumentValidator.validateStoredValue(document, dest, destConstraints.get(i), effectiveVal);
              } catch (final ValidationException e) {
                throw new ValidationException(e.getKind(), refusal(refused, document, e.getMessage(), remedy), e);
              }
            }
          }
        }
      }
    }

    if (!renamedCheckable || excludedTypes.isEmpty())
      return;

    for (final DocumentType excludedType : excludedTypes) {
      if (redeclaredOnEveryPath(excludedType, ownerType, newName))
        continue;
      for (final Bucket bucket : excludedType.getBuckets(false)) {
        final Iterator<Record> records = db.iterateBucket(bucket.getName());
        while (records.hasNext()) {
          if (!(records.next() instanceof Document document))
            continue;
          final DocumentValidator.ExistenceConstraint unmet = DocumentValidator.unmetExistenceConstraint(document, renamed);
          if (unmet != null)
            throw new ValidationException(kindOf(unmet),
                refusal(refused, document, DocumentValidator.describeUnmetExistenceConstraint(document, renamed), remedy));
          try {
            DocumentValidator.validateStoredValue(document, renamed, renamedConstraints);
          } catch (final ValidationException e) {
            throw new ValidationException(e.getKind(), refusal(refused, document, e.getMessage(), remedy), e);
          }
        }
      }
    }
  }

  /**
   * Pre-flight validation for eager {@code DROP PROPERTY <type>.<prop> SYNC} (issue #7648). Refuses before mutating
   * records or schema if removing {@code propertyName} from existing records of any type in {@code rewriteTypes}
   * would violate a retained MANDATORY declaration inherited from a supertype (including via diamond inheritance).
   */
  public static void requireEagerDrop(final Database db, final DocumentType ownerType,
      final Collection<? extends DocumentType> rewriteTypes, final String propertyName) {
    final String refused = "Cannot drop property '" + ownerType.getName() + "." + propertyName + "' with SYNC";
    for (final DocumentType targetType : rewriteTypes) {
      final DocumentType mandatoryOwner = findRetainedMandatoryOwner(targetType, ownerType, propertyName);
      if (mandatoryOwner == null)
        continue;
      final String remedy = "Drop the mandatory constraint on '" + mandatoryOwner.getName() + "." + propertyName
          + "' first, or use metadata-only DROP PROPERTY without SYNC";
      for (final Bucket bucket : targetType.getBuckets(false)) {
        final Iterator<Record> records = db.iterateBucket(bucket.getName());
        while (records.hasNext()) {
          if (!(records.next() instanceof Document document))
            continue;
          throw new ValidationException(ValidationException.Kind.MANDATORY,
              refusal(refused, document, "removing '" + propertyName + "' would violate mandatory supertype property '"
                  + mandatoryOwner.getName() + "." + propertyName + "'", remedy));
        }
      }
    }
  }

  /**
   * Finds any supertype of {@code start} (other than {@code excludedOwner}) whose unshadowed declaration of
   * {@code propertyName} is MANDATORY. Handles both direct shadowing by {@code excludedOwner} and diamond inheritance.
   */
  private static DocumentType findRetainedMandatoryOwner(final DocumentType start, final DocumentType excludedOwner,
      final String propertyName) {
    final Set<DocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<DocumentType> stack = new ArrayDeque<>();
    stack.push(start);
    visited.add(start);
    while (!stack.isEmpty()) {
      final DocumentType current = stack.pop();
      if (current != excludedOwner) {
        final Property own = current.getPropertyIfExists(propertyName);
        if (own != null) {
          if (own.isMandatory())
            return current;
          continue;
        }
      }
      for (final DocumentType superType : current.getSuperTypes())
        if (visited.add(superType))
          stack.push(superType);
    }
    return null;
  }

  private static void requireDeclaration(final Database db, final DocumentType type, final Property property, final String refused,
      final String remedy) {
    final DocumentValidator.StoredValueConstraints constraints = DocumentValidator.StoredValueConstraints.of(db, property);
    // Nothing a stored record holds can violate this declaration (e.g. a BINARY with no flags): skip the full read
    if (!property.isMandatory() && !property.isNotNull() && !constraints.canBeViolatedOn(property))
      return;

    final Iterator<Record> records = db.iterateType(type.getName(), true);
    while (records.hasNext()) {
      if (!(records.next() instanceof Document document))
        continue;
      final DocumentValidator.ExistenceConstraint unmet = DocumentValidator.unmetExistenceConstraint(document, property);
      if (unmet != null)
        throw new ValidationException(kindOf(unmet),
            refusal(refused, document, DocumentValidator.describeUnmetExistenceConstraint(document, property), remedy));
      try {
        DocumentValidator.validateStoredValue(document, property, constraints);
      } catch (final ValidationException e) {
        throw new ValidationException(e.getKind(), refusal(refused, document, e.getMessage(), remedy), e);
      }
    }
  }

  /**
   * The declarations a type is about to inherit from a new super type, held against its stored records and those of its sub types
   * (issue #12030): {@code ALTER TYPE T SUPERTYPE +S} accepted a super type whose MANDATORY, NOTNULL, MIN, MAX, REGEXP or declared type
   * the stored records of {@code T} violate, and every later write to them failed. One pass over the type, polymorphically, that stops
   * at the first record violating any of {@code properties} and names it, as the other checks of this class do: the scan runs under the
   * write lock of the schema change, so it must not pay for every offender of a type whose records all violate.
   * <p>
   * A record is passed over for a declaration its type already sees (the very declaration, compared by identity: an equal one inherited
   * from another super type is a constraint of its own, #14766), and for one whose name a type between it and {@code type} redeclares
   * on every path up, whose declaration keeps governing it. That is what the write path will validate once the link holds, see
   * {@link DocumentType#getPolymorphicProperties()}.
   *
   * @param superTypeName the super type about to be linked, for the message
   * @param properties    the properties of the super type the type does not see yet
   *
   * @throws ValidationException naming the first violating record
   */
  public static void requireInheritedDeclarations(final Database db, final DocumentType type, final String superTypeName,
      final List<Property> properties) {
    final Property[] checked = new Property[properties.size()];
    final DocumentValidator.StoredValueConstraints[] constraints = new DocumentValidator.StoredValueConstraints[checked.length];
    int count = 0;
    for (final Property property : properties) {
      final DocumentValidator.StoredValueConstraints c = DocumentValidator.StoredValueConstraints.of(db, property);
      // Nothing a stored record holds can violate this declaration (e.g. a plain LINK with no flags)
      if (!property.isMandatory() && !property.isNotNull() && !c.canBeViolatedOn(property))
        continue;
      checked[count] = property;
      constraints[count++] = c;
    }
    if (count == 0)
      return;

    // What a record type sees is asked once per type, not per record: the records come bucket by bucket, so a run of records shares it
    final boolean[] seen = new boolean[count];
    DocumentType seenBy = null;
    final Iterator<Record> records = db.iterateType(type.getName(), true);
    while (records.hasNext()) {
      if (!(records.next() instanceof Document document))
        continue;

      final DocumentType recordType = document.getType();
      if (recordType != seenBy) {
        final Set<Property> visible = Collections.newSetFromMap(new IdentityHashMap<>());
        visible.addAll(recordType.getPolymorphicProperties());
        for (int i = 0; i < count; i++)
          seen[i] = visible.contains(checked[i]) || redeclaredOnEveryPath(recordType, type, checked[i].getName());
        seenBy = recordType;
      }

      for (int i = 0; i < count; i++) {
        if (seen[i])
          continue;

        final Property property = checked[i];
        final DocumentValidator.ExistenceConstraint unmet = DocumentValidator.unmetExistenceConstraint(document, property);
        if (unmet != null)
          throw new ValidationException(kindOf(unmet),
              inheritRefusal(type, superTypeName, document, DocumentValidator.describeUnmetExistenceConstraint(document, property)));
        try {
          DocumentValidator.validateStoredValue(document, property, constraints[i]);
        } catch (final ValidationException e) {
          throw new ValidationException(e.getKind(), inheritRefusal(type, superTypeName, document, e.getMessage()));
        }
      }
    }
  }

  /** The text of the refusal of a change, from the first stored record that violates a declaration it would be held to afterwards. */
  @FunctionalInterface
  public interface RefusalMessage {
    /**
     * @param document the first violating record
     * @param violated the declaration it violates
     * @param reason   what it violates, as the write path says it
     */
    String of(Document document, Property violated, String reason);
  }

  /**
   * The declarations the records of {@code type} would start being held to if a schema change were made, held against its stored
   * records (issue #13177): the declaration a property of the type shadowed, once the property is dropped or renamed, or the link that
   * makes it shadow is severed. A write to a record that violates a declaration it is held to fails whatever it touches, so the change
   * is refused instead, as the change that declares the same constraint over those records is (#8943, #9112, #12030).
   * <p>
   * Only the records of {@code type} itself, not of its sub types: the caller asks each type below it for the declarations of its own,
   * which differ with what the sub type declares itself. Stops at the first record violating any of {@code properties}.
   *
   * @param properties the declarations the records of {@code type} are not held to now
   * @param message    builds the refusal for the first violating record
   *
   * @throws ValidationException naming the first violating record
   */
  public static void requireDeclarationsHeld(final Database db, final DocumentType type, final Collection<Property> properties,
      final RefusalMessage message) {
    final Property[] checked = new Property[properties.size()];
    final DocumentValidator.StoredValueConstraints[] constraints = new DocumentValidator.StoredValueConstraints[checked.length];
    int count = 0;
    for (final Property property : properties) {
      final DocumentValidator.StoredValueConstraints c = DocumentValidator.StoredValueConstraints.of(db, property);
      // Nothing a stored record holds can violate this declaration (e.g. a plain LINK with no flags)
      if (!property.isMandatory() && !property.isNotNull() && !c.canBeViolatedOn(property))
        continue;
      checked[count] = property;
      constraints[count++] = c;
    }
    if (count == 0)
      return;

    final Iterator<Record> records = db.iterateType(type.getName(), false);
    while (records.hasNext()) {
      if (!(records.next() instanceof Document document))
        continue;

      for (int i = 0; i < count; i++) {
        final Property property = checked[i];
        final DocumentValidator.ExistenceConstraint unmet = DocumentValidator.unmetExistenceConstraint(document, property);
        if (unmet != null)
          throw new ValidationException(kindOf(unmet),
              message.of(document, property, DocumentValidator.describeUnmetExistenceConstraint(document, property)));
        try {
          DocumentValidator.validateStoredValue(document, property, constraints[i]);
        } catch (final ValidationException e) {
          throw new ValidationException(e.getKind(), message.of(document, property, e.getMessage()), e);
        }
      }
    }
  }

  /**
   * Whether every path up from {@code from} to {@code to} meets a type that declares {@code propertyName} before reaching {@code to}
   * ({@code from} included): such a declaration shadows the ones {@code to} brings for the records of {@code from}.
   */
  private static boolean redeclaredOnEveryPath(final DocumentType from, final DocumentType to, final String propertyName) {
    final Set<DocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<DocumentType> pending = new ArrayDeque<>();
    pending.push(from);
    visited.add(from);
    while (!pending.isEmpty()) {
      final DocumentType type = pending.pop();
      if (type == to)
        return false;
      if (type.getPropertyIfExists(propertyName) != null)
        continue;
      for (final DocumentType superType : type.getSuperTypes())
        if (visited.add(superType))
          pending.push(superType);
    }
    return true;
  }

  /**
   * The check of a TIMESERIES type, whose samples are not records: they are read from its engine, and the column's value in each is
   * held to the constraint about to be declared by the same rule every write path applies to a new sample
   * ({@link TimeSeriesColumnConstraints}, issue #10238), so a constraint accepted here is one every stored sample satisfies.
   * <p>
   * One shape cannot be judged: the storage writes no value of a STRING column as the empty text, so a stored sample of one never
   * reads back as missing, and MANDATORY / NOTNULL find nothing to refuse there. The write path still holds every new sample to them.
   * MIN and REGEXP judge that empty text here and on the write path alike (issue #10336), so their outcome does not depend on whether
   * the constraint or the sample came first.
   *
   * @param requiredBy the existence constraint being declared (MANDATORY or NOTNULL), or null for a MIN, a MAX or a REGEXP; when it is
   *                   set, {@code what} is the keyword of that constraint, which the column check names in its reason
   * @param what       what is being declared, for the message
   *
   * @throws SecurityException when the current user may not read the type, before any sample is looked at
   */
  private static void requireSamples(final Database db, final LocalTimeSeriesType type, final String propertyName,
      final ValidationException.Kind requiredBy, final String min, final String max, final String regexp, final String what) {
    final boolean required = requiredBy != null;
    // a read of every sample of the type, so it is held to the per-type read check first, as the scan of the records of any other type
    // is by their buckets: a TIMESERIES type owns no bucket, so this is the only check the samples have
    final TimeSeriesEngine engine = type.getEngine(SecurityDatabaseUser.ACCESS.READ_RECORD);
    final Property property = type.getPolymorphicPropertyIfExists(propertyName);
    if (engine == null || property == null)
      return;

    // the position of the column in a row: the timestamp first, then the other columns in schema order
    final List<ColumnDefinition> columns = type.getTsColumns();
    ColumnDefinition column = null;
    int position = 0;
    for (final ColumnDefinition col : columns) {
      if (col.getName().equals(propertyName)) {
        column = col;
        break;
      }
      if (col.getRole() != ColumnDefinition.ColumnRole.TIMESTAMP)
        position++;
    }
    if (column == null)
      return;
    final int index = column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP ? 0 : position + 1;

    final TimeSeriesColumnConstraints.ColumnCheck check = TimeSeriesColumnConstraints.columnCheck(db, column, property.getType(),
        required, required ? what : null, min, max, regexp);
    if (check == null)
      return;

    final long regexTimeoutMs = GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(db);
    final boolean stringColumn = column.getDataType() == Type.STRING;
    final Object[] violation = new Object[2];
    try {
      engine.forEachRow(Long.MIN_VALUE, Long.MAX_VALUE, null, null, null, row -> {
        final String reason = check.check(row[index], regexp != null ? TimeBoundRegex.newDeadline(regexTimeoutMs) : 0L);
        if (reason == null)
          return true;
        violation[0] = row[0];
        // THE EMPTY TEXT IS ALSO WHAT A STRING COLUMN STORES FOR A SAMPLE WRITTEN WITHOUT IT: SAY SO, OR THE REFUSAL OF A VALUE NOBODY
        // WROTE READS AS A MYSTERY
        violation[1] = stringColumn && "".equals(row[index]) ?
            "the column holds the empty text, which is also how it stores a sample written without it, and " + reason :
            reason;
        return false;
      });
    } catch (final IOException e) {
      throw new CommandExecutionException("Cannot set " + what + ": the samples of the TIMESERIES type '" + type.getName()
          + "' could not be read to check it", e);
    }
    if (violation[1] != null) {
      // A SAMPLE CANNOT BE UPDATED, BUT IT CAN BE DELETED BY ITS TIME AND ITS TAGS (issues #10336, #10342)
      final String message = "Cannot set " + what + ": the sample at timestamp " + violation[0] + " of the TIMESERIES "
          + "type '" + type.getName() + "' violates it, " + violation[1] + ". Delete the non-conforming samples first, by their time and "
          + "their tags: DELETE FROM " + type.getName() + " WHERE " + type.getTimestampColumn() + " = " + violation[0] + " [AND <tag> = "
          + "<value> ...], and insert them again if they are to be kept";
      // a missing MANDATORY or NOTNULL names its kind, as the refusal of the same declaration over the records of a document type does
      // (issue #12436)
      if (required)
        throw new ValidationException(requiredBy, message);
      // the column check answers its reason as one sentence, whichever of MIN, MAX and REGEXP the sample breaks, so this refusal
      // names no kind (as SaveElementStep#refuseViolation, the write path of the same check; issue #12037)
      throw new ValidationException(message);
    }
  }

  private static String inheritRefusal(final DocumentType type, final String superTypeName, final Document document,
      final String reason) {
    return "Cannot make type '" + type.getName() + "' a sub type of '" + superTypeName + "': record " + document.getIdentity()
        + " violates the properties it would inherit, " + reason + ". Fix or delete the non-conforming records first";
  }

  private static String refusal(final String refused, final Document document, final String reason, final String remedy) {
    return refused + ": record " + document.getIdentity() + " violates it, " + reason + ". " + remedy;
  }

  static ValidationException.Kind kindOf(final DocumentValidator.ExistenceConstraint unmet) {
    return unmet == DocumentValidator.ExistenceConstraint.MANDATORY ? ValidationException.Kind.MANDATORY : ValidationException.Kind.NOT_NULL;
  }
}
