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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.DocumentValidator.RegexpUsability;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;

import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * A property of a {@link LocalDocumentType}. One declared {@code EMBEDDED}, {@code LINK}, {@code LIST} or {@code MAP OF} a type
 * stores the name of that type, and is a {@link TypeNameDependant} like a materialized view or a trigger (issue #11305):
 * {@link #setOfType} refuses a name that resolves to no type, and the drop guard and the rename carry keep it that way.
 */
public class LocalProperty extends AbstractProperty implements TypeNameDependant {

  /**
   * The CUSTOM key a user reaches for when trying to turn an existing property into a time-series column, as in
   * {@code ALTER PROPERTY Reading.value CUSTOM role = "FIELD"}.
   */
  private static final String TIMESERIES_ROLE_CUSTOM_KEY = "role";
  private static final String CUSTOM_KEY                 = "custom";

  // see keepUnrestoredAttributes(): null on every property the load restored whole
  private volatile JSONObject unrestoredAttributes;

  // The sequences TransactionManager#constraintDeclared gave the declaration of this property and the last MANDATORY, NOTNULL, MIN, MAX or
  // REGEXP set on it (issue #14770), 0 when that was before the database was opened. Written under the schema's write lock
  private volatile long declaredAt;
  private volatile long constrainedAt;

  public LocalProperty(final LocalDocumentType owner, final String name, final Type type) {
    super(owner, name, type, owner.schema.dictionaryIdOfPropertyName(name));
  }

  private LocalProperty(final LocalDocumentType owner, final String name, final Type type, final int id) {
    super(owner, name, type, id);
  }

  /**
   * Resolved on demand when the schema was read while the dictionary did not hold the name (issue #16334): the replicated log, or
   * the first record that uses the property, adds it later.
   */
  @Override
  public int getId() {
    return id >= 0 ? id : owner.getSchema().getEmbedded().getDictionary().getIdByName(name, false);
  }

  /**
   * Enforces the UPDATE_SCHEMA permission for any property-level schema mutation. No-op in embedded mode or when no
   * current user is bound to the thread (e.g. schema load at startup, replication apply).
   */
  private void checkForSchemaMutation() {
    ((DatabaseInternal) owner.getSchema().getEmbedded().getDatabase())
        .checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
  }

  /**
   * See {@link LocalSchema#recordChange(Runnable)}: a property setter used to end in a bare save, which under HA left the
   * constraint on the leader alone (issue #9747).
   */
  private void publish(final Runnable change) {
    owner.getSchema().getEmbedded().recordChange(change);
  }

  /**
   * Called once the property is visible in its type. The transactions still open that wrote records of the type cannot be seen from here:
   * each of them holds what it wrote to this declaration at its commit (issue #14770). Nothing to do while the schema is read from its
   * file, see {@link #takeDeclarationSequences}.
   */
  void declared() {
    if (!owner.getSchema().getEmbedded().isReadingFromFile())
      declaredAt = nextDeclarationSequence();
  }

  /** As {@link #declared()}, for a constraint set on the property. One taken away asks nothing of the open transactions. */
  private void constrained(final boolean set) {
    if (set && !owner.getSchema().getEmbedded().isReadingFromFile())
      constrainedAt = nextDeclarationSequence();
  }

  private long nextDeclarationSequence() {
    return ((DatabaseInternal) owner.getSchema().getEmbedded().getDatabase()).getTransactionManager().constraintDeclared();
  }

  /** The type that declares this property. */
  public DocumentType getOwner() {
    return owner;
  }

  /** The sequence of the declaration of this property, see {@code TransactionManager#constraintDeclared()}. */
  public long getDeclaredAt() {
    return declaredAt;
  }

  /** The sequence of the last constraint set on this property, see {@code TransactionManager#constraintDeclared()}. */
  public long getConstrainedAt() {
    return constrainedAt;
  }

  /** Whether a value this property admits is one {@code previous}, its instance before a schema reload, can refuse, or the reverse. */
  boolean declaresOtherThan(final LocalProperty previous) {
    return previous == null || isOfAnotherKind(previous) || isConstrainedUnlike(previous);
  }

  /**
   * Takes over what {@code previous}, the instance of this property a schema reload replaces, knows of its declaration, and gives
   * {@code sequence} to what the reload changed: a replica receives a schema change this way (issue #14770).
   */
  void takeDeclarationSequences(final LocalProperty previous, final long sequence) {
    declaredAt = previous == null || isOfAnotherKind(previous) ? sequence : previous.declaredAt;
    constrainedAt = previous == null || isConstrainedUnlike(previous) ? sequence : previous.constrainedAt;
  }

  private boolean isOfAnotherKind(final LocalProperty previous) {
    return type != previous.type || !Objects.equals(ofType, previous.ofType);
  }

  private boolean isConstrainedUnlike(final LocalProperty previous) {
    return mandatory != previous.mandatory || notNull != previous.notNull || !Objects.equals(min, previous.min)
        || !Objects.equals(max, previous.max) || !Objects.equals(getRegexp(), previous.getRegexp());
  }

  /** @param documentGrowth see the method of the same argument in {@link LocalSchema} */
  private void publish(final Runnable change, final LongSupplier documentGrowth) {
    owner.getSchema().getEmbedded().recordChange(change, documentGrowth);
  }

  /** What replacing a text attribute adds to the schema document. Either text is {@code null} when the attribute is not set. */
  private static long growthOfText(final String text, final String previous) {
    return SchemaValueSize.of(text) - SchemaValueSize.of(previous);
  }

  /** What replacing the default {@code previous} by {@code replacement} adds to the schema document. */
  private static long growthOfDefault(final DefaultValue replacement, final DefaultValue previous) {
    return SchemaValueSize.ofEntry("default", definedValue(replacement)) + SchemaValueSize.ofEntry(DEFAULT_CREATOR, replacement.creator())
        - SchemaValueSize.ofEntry("default", definedValue(previous)) - SchemaValueSize.ofEntry(DEFAULT_CREATOR, previous.creator());
  }

  private static Object definedValue(final DefaultValue value) {
    return value.value() == DEFAULT_NOT_SET ? null : value.value();
  }

  /**
   * Refuses, naming it, a default or a custom value the schema would not accept again (one a database already held, see
   * {@link SchemaValueSize}), or a schema document with no room for it: asked before the property is dropped to be created again from
   * its declaration.
   */
  public void requireValuesCanBeSetAgain() {
    SchemaValueSize.requireWithinLimit("the default value of property '" + owner.getName() + "." + name + "'", null,
        definedValue(defaultValue), null);
    for (final Map.Entry<String, Object> entry : custom.entrySet())
      requireCustomValueSize(entry.getKey(), entry.getValue(), null);
    owner.getSchema().getEmbedded().requireRoomInDocument(2L * SchemaDocumentSize.PROPERTY_SIZE + SchemaValueSize.of(name));
  }

  private void requireDefaultValueSize(final Object value) {
    if (!owner.getSchema().getEmbedded().isReadingFromFile() && value != DEFAULT_NOT_SET)
      SchemaValueSize.requireWithinLimit("the default value of property '" + owner.getName() + "." + name + "'", null, value,
          definedValue(this.defaultValue));
  }

  private void requireCustomValueSize(final String key, final Object value, final Object previous) {
    SchemaValueSize.requireWithinLimit("the custom value '" + key + "' of property '" + owner.getName() + "." + name + "'", key, value,
        previous);
  }

  /**
   * A {@link Property} object outlives the DROP PROPERTY that removed it, so a caller can hold one that the type no
   * longer declares. Writing a default through such a handle would put the dropped name back into the type's
   * default-property cache and break the next record create - issue #6799 reached from the other side. Identity and
   * not mere presence, so a namesake recreated in between is not written through the stale handle either.
   */
  private void checkStillDeclaredIn(final LocalDocumentType ownerType) {
    if (ownerType.getPropertyIfExists(name) != this)
      throw new SchemaException("Cannot set the default value of property '" + ownerType.getName() + "." + name
          + "' because the property is no longer declared in the type");
  }

  /** Whoever sets a default is its creator, also when the value does not change: see {@link DefaultValue#creator}. */
  @Override
  public Property setDefaultValue(final Object defaultValue) {
    return setDefaultValue(defaultValue, CreatorScope.current(owner.getSchema().getEmbedded().getDatabase()), false);
  }

  /**
   * Sets the default of a property created again from the declaration {@code declared} (a change of its type): it keeps the creator it
   * has there, none included, whoever runs the statement.
   */
  public Property setDefaultValueOf(final Property declared, final Object defaultValue) {
    return setDefaultValue(defaultValue, declared.toJSON().getString(DEFAULT_CREATOR, null), false);
  }

  /** Sets the default the schema file holds, with the creator it holds. */
  Property restoreDefaultValue(final Object defaultValue, final String creator) {
    return setDefaultValue(defaultValue, creator, true);
  }

  /** Whether the default runs with the permissions of a creator (see {@link DefaultValue#runsAsCreator}) and none is recorded. */
  boolean isDefaultWithoutCreator() {
    final DefaultValue current = defaultValue;
    return current.runsAsCreator() && !CreatorScope.isRecorded(current.creator());
  }

  /** @param restored whether the schema file is read: the creator is kept as it is there, even for a default that needs none */
  private Property setDefaultValue(final Object defaultValue, final String creator, final boolean restored) {
    checkForSchemaMutation();
    final LocalDocumentType ownerType = (LocalDocumentType) owner;

    // Whether the requested default happens to match the current one is not part of the caller's contract, so the
    // refusal cannot live only on the path that publishes something: a detached handle is refused first, whatever it
    // carries. This read is outside the schema write lock, which is all a request that writes nothing needs - the
    // authoritative check is the one inside the publication below.
    checkStillDeclaredIn(ownerType);

    final Database database = owner.getSchema().getEmbedded().getDatabase();

    // Wrapped: convert() refuses an unreadable DATE/TIME value since issue #8090, and a raw IllegalArgumentException
    // out of the schema API says nothing about which property was being altered. getDefaultValue() already reports
    // the evaluation-time failure as a SchemaException naming the property; this is the set-time half of the same
    // contract.
    final Object convertedValue;
    try {
      convertedValue = defaultValue instanceof String ?
          defaultValue :
          Type.convert(database, defaultValue, type.javaDefaultType);
    } catch (final IllegalArgumentException e) {
      throw new SchemaException(
          "Error on setting the default value `" + defaultValue + "` on property '" + owner.getName() + "." + name
              + "': " + e.getMessage(), e);
    }

    // Not for the load: a value a schema file already holds is restored as it is, whatever its nesting
    if (!owner.getSchema().getEmbedded().isReadingFromFile() && SchemaValueNesting.isTooDeep(convertedValue))
      throw SchemaValueNesting.refusal("the default value of property '" + owner.getName() + "." + name + "'");
    requireDefaultValueSize(convertedValue);

    if (convertedValue != DEFAULT_NOT_SET && Property.fillsInAValue(convertedValue))
      checkTimeSeriesAttributeHonoured("DEFAULT", "no write path of a TIMESERIES type fills in an absent column: the line protocol, "
          + "gRPC and Prometheus remote write store an absent value as null, and so does INSERT");

    // Compiled once here rather than on every record create, and before any state is touched, so a rejected default
    // leaves the property exactly as it was. Before the "did it change?" check and not inside it: a default persisted
    // by an earlier release is loaded without validation, so re-setting one to the same invalid text is the one case
    // where new == old and the caller still has to be told it is invalid.
    final Expression compiled = compileDefaultValue(convertedValue, database);
    final boolean runsCode = runsCode(compiled);
    final DefaultValue candidate = new DefaultValue(convertedValue, compiled, runsCode, runsCode || restored ? creator : null);
    // fails fast, before the write lock is taken and whether or not the value changed; the check that counts is repeated under it
    requireDefaultWithin(candidate, min, max, usableRegexp());

    // One set again as it is by another user has a new creator, which is how a default whose creator was dropped is put right
    final DefaultValue previous = this.defaultValue;
    if (!Objects.equals(previous.value(), convertedValue) || !Objects.equals(previous.creator(), candidate.creator())) {
      // The property's own default and the owner type's default-property cache are two views of one fact, and the
      // other statement that changes them, DROP PROPERTY, mutates both under the schema write lock (recordFileChanges).
      // Publishing them outside that lock let a concurrent DROP PROPERTY on the same type interleave between the two
      // and leave the cache naming a property that no longer exists - the very state issue #6799 is about. Only the
      // publication is serialized: conversion and validation stay outside, so a rejected default touches no state and
      // its SchemaException reaches the caller unwrapped, and the write lock is held for two field assignments.
      // This is why this setter takes the heavier path while setReadonly, setMandatory, setNotNull and the rest of
      // them below just assign and save: a default is the only property attribute with a second reader-visible home,
      // the per-type cache, and the two have to move together. Do not "harmonise" it back to a bare assignment.
      ownerType.recordFileChanges(() -> {
        // Re-checked here because this is the check that counts: holding the same lock as dropProperty() settles the
        // order of the two, so whoever arrives second sees the other's result rather than a snapshot taken before it.
        checkStillDeclaredIn(ownerType);

        // A default applies to a record that does not carry the property, which no LIGHTWEIGHT edge type below this one can
        // honour (issue #9846). A null default fills in nothing, so it is not one - neither a Java null nor the SQL
        // DEFAULT null, kept as its text, which is how a default is taken back under such a type (issue #9975)
        if (convertedValue != DEFAULT_NOT_SET && Property.fillsInAValue(convertedValue))
          ownerType.checkNoLightweightEdgeTypeBelow(this, "default-valued");

        // and again under the write lock, against the bounds and the pattern as they are now: a concurrent ALTER PROPERTY of
        // one of them checked itself against the default this one replaces (#9976, #14482)
        requireDefaultWithin(candidate, min, max, usableRegexp());
        requireDefaultValueSize(convertedValue);

        // One publication, so no reader can see the new value with the old (or no) compiled expression.
        this.defaultValue = candidate;
        ownerType.setPropertyHasDefault(name, convertedValue != DEFAULT_NOT_SET);
        return null;
      }, () -> growthOfDefault(candidate, this.defaultValue));
    }
    forgetUnrestoredAttribute("default");
    return this;
  }

  /**
   * The REGEXP a default can be checked against: none when the stored schema carries a pattern that does not compile, which
   * every write of the property reports already.
   */
  private String usableRegexp() {
    final Regexp current = regexp;
    return current != null && current.compiled() != null ? current.source() : null;
  }

  @Override
  public Property setOfType(final String ofType) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.ofType, ofType);
    if (changed) {
      final LocalSchema schema = (LocalSchema) owner.getSchema();
      final String newOfType = resolveOfType(schema, owner.getName(), name, type, ofType);
      publish(() -> {
        // Inside the schema frame, which the hierarchy walk needs: a declaration of the name elsewhere in the hierarchy keeps its OF
        // type, so the two cannot drift apart (issue #12732). The load restores what the file says
        if (!schema.isReadingFromFile() && owner instanceof LocalDocumentType localOwner) {
          final Property otherKind = localOwner.findDeclarationOfAnotherKind(name, type, newOfType, this);
          if (otherKind != null)
            throw new SchemaException("Cannot set the OF type of the property '" + owner.getName() + "." + name + "' to " + newOfType
                + LocalDocumentType.otherKindReason(otherKind));
        }
        this.ofType = newOfType;
      }, () -> growthOfText(newOfType, this.ofType));
    }
    forgetUnrestoredAttribute("of");
    return this;
  }

  /**
   * Validates and normalises the OF of a property of {@code type} named {@code ownerName.propertyName}, returning the value to store.
   * Static, and not tied to a property instance, so that {@code CREATE PROPERTY} can refuse an OF naming no type BEFORE it builds the
   * property: the constructor registers the property name in the dictionary, which commits a transaction of its own, and on a Raft
   * leader that commit is a change the session's refusal then leaves on this node only (issue #12958).
   */
  static String resolveOfType(final LocalSchema schema, final String ownerName, final String propertyName, final Type type,
      final String ofType) {
    String resolved = ofType;
    if (type == Type.LIST || type == Type.MAP) {
      // a scalar is normalised whenever it is set, the load included: the load depends on it
      if (Type.getTypeByName(ofType) != null)
        resolved = ofType.toUpperCase(Locale.ENGLISH);
      else
        checkOfTypeExists(schema, ownerName, propertyName, type, ofType);
    } else if (type == Type.LINK || type == Type.EMBEDDED)
      checkOfTypeExists(schema, ownerName, propertyName, type, ofType);
    return resolved;
  }

  /**
   * Refuses an OF naming a type the schema does not define, except on a schema that is not loaded yet: the load restores what
   * the file declares, and a type a property names can be gone from it (a schema written before DROP TYPE refused a type another
   * property names, issue #11305). The load warns instead, the way {@link #checkBound} does. The LINK/EMBEDDED branch always had that
   * exemption and the LIST/MAP branch did not, so one LIST OF a dropped type aborted the load of every property after it
   * (issue #11301).
   */
  private static void checkOfTypeExists(final LocalSchema schema, final String ownerName, final String propertyName, final Type type,
      final String ofType) {
    if (schema.existsType(ofType))
      return;

    if (!schema.isSchemaLoaded()) {
      if (schema.isReadingFromFile())
        LogManager.instance().log(LocalProperty.class, Level.WARNING,
            "Property '%s.%s' is declared %s OF '%s', a type the schema does not define: a record or document stored in the "
                + "property is refused until the type exists again", ownerName, propertyName, type, ofType);
      return;
    }

    throw new SchemaException("Error on set property " + ownerName + "." + propertyName + " " + type + " type to '" + ofType
        + "' because the type is not defined");
  }

  /**
   * Whether {@code ofType} is the name of a type of the schema, as opposed to none or to the scalar a {@code LIST} or a
   * {@code MAP} is declared of ({@code LIST OF STRING}): the same split {@link #setOfType} makes, the scalar winning.
   */
  boolean storesATypeName() {
    final String of = ofType;
    if (of == null)
      return false;
    return switch (type) {
      case EMBEDDED, LINK -> true;
      case LIST, MAP -> Type.getTypeByName(of) == null;
      default -> false;
    };
  }

  /**
   * Refuses the drop of the type this property is declared of (issue #11305): the type that declares the property survives the
   * drop, and from then on every write of the property and every read of a record holding one fails to resolve the name. A
   * property of the type being dropped goes with it, a property declared of its own type included. A name that resolves to no
   * type at all does not refuse every drop, unlike the other dependants: such a property cannot be written already, and it is
   * the declaring type's own, not a definition built from the dropped one.
   */
  @Override
  public void checkTypeDrop(final LocalSchema schema, final String typeName, final String canonicalTypeName) {
    final String of = ofType;
    if (of == null || owner.getName().equals(canonicalTypeName))
      return;
    if (canonicalTypeName.equals(TypeNameDependant.canonicalNameOf(schema, of)))
      throw new SchemaException("Cannot drop type '" + typeName + "' because the property '" + owner.getName() + "." + name
          + "' is declared " + type + " OF it. Drop the property first with: DROP PROPERTY " + owner.getName() + "." + name
          + ", or declare it of another type");
  }

  /**
   * Names {@code newName} where this property was declared of {@code oldName}: one stored name, so always exact, and nothing to
   * refuse. A property declared of one of the type's aliases needs nothing, the alias staying with the type. Inside the recording
   * session that publishes the rename, so the name {@code schema.json} gets is the new one.
   */
  @Override
  public void carryTypeRename(final LocalSchema schema, final String oldName, final String newName) {
    if (oldName.equals(ofType))
      ofType = newName;
  }

  @Override
  public Property setReadonly(final boolean readonly) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.readonly, readonly);
    if (changed)
      publish(() -> this.readonly = readonly);
    forgetUnrestoredAttribute("readonly");
    return this;
  }

  @Override
  public Property setMandatory(final boolean mandatory) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.mandatory, mandatory);
    if (changed)
      publish(() -> {
        // Checked in the session that publishes it, against the subtypes as they are under the write lock (issue #9846)
        if (mandatory)
          ((LocalDocumentType) owner).checkNoLightweightEdgeTypeBelow(this, "MANDATORY");
        this.mandatory = mandatory;
        constrained(mandatory);
      });
    forgetUnrestoredAttribute("mandatory");
    return this;
  }

  /**
   * Sets the constraint `not null` for the current property. If true, the property cannot be null.
   */
  @Override
  public Property setNotNull(final boolean notNull) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.notNull, notNull);
    if (changed)
      publish(() -> {
        this.notNull = notNull;
        constrained(notNull);
      });
    forgetUnrestoredAttribute("notNull");
    return this;
  }

  @Override
  public Property setHidden(final boolean hidden) {
    checkForSchemaMutation();
    if (hidden)
      checkTimeSeriesAttributeHonoured("HIDDEN", "the rows of a TIMESERIES type are read from its engine, which returns every column");
    final boolean changed = !Objects.equals(this.hidden, hidden);
    if (changed)
      publish(() -> this.hidden = hidden);
    forgetUnrestoredAttribute("hidden");
    return this;
  }

  @Override
  public Property setExternal(final boolean external) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.external, external);
    if (changed) {
      final LocalDocumentType localOwner = (LocalDocumentType) owner;
      publish(() -> {
        if (external) {
          // ORDERING IS LOAD-BEARING: paired buckets must exist BEFORE any reader can observe
          // ownExternalPropertyCount > 0. hasExternalProperties() short-circuits on the counter, and the
          // serializer's write path uses that to decide whether to route a value through the external bucket.
          // If we incremented first and another thread saw count > 0 before ensureExternalBucketsRecursive()
          // ran, it could try to write into a bucket that doesn't exist yet. Schema mutations are typically
          // serialised by the schema lock, but this ordering keeps the property setter safe even without it.
          localOwner.ensureExternalBucketsRecursive();
          this.external = external;
          localOwner.ownExternalPropertyCount.incrementAndGet();
        } else {
          // Flip the flag first so concurrent serialisations stop writing externally; the counter is the gate
          // hasExternalProperties() consults, so decrement last to keep the "count > 0 implies bucket exists"
          // invariant directional.
          this.external = external;
          localOwner.ownExternalPropertyCount.decrementAndGet();
        }
      }, () -> external ? localOwner.sizeOfMissingExternalBuckets() : 0L);
    }
    forgetUnrestoredAttribute("external");
    return this;
  }

  @Override
  public Property setCompression(final String compression) {
    checkForSchemaMutation();
    final String normalized;
    if (compression == null || compression.isEmpty() || "none".equalsIgnoreCase(compression))
      normalized = null;
    else if ("fast".equalsIgnoreCase(compression) || "max".equalsIgnoreCase(compression)
        || "auto".equalsIgnoreCase(compression))
      normalized = compression.toLowerCase(Locale.ENGLISH);
    else if ("lz4".equalsIgnoreCase(compression))
      // Backwards alias: "lz4" was the original name for the fast tier; map it to "fast" so existing schema
      // configs keep working without touching the schema.json on disk.
      normalized = "fast";
    else
      throw new IllegalArgumentException(
          "Unsupported compression '" + compression + "' (supported: none, fast, max, auto)");
    if (!Objects.equals(this.compression, normalized)) {
      publish(() -> this.compression = normalized);
    }
    forgetUnrestoredAttribute("compression");
    return this;
  }

  @Override
  public Property setMax(final String max) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.max, max);
    if (changed) {
      checkBound(max, "Maximum");
      // only the bound being set is asked: clearing it asks nothing, and a MIN an older release let disagree with the default
      // does not stand in the way of changing the MAX (#14482)
      requireDefaultWithin(defaultValue, null, max, null);
      publish(() -> {
        // and again under the write lock: a concurrent change of the date formats the bound is read through (#9976), or of
        // the default it is checked against
        checkBound(max, "Maximum");
        requireDefaultWithin(defaultValue, null, max, null);
        this.max = max;
        constrained(max != null);
      }, () -> growthOfText(max, this.max));
    }
    forgetUnrestoredAttribute("max");
    return this;
  }

  @Override
  public Property setMin(final String min) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(this.min, min);
    if (changed) {
      checkBound(min, "Minimum");
      // only the bound being set is asked, as in setMax
      requireDefaultWithin(defaultValue, min, null, null);
      publish(() -> {
        // and again under the write lock: a concurrent change of the date formats the bound is read through (#9976), or of
        // the default it is checked against
        checkBound(min, "Minimum");
        requireDefaultWithin(defaultValue, min, null, null);
        this.min = min;
        constrained(min != null);
      }, () -> growthOfText(min, this.min));
    }
    forgetUnrestoredAttribute("min");
    return this;
  }

  /**
   * Refuses a MIN or MAX the property's type cannot use (a type with no order and no size) or cannot read (a bound the
   * write path would fail to parse), so that an accepted declaration never makes every later write of the property fail
   * (issue #9026). Clearing the bound ({@code null}) is always allowed.
   * <p>
   * A schema loaded from disk is not refused: a database written before this rule may carry such a bound, and refusing it
   * would make the database unopenable. The load only warns, and {@code ALTER PROPERTY ... MAX null} is the remedy.
   * <p>
   * The refusal is an {@link IllegalArgumentException}, the exception {@code setMin}/{@code setMax} always raised for a
   * BOOLEAN, LINK or EMBEDDED property; an unknown property TYPE is a {@link SchemaException} from {@code createProperty}.
   */
  private void checkBound(final String bound, final String side) {
    if (bound == null)
      return;

    final String reason;
    if (!DocumentValidator.isBoundApplicable(type))
      reason = side + " value not applicable for type " + type;
    else {
      final String unreadable = DocumentValidator.unreadableBound(owner.getSchema().getEmbedded().getDatabase(), type, bound);
      reason = unreadable == null ? null : side + " value '" + bound + "' of property '" + owner.getName() + "." + name + "' " + unreadable;
    }
    if (reason == null)
      return;

    if (owner.getSchema().getEmbedded().isReadingFromFile()) {
      LogManager.instance().log(this, Level.WARNING,
          "%s: the bound in the stored schema is not usable and a write of a value may fail on it. Remove it with ALTER PROPERTY `%s`.`%s` %s null",
          reason, owner.getName(), name, side.equals("Maximum") ? "MAX" : "MIN");
      return;
    }

    throw new IllegalArgumentException(reason);
  }

  @Override
  public Property setRegexp(final String regexp) {
    checkForSchemaMutation();
    final boolean changed = !Objects.equals(getRegexp(), regexp);
    if (changed) {
      // the check can cost a search, so it runs before the write lock is taken, against the class a value is held as now
      final Database database = owner.getSchema().getEmbedded().getDatabase();
      final Class<?> heldWhenChecked = type.getJavaImplementation(database);
      checkRegexp(regexp);
      final Regexp compiled = Regexp.of(regexp);
      // only the pattern being set is asked, as in setMax, and only one that compiles: an invalid one is refused above, or
      // warned about when it comes from the stored schema
      final String usable = compiled != null && compiled.compiled() != null ? regexp : null;
      requireDefaultWithin(defaultValue, null, null, usable);
      publish(() -> {
        // a concurrent ALTER DATABASE may have changed that class meanwhile, and only takes effect under this lock (#9976)
        if (type.getJavaImplementation(database) != heldWhenChecked)
          checkRegexp(regexp);
        // and so may the default the pattern is checked against
        requireDefaultWithin(defaultValue, null, null, usable);
        this.regexp = compiled;
        constrained(compiled != null);
      }, () -> growthOfText(regexp, getRegexp()));
    }
    forgetUnrestoredAttribute("regexp");
    return this;
  }

  /**
   * Refuses a REGEXP the property's type cannot use (see {@link DocumentValidator#regexpUsability}) or that is not a valid
   * pattern, so that an accepted declaration never makes every later write of the property fail (issues #9808, #9853): the
   * REGEXP twin of {@link #checkBound}. Clearing it ({@code null}) is always allowed. A pattern on a number or a temporal
   * that could neither be shown to match some value nor shown to match none is accepted with a warning, so the operator
   * learns of it at the declaration and not at the first write.
   * <p>
   * A schema loaded from disk is not refused: a database written before this rule may carry such a pattern, and refusing it
   * would make the database unopenable. The load only warns, and {@code ALTER PROPERTY ... REGEXP null} is the remedy. It
   * does not search the text forms of a number or a temporal either: that is paid at the declaration, not at every open.
   */
  private void checkRegexp(final String regexp) {
    if (regexp == null)
      return;

    final boolean readingFromFile = owner.getSchema().getEmbedded().isReadingFromFile();
    final RegexpUsability usability = DocumentValidator.regexpUsability(owner.getSchema().getEmbedded().getDatabase(), type,
        regexp, !readingFromFile);
    String reason = usability.refusal();
    if (reason == null && type == Type.STRING)
      // every other type compiled it in regexpUsability, which reports an invalid pattern as its refusal
      try {
        Pattern.compile(regexp);
      } catch (final PatternSyntaxException e) {
        reason = "is not a valid regular expression: " + e.getDescription();
      }

    if (reason == null) {
      if (usability.doubt() != null)
        LogManager.instance().log(this, Level.WARNING,
            "The REGEXP '%s' of property '%s.%s' %s: if no value matches it, every write of the property fails. Remove it with ALTER PROPERTY `%s`.`%s` REGEXP null",
            regexp, owner.getName(), name, usability.doubt(), owner.getName(), name);
      return;
    }

    reason = "The REGEXP '" + regexp + "' of property '" + owner.getName() + "." + name + "' " + reason;
    if (readingFromFile) {
      LogManager.instance().log(this, Level.WARNING,
          "%s: a write of a value may fail on it. Remove it with ALTER PROPERTY `%s`.`%s` REGEXP null", reason, owner.getName(),
          name);
      return;
    }

    throw new IllegalArgumentException(reason);
  }

  /**
   * Refuses {@code CUSTOM role} on a property of a TIMESERIES type.
   * <p>
   * A column's role is {@code ColumnDefinition.getRole()}, fixed by {@code CREATE TIMESERIES TYPE} and never read
   * back out of a property's CUSTOM map by anything in the engine. Accepting the key stored a value that looked like
   * it had reconfigured the column and had no effect whatsoever - the second half of issue #7567. Every other CUSTOM
   * key stays free-form, here as everywhere else.
   * <p>
   * Two cases are deliberately let through, because in both the caller is getting RID of the claim rather than
   * making it: a {@code null} value, which is how {@code ALTER PROPERTY ... CUSTOM role = null} removes the key and
   * therefore the only way a database written before this rule can clean up the one it already stored; and the
   * schema load itself, so such a database opens at all.
   */
  private void checkTimeSeriesRoleNotCustomised(final String key, final Object value) {
    if (!(owner instanceof LocalTimeSeriesType tsType) || !TIMESERIES_ROLE_CUSTOM_KEY.equalsIgnoreCase(key))
      return;

    if (value == null || tsType.getSchema().getEmbedded().isReadingFromFile())
      return;

    final ColumnDefinition column = tsType.getTsColumn(name);
    throw new SchemaException("Cannot set the custom value '" + key + "' on property '" + tsType.getName() + "." + name
        + "' because the type is a TIMESERIES type: a column's role is fixed by CREATE TIMESERIES TYPE and is never "
        + "read from property metadata"
        + (column != null ? ", the role of '" + name + "' is " + column.getRole() : ""));
  }

  /**
   * Refuses an attribute no path of a TIMESERIES type honours (issue #10238), the way {@link #checkTimeSeriesRoleNotCustomised}
   * refuses {@code CUSTOM role}: accepting it stored a setting that looked like it changed what the column does and had no effect.
   * MANDATORY, NOTNULL, MIN, MAX and REGEXP are not among them, they are held to every sample a write path appends
   * ({@code TimeSeriesColumnConstraints}), and READONLY holds by construction, a sample being immutable.
   * <p>
   * A schema loaded from disk is not refused, so a database written before this rule opens; the load warns, naming the remedy.
   */
  private void checkTimeSeriesAttributeHonoured(final String attribute, final String why) {
    if (!(owner instanceof LocalTimeSeriesType tsType))
      return;

    final String reason = "Cannot set " + attribute + " on property '" + tsType.getName() + "." + name
        + "' because the type is a TIMESERIES type: " + why;
    if (tsType.getSchema().getEmbedded().isReadingFromFile()) {
      LogManager.instance().log(this, Level.WARNING, "%s. The attribute stored in the schema has no effect, remove it with ALTER "
          + "PROPERTY `%s`.`%s` %s %s", reason, tsType.getName(), name, attribute, attribute.equals("HIDDEN") ? "false" : "null");
      return;
    }
    throw new SchemaException(reason);
  }

  @Override
  public Object setCustomValue(final String key, final Object value) {
    checkForSchemaMutation();
    checkTimeSeriesRoleNotCustomised(key, value);
    // Not for the load: a value a schema file already holds is restored as it is, whatever its nesting
    if (!owner.getSchema().getEmbedded().isReadingFromFile() && SchemaValueNesting.isTooDeep(value))
      throw SchemaValueNesting.refusal("the custom value '" + key + "' of property '" + owner.getName() + "." + name + "'");

    // An unchanged value is not a schema change: answered here, without a recording session (under HA, a Raft round
    // trip) for nothing
    final Object current = custom.get(key);
    if (Objects.equals(current, value)) {
      forgetUnrestoredCustomValue(key);
      return current;
    }
    if (!owner.getSchema().getEmbedded().isReadingFromFile())
      requireCustomValueSize(key, value, current);

    final Object previous = owner.getSchema().getEmbedded().recordFileChanges(() -> {
          // Again under the lock: the value it replaces may be another one by now
          if (!owner.getSchema().getEmbedded().isReadingFromFile())
            requireCustomValueSize(key, value, custom.get(key));
          return replaceCustomValue(key, value);
        },
        () -> SchemaValueSize.ofEntry(key, value) - SchemaValueSize.ofEntry(key, custom.get(key)));
    forgetUnrestoredCustomValue(key);
    return previous;
  }

  /**
   * Sets every custom value of {@code values}, a null value removing its key, as {@link #setCustomValue} called on each entry
   * would, in one copy of the map and at most one schema frame: called per value, each call copies the whole map and opens a frame
   * of its own, so n values cost n^2 / 2 map insertions, under the database write lock when a statement sets them (issue #14831).
   * <p>
   * Every value is checked before the first one is set. A value that is refused is handed to {@code onRefused} with its key and
   * the refusal, and the others are set unless the handler throws; without a handler the refusal is thrown. A refusal that is
   * thrown leaves the custom values as they were.
   * <p>
   * A refusal of the whole change (the schema permission, the schema frame that publishes it) is handed to {@code onRefused} for
   * every key it takes, as {@link #setCustomValue} called on each entry would have refused each of them: the schema load restores
   * every other attribute of the property and keeps these values as read (issue #11301), instead of losing the property.
   *
   * @param onRefused takes each refused value, or {@code null} to have the first refusal thrown
   */
  public void setCustomValues(final Map<String, Object> values, final BiConsumer<String, RuntimeException> onRefused) {
    try {
      checkForSchemaMutation();
    } catch (final RuntimeException e) {
      refuseAll(values.keySet(), e, onRefused);
      return;
    }
    // Not for the load: a value a schema file already holds is restored as it is, whatever its nesting
    final boolean checkValue = !owner.getSchema().getEmbedded().isReadingFromFile();

    Set<String> refused = null;
    for (final Map.Entry<String, Object> entry : values.entrySet()) {
      final String key = entry.getKey();
      try {
        checkTimeSeriesRoleNotCustomised(key, entry.getValue());
        if (checkValue && SchemaValueNesting.isTooDeep(entry.getValue()))
          throw SchemaValueNesting.refusal("the custom value '" + key + "' of property '" + owner.getName() + "." + name + "'");
        if (checkValue)
          requireCustomValueSize(key, entry.getValue(), custom.get(key));
      } catch (final RuntimeException e) {
        if (onRefused == null)
          throw e;
        onRefused.accept(key, e);
        if (refused == null)
          refused = new HashSet<>();
        refused.add(key);
      }
    }

    final Map<String, Object> accepted;
    if (refused == null)
      accepted = values;
    else {
      accepted = new LinkedHashMap<>(values);
      accepted.keySet().removeAll(refused);
    }
    if (accepted.isEmpty())
      return;

    // Unchanged values are not a schema change: answered without a recording session (under HA, a Raft round trip) for nothing
    final Map<String, Object> current = custom;
    boolean changed = false;
    for (final Map.Entry<String, Object> entry : accepted.entrySet())
      if (!Objects.equals(current.get(entry.getKey()), entry.getValue())) {
        changed = true;
        break;
      }

    if (changed)
      try {
        owner.getSchema().getEmbedded().recordFileChanges(() -> {
          if (checkValue)
            for (final Map.Entry<String, Object> entry : accepted.entrySet())
              requireCustomValueSize(entry.getKey(), entry.getValue(), custom.get(entry.getKey()));
          replaceCustomValues(accepted);
          return null;
        }, () -> growthOfCustomValues(custom, accepted));
      } catch (final RuntimeException e) {
        refuseAll(accepted.keySet(), e, onRefused);
        return;
      }
    forgetUnrestoredCustomValues(accepted.keySet());
  }

  /** Throws {@code refusal} without a handler, otherwise hands it to {@code onRefused} once per key of {@code keys}. */
  private static void refuseAll(final Set<String> keys, final RuntimeException refusal,
      final BiConsumer<String, RuntimeException> onRefused) {
    if (onRefused == null)
      throw refusal;
    for (final String key : keys)
      onRefused.accept(key, refusal);
  }

  /**
   * Keeps what the schema file declared for the attributes of this property that the load could not restore (issue #11301), in
   * the JSON form of {@link #toJSON()} (custom values under {@code "custom"}): they are not served, and they are written back as
   * read, so a save does not lose what the file declared, until the attribute is set again.
   */
  void keepUnrestoredAttributes(final JSONObject attributes) {
    unrestoredAttributes = attributes == null || attributes.isEmpty() ? null : attributes;
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = super.toJSON();
    final JSONObject unrestored = unrestoredAttributes;
    if (unrestored != null) {
      final boolean defaultSetAgain = json.has("default");
      for (final String key : unrestored.keySet()) {
        if (defaultSetAgain && DEFAULT_CREATOR.equals(key))
          // of the default not restored, not of the one set since
          continue;
        if (CUSTOM_KEY.equals(key)) {
          final JSONObject customJSON = json.getJSONObject(CUSTOM_KEY, null);
          final JSONObject kept = unrestored.getJSONObject(CUSTOM_KEY);
          for (final String customKey : kept.keySet())
            if (customJSON != null && !customJSON.has(customKey))
              customJSON.put(customKey, kept.get(customKey));
        } else if (!json.has(key))
          json.put(key, unrestored.get(key));
      }
    }
    return json;
  }

  /**
   * Forgets the kept value of {@code attribute}, which a setter calls once it has accepted a value of its own, and saves the
   * schema when there was one, so the file stops declaring it even when the accepted value changed nothing in memory.
   */
  private void forgetUnrestoredAttribute(final String attribute) {
    final JSONObject unrestored = unrestoredAttributes;
    if (unrestored == null || !unrestored.has(attribute))
      return;
    final JSONObject remaining = unrestored.copy();
    remaining.remove(attribute);
    if ("default".equals(attribute))
      remaining.remove(DEFAULT_CREATOR);
    unrestoredAttributes = remaining.isEmpty() ? null : remaining;
    publish(() -> {
    });
  }

  private void forgetUnrestoredCustomValue(final String key) {
    final JSONObject unrestored = unrestoredAttributes;
    if (unrestored == null || !unrestored.has(CUSTOM_KEY) || !unrestored.getJSONObject(CUSTOM_KEY).has(key))
      return;
    final JSONObject remaining = unrestored.copy();
    final JSONObject customKept = remaining.getJSONObject(CUSTOM_KEY).copy();
    customKept.remove(key);
    if (customKept.isEmpty())
      remaining.remove(CUSTOM_KEY);
    else
      remaining.put(CUSTOM_KEY, customKept);
    unrestoredAttributes = remaining.isEmpty() ? null : remaining;
    publish(() -> {
    });
  }

  /** {@link #forgetUnrestoredCustomValue} for every key of {@code keys}, with one copy of the kept values and one save. */
  private void forgetUnrestoredCustomValues(final Set<String> keys) {
    final JSONObject unrestored = unrestoredAttributes;
    if (unrestored == null || !unrestored.has(CUSTOM_KEY))
      return;
    JSONObject customKept = null;
    for (final String key : unrestored.getJSONObject(CUSTOM_KEY).keySet())
      if (keys.contains(key)) {
        if (customKept == null)
          customKept = unrestored.getJSONObject(CUSTOM_KEY).copy();
        customKept.remove(key);
      }
    if (customKept == null)
      return;
    final JSONObject remaining = unrestored.copy();
    if (customKept.isEmpty())
      remaining.remove(CUSTOM_KEY);
    else
      remaining.put(CUSTOM_KEY, customKept);
    unrestoredAttributes = remaining.isEmpty() ? null : remaining;
    publish(() -> {
    });
  }

  @Override
  public Property rename(final String newName) {
    checkForSchemaMutation();
    checkStillDeclaredIn((LocalDocumentType) owner);
    return ((LocalDocumentType) owner).renameProperty(name, newName);
  }

  /**
   * Builds the {@link LocalProperty} that {@link LocalDocumentType#renameProperty} swaps in for this one: same
   * owner, type and every mutable attribute, under {@code newName}. {@code name} and {@code id} are {@code final}
   * on {@link AbstractProperty}, so a rename cannot mutate this instance in place - id in particular MUST change:
   * it is a dictionary id resolved from the name ({@link LocalProperty#LocalProperty}), and {@code newName} gets
   * its own, which is what makes a write under the new name land under a different key than the old one ever did.
   */
  LocalProperty copyWithName(final String newName) {
    return copyAttributesTo(new LocalProperty((LocalDocumentType) owner, newName, type));
  }

  /**
   * The property as {@link #copyWithName} would build it, for the checks a rename asks BEFORE it changes anything (issue
   * #12930): the name is not registered in the dictionary (its id is -1), because registering it commits a page change of
   * its own that a refused rename would leave behind (issues #12958, #13092). Never published in a type, never written:
   * nothing in the checks reads the id, they look the values up by name.
   */
  LocalProperty unregisteredCopyWithName(final String newName) {
    return copyAttributesTo(new LocalProperty((LocalDocumentType) owner, newName, type, -1));
  }

  private LocalProperty copyAttributesTo(final LocalProperty copy) {
    // unmodifiable, so the two properties can share it
    copy.custom = custom;
    copy.readonly = readonly;
    copy.mandatory = mandatory;
    copy.notNull = notNull;
    copy.hidden = hidden;
    copy.external = external;
    copy.compression = compression;
    copy.max = max;
    copy.min = min;
    copy.regexp = regexp;
    copy.ofType = ofType;
    copy.defaultValue = defaultValue;
    copy.unrestoredAttributes = unrestoredAttributes;
    return copy;
  }
}
