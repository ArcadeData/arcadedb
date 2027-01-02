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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.ast.CypherDDLStatement.ConstraintKind;
import com.arcadedb.query.opencypher.ast.CypherDDLStatement.IndexKind;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.UnavailableIndex;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Level;

/**
 * Remembers what a Cypher constraint created, so {@code DROP CONSTRAINT <name>} can undo exactly that (#9646, #9706).
 * <p>
 * ArcadeDB has no constraint object: a UNIQUE constraint is a unique index named after its type and properties, a NOT
 * NULL constraint is the MANDATORY flag of a property, a NODE KEY is both, and a property type constraint is the declared
 * type of the property. None carries the name of the constraint, so the name is recorded as a custom value of the
 * constrained type ({@value #KEY_PREFIX}{@code <name>}), which persists with the schema and replicates with it. A constraint
 * created without a name is recorded under the name {@link #generatedName} gives it, so every constraint Cypher creates can
 * be listed and dropped (#9706). The entry holds:
 * <ul>
 *   <li>{@code kind} and {@code properties} - what the constraint requires</li>
 *   <li>{@code index} - the unique index this constraint created, absent when the index was already there</li>
 *   <li>{@code replacedIndex} - the index that unique one took the place of, as a type holds one per property set: its name, its
 *   definition and what Cypher recorded about it, so dropping the constraint puts it back (issue #16374). Absent when there was
 *   none, and from an entry an older version wrote</li>
 *   <li>{@code mandatory} - the properties whose MANDATORY flag this constraint turned on</li>
 *   <li>{@code declared} - the properties this constraint declared, which were undeclared before it (#9706)</li>
 *   <li>{@code previous} - for a type constraint that changed the type of a declared property, the declaration it
 *   replaced, so dropping it puts that declaration back (#9706)</li>
 *   <li>{@code declaredType} and {@code propertyType} - for a type constraint, the ArcadeDB type it declared (with the
 *   {@code dimension} of a vector) and the Cypher type it was written with</li>
 *   <li>{@code bounds} - for a vector type constraint, the properties whose MIN and MAX it set to the dimension (#10862)</li>
 * </ul>
 * Only what the statement CREATED is owned, so dropping the constraint never removes an index, a flag or a declaration
 * that was there before it. Ownership passes to another constraint on the same type that still requires the same thing (a
 * NOT NULL and a NODE KEY over one property, a UNIQUE and a NODE KEY over one property set, any constraint but a UNIQUE
 * over a property another one declared), so dropping one of the two leaves the other enforced and dropping the second removes what
 * neither needs any more.
 */
final class CypherConstraintRegistry {
  static final String KEY_PREFIX = "cypher.constraint.";
  /** The custom value of a type that records the properties an index declared for itself: {@code <prefix><index name>} (#13725). */
  static final String INDEX_DECLARED_PREFIX = "cypher.index.declared.";
  private static final String REPLACED_INDEX = "replacedIndex";
  // One monitor per open database, held only by the constraint statements themselves: never the schema's own monitor, which
  // the schema takes internally while it changes files. Kept on the database instance, so a database closed or dropped takes its
  // monitor with it. Not in a static map keyed by the database: two instances on one path are equal, so a weak map kept the key
  // of the instance opened first and dropped the monitor of the open one when that first instance was collected (#15848)
  private static final String LOCK_NAME = "cypher.constraint.lock";

  /** Changes the declared type of a property, keeping the rest of its declaration: the engine's retype. */
  @FunctionalInterface
  interface Retyper {
    void retype(DocumentType type, Property property, Type newType, String newOfType);
  }

  /**
   * What a constraint statement created, recorded under the constraint's name so dropping it undoes exactly that.
   *
   * @param ownedIndex     the unique index it created, or null
   * @param replacedIndex  the index that unique index took the place of ({@link #describeReplacedIndex}), or null
   * @param ownedMandatory the properties whose MANDATORY flag it turned on
   * @param declared       the properties it declared, undeclared before it
   * @param previous       for a type constraint, the declarations it replaced, by property
   * @param declaredType   for a type constraint, the ArcadeDB type it declared, otherwise null
   * @param declaredOfType for a type constraint over a list, its element type
   * @param dimension      for a vector type constraint, its dimension, otherwise {@link CypherTypeName#NO_DIMENSION}
   * @param ownedBounds    for a vector type constraint, the properties whose MIN and MAX it set to the dimension
   * @param propertyType   for a type constraint, the Cypher type it was written with
   */
  record Ownership(String ownedIndex, JSONObject replacedIndex, List<String> ownedMandatory, List<String> declared,
                   JSONObject previous, Type declaredType, String declaredOfType, int dimension, List<String> ownedBounds, String propertyType) {
  }

  /** A constraint as recorded, for listing. */
  record Entry(String name, ConstraintKind kind, List<String> properties, String index, List<String> declared, String propertyType) {
  }


  private CypherConstraintRegistry() {
  }

  /**
   * The monitor that serializes the constraint statements of a database, so checking a name and recording it are one step.
   * It is local to this JVM, which is enough: a constraint statement changes the schema, so in an HA cluster a replica forwards
   * it to the leader and only the leader runs it, and the replicas receive the recorded entries with the schema.
   * <p>
   * Every wrapper delegates {@link DatabaseInternal#getWrappers()} down to the embedded instance, so the monitor does not depend on
   * which layer the caller holds.
   */
  static Object lockFor(final DatabaseInternal database) {
    return database.getWrappers().computeIfAbsent(LOCK_NAME, k -> new Object());
  }

  /**
   * The name a constraint created without one is recorded under: the type, the properties and what is required, as in
   * {@code constraint_Person_email_unique}. It is deterministic, so the same unnamed statement names the same constraint, and
   * it is the name {@code SHOW CONSTRAINTS} lists the same requirement under when it was declared outside Cypher.
   */
  static String generatedName(final String typeName, final ConstraintKind kind, final List<String> properties) {
    return generatedName(typeName, properties, switch (kind) {
      case UNIQUE -> "unique";
      case KEY -> "key";
      case NOT_NULL -> "existence";
      case TYPED -> "type";
    });
  }

  static String generatedName(final String typeName, final List<String> properties, final String suffix) {
    return "constraint_" + typeName + "_" + String.join("_", properties) + "_" + suffix;
  }

  /**
   * A generated name no recorded constraint and no index holds yet. The name joins the properties with {@code _}, so two
   * property sets can spell it the same ({@code [a_b, c]} and {@code [a, b_c]}): the second one takes the first free
   * {@code <name>_2}, {@code <name>_3}, ... rather than being mistaken for the first.
   */
  static String freeGeneratedName(final Schema schema, final String typeName, final ConstraintKind kind,
      final List<String> properties) {
    final String base = generatedName(typeName, kind, properties);
    String candidate = base;
    for (int i = 2; findOwner(schema, candidate) != null || schema.existsIndex(candidate); i++)
      candidate = base + "_" + i;
    return candidate;
  }

  /**
   * Returns the type holding the constraint with that name, or null if no recorded constraint has it. Names are unique
   * across the database, as in Neo4j.
   */
  static DocumentType findOwner(final Schema schema, final String name) {
    if (name == null)
      return null;
    final String key = KEY_PREFIX + name;
    for (final DocumentType type : schema.getTypes())
      if (type.getCustomValue(key) != null)
        return type;
    return null;
  }

  static void register(final DocumentType type, final String name, final ConstraintKind kind, final String[] properties,
      final Ownership owned) {
    final JSONObject entry = new JSONObject();
    entry.put("kind", kind.name());
    entry.put("properties", new JSONArray(properties));
    if (owned.ownedIndex() != null)
      entry.put("index", owned.ownedIndex());
    if (owned.replacedIndex() != null)
      entry.put(REPLACED_INDEX, owned.replacedIndex());
    entry.put("mandatory", new JSONArray(owned.ownedMandatory()));
    if (!owned.declared().isEmpty())
      entry.put("declared", new JSONArray(owned.declared()));
    if (owned.previous() != null && !owned.previous().isEmpty())
      entry.put("previous", owned.previous());
    if (owned.declaredType() != null) {
      final JSONObject declaredType = declaration(owned.declaredType(), owned.declaredOfType());
      if (owned.dimension() != CypherTypeName.NO_DIMENSION)
        declaredType.put("dimension", owned.dimension());
      entry.put("declaredType", declaredType);
    }
    if (!owned.ownedBounds().isEmpty())
      entry.put("bounds", new JSONArray(owned.ownedBounds()));
    if (owned.propertyType() != null)
      entry.put("propertyType", owned.propertyType());
    type.setCustomValue(KEY_PREFIX + name, entry.toString());
  }

  /**
   * Gives the constraint recorded on the type under {@code name} the unique index a statement built for it: one that asked for the
   * same constraint while its index was gone, and so records none of its own.
   */
  static void ownIndex(final DocumentType type, final String name, final String ownedIndex, final JSONObject replacedIndex) {
    final JSONObject entry = entry(type, KEY_PREFIX + name);
    if (entry == null)
      return;
    entry.put("index", ownedIndex);
    if (replacedIndex != null)
      entry.put(REPLACED_INDEX, replacedIndex);
    type.setCustomValue(KEY_PREFIX + name, entry.toString());
  }

  /**
   * The index a constraint took the place of, as its entry records it, or null when it replaced none: its definition, and what Cypher
   * recorded on the type about it (its kind, the properties it declared). Changes nothing: {@link #forgetReplacedIndex} does, once the
   * entry is stored.
   */
  static JSONObject describeReplacedIndex(final DocumentType type, final PendingIndexRebuild replaced) {
    if (replaced == null)
      return null;
    final JSONObject json = new JSONObject().put("name", replaced.name()).put("definition", replaced.toJSON());
    final Object kind = type.getCustomValue(CypherIndexKinds.KEY_PREFIX + replaced.name());
    if (kind != null)
      json.put("kind", kind.toString());
    final List<String> declared = indexDeclared(type, INDEX_DECLARED_PREFIX + replaced.name());
    if (!declared.isEmpty())
      json.put("declared", new JSONArray(declared));
    return json;
  }

  /**
   * Removes from the type what Cypher recorded about an index a constraint replaced: the name is free from now on, and another index
   * created under it must not inherit it.
   */
  static void forgetReplacedIndex(final DocumentType type, final PendingIndexRebuild replaced) {
    if (replaced == null)
      return;
    CypherIndexKinds.record(type, replaced.name(), IndexKind.RANGE);
    if (type.getCustomValue(INDEX_DECLARED_PREFIX + replaced.name()) != null)
      forgetIndexDeclaration(type, replaced.name());
  }

  /**
   * Puts back the index a dropped constraint took the place of (issue #16374), once the unique index is gone. Nothing is done when an
   * index is on the properties already: one created since, or the one an earlier, failed, drop put back. A name taken since by
   * another index or constraint stays with it, and the index is created under the name derived from the type.
   * <p>
   * A failure that a retry can solve is raised, with the entry still in place for it. Any other is only logged: the uniqueness is
   * lifted already, and a definition that cannot be built over the data stored since would make the constraint impossible to drop.
   */
  private static void restoreReplacedIndex(final Schema schema, final DocumentType type, final String droppedKey,
      final JSONObject replaced) {
    try {
      // the type may have been renamed since
      final PendingIndexRebuild recorded = PendingIndexRebuild.fromJSON(replaced.getString("name"),
          replaced.getJSONObject("definition")).withTypeName(type.getName());
      if (((LocalDocumentType) type).getIndexByProperties(recorded.propertyNames(), recorded.indexType()) != null)
        return;
      final PendingIndexRebuild definition = recorded.withName(freeNameFor(schema, recorded, droppedKey));
      if (recorded.hasManualName() && !definition.name().equals(recorded.name()))
        LogManager.instance().log(CypherConstraintRegistry.class, Level.WARNING,
            "The index '%s' of type '%s' that a dropped constraint had replaced is created again as '%s': another index or constraint "
                + "has taken its name since", null, recorded.name(), type.getName(), definition.name());

      // Before the index, so the retry of a drop that failed in between finds them there with the index
      if (IndexKind.POINT.name().equals(replaced.getString("kind", null)))
        CypherIndexKinds.record(type, definition.name(), IndexKind.POINT);
      final List<String> declared = toStrings(replaced.getJSONArray("declared", new JSONArray()));
      if (!declared.isEmpty())
        recordIndexDeclaration(type, definition.name(), declared);
      try {
        // an index a super type holds on the same properties does not stand for the type's own one
        definition.create(schema, builder -> builder.withReplayOfOwnIndex(true));
      } catch (final NeedRetryException e) {
        throw e;
      } catch (final RuntimeException e) {
        forgetReplacedIndex(type, definition);
        throw e;
      }
    } catch (final NeedRetryException e) {
      throw e;
    } catch (final RuntimeException e) {
      LogManager.instance().log(CypherConstraintRegistry.class, Level.WARNING,
          "Cannot create again the index '%s' of type '%s' that a dropped constraint had replaced: the constraint is dropped, create "
              + "the index with CREATE INDEX", e, replaced.getString("name", null), type.getName());
    }
  }

  /** The name to put a replaced index back under: its own, or the one derived from the type, numbered while it is taken as well. */
  private static String freeNameFor(final Schema schema, final PendingIndexRebuild definition, final String droppedKey) {
    if (definition.hasManualName() && !isNameTaken(schema, definition.name(), droppedKey))
      return definition.name();
    final String derived = LocalDocumentType.defaultIndexName(definition.typeName(), definition.propertyNames(), definition.indexType());
    String candidate = derived;
    for (int i = 2; isNameTaken(schema, candidate, droppedKey); i++)
      candidate = derived + "_" + i;
    return candidate;
  }

  /** Whether an index, or a constraint other than the one being dropped, has the name. */
  private static boolean isNameTaken(final Schema schema, final String name, final String droppedKey) {
    final LocalSchema local = schema.getEmbedded();
    return schema.existsIndex(name) || local.getUnavailableIndex(name) != null || local.getPendingIndexRebuild(name) != null
        || MultiTypeIndexes.find(schema, name) != null || !droppedKey.equals(KEY_PREFIX + name) && findOwner(schema, name) != null;
  }

  /** A property declaration as recorded: its type and, for a collection, its element type. */
  static JSONObject declaration(final Type type, final String ofType) {
    final JSONObject declaration = new JSONObject().put("type", type.name());
    if (ofType != null)
      declaration.put("of", ofType);
    return declaration;
  }

  /** The constraints recorded on the type, in no particular order; an unreadable entry is skipped. */
  static List<Entry> entries(final DocumentType type) {
    final List<Entry> entries = new ArrayList<>();
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX))
        continue;
      final JSONObject entry = entry(type, key);
      final ConstraintKind kind = entry != null ? kindOf(entry) : null;
      if (kind == null)
        continue;
      entries.add(new Entry(key.substring(KEY_PREFIX.length()), kind, toStrings(entry.getJSONArray("properties", new JSONArray())),
          entry.getString("index", null), toStrings(entry.getJSONArray("declared", new JSONArray())),
          entry.getString("propertyType", null)));
    }
    return entries;
  }

  /**
   * The name of a constraint on the type that requires exactly the same thing, or null. A type constraint is the same only
   * with the same declared type, and a vector type constraint only with the same dimension.
   */
  static String findEquivalent(final DocumentType type, final ConstraintKind kind, final List<String> properties,
      final Type declaredType, final String declaredOfType, final int dimension) {
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX))
        continue;
      final JSONObject entry = entry(type, key);
      if (entry == null || kindOf(entry) != kind || !toStrings(entry.getJSONArray("properties", new JSONArray())).equals(properties))
        continue;
      if (kind != ConstraintKind.TYPED || sameDeclaration(entry.getJSONObject("declaredType", null), declaredType, declaredOfType,
          dimension))
        return key.substring(KEY_PREFIX.length());
    }
    return null;
  }

  /**
   * Whether the constraint recorded on the type under {@code name} requires exactly what is described, with the equivalence
   * {@link #findEquivalent} applies: the same name asked for twice with the same definition, which Neo4j answers as an
   * equivalent schema rule rather than as a taken name (issue #13664).
   */
  static boolean requiresTheSame(final DocumentType type, final String name, final ConstraintKind kind, final List<String> properties,
      final Type declaredType, final String declaredOfType, final int dimension) {
    final JSONObject entry = entry(type, KEY_PREFIX + name);
    if (entry == null || kindOf(entry) != kind || !toStrings(entry.getJSONArray("properties", new JSONArray())).equals(properties))
      return false;
    return kind != ConstraintKind.TYPED || sameDeclaration(entry.getJSONObject("declaredType", null), declaredType, declaredOfType,
        dimension);
  }

  /** The kind of the constraint recorded on the type under {@code name}, or null when none is recorded there. */
  static ConstraintKind kindOf(final DocumentType type, final String name) {
    final JSONObject entry = entry(type, KEY_PREFIX + name);
    return entry != null ? kindOf(entry) : null;
  }

  /**
   * The name of a type constraint on the type that requires another type of one of these properties, or null. A property
   * has one declared type, so two type constraints that disagree cannot both hold: as in Neo4j, the second is refused rather
   * than silently replacing the first.
   */
  static String findConflictingTyped(final DocumentType type, final List<String> properties, final Type declaredType,
      final String declaredOfType, final int dimension) {
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX))
        continue;
      final JSONObject entry = entry(type, key);
      if (entry == null || kindOf(entry) != ConstraintKind.TYPED)
        continue;
      for (final String property : toStrings(entry.getJSONArray("properties", new JSONArray())))
        if (properties.contains(property) && !sameDeclaration(entry.getJSONObject("declaredType", null), declaredType, declaredOfType,
            dimension))
          return key.substring(KEY_PREFIX.length());
    }
    return null;
  }

  /** The name of the constraint that created this index, or null when no recorded constraint owns it. */
  static String findIndexOwner(final Schema schema, final String indexName) {
    for (final DocumentType type : schema.getTypes())
      for (final String key : type.getCustomKeys()) {
        if (!key.startsWith(KEY_PREFIX))
          continue;
        final JSONObject entry = entry(type, key);
        if (entry != null && indexName.equals(ownedIndex(type, entry)))
          return key.substring(KEY_PREFIX.length());
      }
    return null;
  }

  /**
   * The name the unique index a constraint owns has now, or null when it owns none or the index is gone. The recorded name is derived
   * from the type, and a rename of the type moves the index to the name derived from the new one. The recorded name can by then be
   * that of an index of another type, which is not the constraint's.
   */
  private static String ownedIndex(final DocumentType type, final JSONObject entry) {
    final String recorded = entry.getString("index", null);
    if (recorded == null || type.getName().equals(indexTypeName(type.getSchema(), recorded)))
      return recorded;
    final String renamed = LocalDocumentType.defaultIndexName(type.getName(), toStrings(entry.getJSONArray("properties", new JSONArray())),
        Schema.INDEX_TYPE.LSM_TREE);
    return !renamed.equals(recorded) && type.getName().equals(indexTypeName(type.getSchema(), renamed)) ? renamed : null;
  }

  /**
   * Whether a recorded constraint of that name enforces through a unique index, which is how {@code SHOW INDEXES} lists that
   * index: under the constraint's name, as Neo4j does.
   */
  static boolean enforcesThroughIndex(final Schema schema, final String constraintName) {
    final DocumentType type = findOwner(schema, constraintName);
    if (type == null)
      return false;
    for (final Entry entry : entries(type))
      if (entry.name().equals(constraintName) && (entry.kind() == ConstraintKind.UNIQUE || entry.kind() == ConstraintKind.KEY)
          && uniqueIndexOver(type, entry.properties()) != null)
        return true;
    return false;
  }

  /**
   * Records that an index created the declarations of these properties for itself: a vector index reads its property as an
   * {@code ARRAY_OF_FLOATS}, so a Cypher {@code CREATE VECTOR INDEX} declares an undeclared one (#10678). The declaration is part
   * of the index, as a declaration a constraint makes for itself is part of that constraint (the {@code declared} of its entry):
   * {@code SHOW CONSTRAINTS} does not list it as a type constraint of its own, and dropping the index undoes it (issue #13725).
   * Stored as a custom value of the indexed type, which persists with the schema and replicates with it.
   */
  static void recordIndexDeclaration(final DocumentType type, final String indexName, final List<String> declared) {
    // a marker whose index is gone (dropped by SQL, or by any path but Cypher DROP INDEX) would come back to life with a later
    // index of the same name: it goes now, before it can claim a declaration it never made
    clearStaleIndexDeclarations(type);
    type.setCustomValue(INDEX_DECLARED_PREFIX + indexName, new JSONArray(declared).toString());
  }

  /**
   * The properties of the type declared by an index of THIS type that still exists: what is part of that index, not a
   * constraint. A marker is matched by the name and the type of its index, so an index of the same name on another type, created
   * after the one that wrote the marker was dropped outside Cypher, claims nothing here.
   */
  static Set<String> declaredByIndexes(final DocumentType type) {
    Set<String> declared = null;
    for (final String key : type.getCustomKeys())
      if (key.startsWith(INDEX_DECLARED_PREFIX) && isIndexOfType(type, key.substring(INDEX_DECLARED_PREFIX.length()))) {
        if (declared == null)
          declared = new HashSet<>();
        declared.addAll(indexDeclared(type, key));
      }
    return declared == null ? Set.of() : declared;
  }

  /** Forgets what the index declared, without touching the declarations: the statement that made them is taking them back itself. */
  static void forgetIndexDeclaration(final DocumentType type, final String indexName) {
    type.setCustomValue(INDEX_DECLARED_PREFIX + indexName, null);
  }

  /** The name of the type the index is on, read before the index is dropped; {@code null} for an unknown index. */
  static String indexTypeName(final Schema schema, final String indexName) {
    if (schema.existsIndex(indexName))
      return schema.getIndexByName(indexName).getTypeName();
    // an index whose first page is lost is only a definition (issue #16253)
    final UnavailableIndex unavailable = schema.getEmbedded().getUnavailableIndex(indexName);
    return unavailable != null ? unavailable.typeName() : null;
  }

  /**
   * Undoes what a dropped index declared for itself on the type it was on ({@link #indexTypeName}, read before the drop): the
   * declarations are removed unless something else needs them, which is a constraint over the property, another index that cannot do
   * without them, or anything the declaration carries besides its type ({@link #releaseDeclaration}). Called after the index is gone.
   * Only the marker of that type is read: a stale marker of the same name on another type is not the dropped index's.
   */
  static void releaseIndexDeclaration(final Schema schema, final String typeName, final String indexName) {
    if (typeName == null || !schema.existsType(typeName))
      return;
    final DocumentType type = schema.getType(typeName);
    final String key = INDEX_DECLARED_PREFIX + indexName;
    if (type.getCustomValue(key) == null)
      return;
    final List<String> declared = indexDeclared(type, key);
    type.setCustomValue(key, null);
    for (final String propertyName : declared) {
      // the one declaration an index makes is the ARRAY_OF_FLOATS of a vector index (#10678): a property of another type was
      // declared again since, by someone else, and is not the index's to take back
      final Property property = type.getPropertyIfExists(propertyName);
      if (property == null || property.getType() != Type.ARRAY_OF_FLOATS)
        continue;
      // a constraint created since over the property needs the declaration: it is handed over, as a dropped constraint hands
      // its own, so dropping that constraint later takes it back
      releaseDeclaration(type, null, propertyName);
    }
  }

  /**
   * The type among {@code typeNames} that holds the marker of the index, for an index already gone: a multi-label drop that
   * failed half-way dropped some member indexes, and its retry can no longer read their types from the schema. The member
   * indexes are named after their own type, so the marker is looked for only on the labels of the logical index.
   */
  static String typeHoldingIndexDeclaration(final Schema schema, final List<String> typeNames, final String indexName) {
    final String key = INDEX_DECLARED_PREFIX + indexName;
    for (final String typeName : typeNames)
      if (schema.existsType(typeName) && schema.getType(typeName).getCustomValue(key) != null)
        return typeName;
    return null;
  }

  /** Whether an index of that name exists and is on THIS type: a marker kept under the name of a gone index claims nothing. */
  static boolean isIndexOfType(final DocumentType type, final String indexName) {
    final Schema schema = type.getSchema();
    return schema.existsIndex(indexName) && type.getName().equals(schema.getIndexByName(indexName).getTypeName());
  }

  /** Removes the markers of the type whose index no longer exists on it: they claim nothing and must not be revived. */
  static void clearStaleIndexDeclarations(final DocumentType type) {
    List<String> stale = null;
    List<String> pendingMembers = null;
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(INDEX_DECLARED_PREFIX))
        continue;
      final String indexName = key.substring(INDEX_DECLARED_PREFIX.length());
      if (isIndexOfType(type, indexName))
        continue;
      // a member of a logical index still registered was taken by a drop that failed half-way: its retry needs the marker
      if (pendingMembers == null)
        pendingMembers = MultiTypeIndexes.ownedIndexNames(type.getSchema());
      if (pendingMembers.contains(indexName))
        continue;
      if (stale == null)
        stale = new ArrayList<>();
      stale.add(key);
    }
    if (stale != null)
      for (final String key : stale)
        type.setCustomValue(key, null);
  }

  /** The properties an index-declaration entry holds; an entry this class did not write claims nothing. */
  private static List<String> indexDeclared(final DocumentType type, final String key) {
    final Object value = type.getCustomValue(key);
    if (!(value instanceof String text))
      return List.of();
    try {
      return toStrings(new JSONArray(text));
    } catch (final RuntimeException e) {
      return List.of();
    }
  }

  /**
   * Drops the named constraint, undoing what it owns unless another constraint on the same type still requires it.
   * <p>
   * A type constraint that replaced the declaration of a property puts that declaration back first, before anything else is
   * undone: it is the one step that can be refused (a record written since does not fit the old type), and a refusal then
   * leaves the constraint whole. While another type constraint declaring the same type of the property is still there, the
   * declaration to restore passes to it instead, and is restored when the last of them is dropped. A property the constraint
   * declared is undeclared, which is what lifts a type restriction in a schema that has no "any" type, unless another
   * constraint still needs it declared (another type constraint, or a NOT NULL or a NODE KEY, whose MANDATORY flag lives on the
   * declaration): that one then owns the declaration, and the property is undeclared when the last of them goes. An index over the
   * property, the one of a uniqueness constraint included, does not keep it: it is over an undeclared property then (#15553). A
   * declaration that also carries what no constraint created (a READONLY flag, a DEFAULT, bounds set with SQL) is left in
   * place, as is anything a statement outside Cypher still depends on. The index the constraint's unique index took the place of is
   * created again last, or passes to the constraint the unique index passes to (issue #16374).
   * <p>
   * The steps are separate schema changes, not one atomic one. Each is safe to repeat, which is what makes a retry after a
   * failure part-way through converge: the entry is removed last so the name is still there to retry with, an index
   * already gone is skipped, a flag already cleared is left alone, and a property already handed to an heir is not added
   * to it twice. An entry whose index or property was removed by other means (SQL {@code DROP INDEX}, {@code DROP
   * PROPERTY}) is still a constraint by that name, and dropping it succeeds with nothing left to undo.
   *
   * @return false if no recorded constraint has that name
   */
  static boolean drop(final Schema schema, final String name, final Retyper retyper) {
    final DocumentType type = findOwner(schema, name);
    if (type == null)
      return false;

    final String key = KEY_PREFIX + name;
    final JSONObject entry = entry(type, key);
    if (entry == null) {
      // unreadable: it can be forgotten, but there is nothing it can be trusted to undo
      LogManager.instance().log(CypherConstraintRegistry.class, Level.WARNING,
          "Constraint '%s' on type '%s' has an unreadable record: dropping its name without undoing anything", name, type.getName());
      type.setCustomValue(key, null);
      return true;
    }

    // A vector's dimension bounds go first: the declaration it replaced is restored without them, so the old type never has to
    // carry an item count it cannot read. A refused restore puts them back, leaving the constraint whole (#10862)
    final List<String> clearedBounds = releaseBounds(type, key, entry);
    try {
      restorePreviousDeclarations(type, key, entry, retyper);
    } catch (final RuntimeException e) {
      final int dimension = dimensionOf(entry);
      if (dimension != CypherTypeName.NO_DIMENSION)
        for (final String propertyName : clearedBounds)
          try {
            final Property property = type.getPropertyIfExists(propertyName);
            if (property != null) {
              property.setMin(String.valueOf(dimension));
              property.setMax(String.valueOf(dimension));
            }
          } catch (final RuntimeException restoreFailure) {
            e.addSuppressed(restoreFailure);
          }
      throw e;
    }

    final List<String> properties = toStrings(entry.getJSONArray("properties", new JSONArray()));

    final String index = entry.getString("index", null);
    JSONObject replacedIndex = entry.getJSONObject(REPLACED_INDEX, null);
    if (index != null) {
      final String heir = findHeir(type, key, null, properties);
      if (heir != null) {
        final JSONObject heirEntry = entry(type, heir);
        heirEntry.put("index", index);
        // the index the unique one replaced goes back when the unique one goes, with the last constraint that needs it
        if (replacedIndex != null)
          heirEntry.put(REPLACED_INDEX, replacedIndex);
        replacedIndex = null;
        type.setCustomValue(heir, heirEntry.toString());
      } else {
        final String owned = ownedIndex(type, entry);
        if (owned != null)
          schema.dropIndex(owned);
      }
    }

    for (final String propertyName : toStrings(entry.getJSONArray("mandatory", new JSONArray()))) {
      final String heir = findHeir(type, key, propertyName, null);
      if (heir != null) {
        final JSONObject heirEntry = entry(type, heir);
        final JSONArray heirMandatory = heirEntry.getJSONArray("mandatory", new JSONArray());
        if (!toStrings(heirMandatory).contains(propertyName)) {
          heirEntry.put("mandatory", heirMandatory.put(propertyName));
          type.setCustomValue(heir, heirEntry.toString());
        }
      } else {
        final Property property = type.getPropertyIfExists(propertyName);
        if (property != null && property.isMandatory())
          property.setMandatory(false);
      }
    }

    for (final String propertyName : toStrings(entry.getJSONArray("declared", new JSONArray())))
      releaseDeclaration(type, key, propertyName);

    // After the declarations, so an index that was over an undeclared property is over one again, and does not keep it declared
    if (replacedIndex != null)
      restoreReplacedIndex(schema, type, key, replacedIndex);

    // Forgotten last, so a failure undoing the above leaves the name in place for a retry
    type.setCustomValue(key, null);
    return true;
  }

  /**
   * Releases the MIN and MAX a vector type constraint set to its dimension: handed to another type constraint over the same
   * property that still requires them (an equivalent one, since a conflicting one is refused), otherwise cleared, as long as
   * they still are the dimension: bounds changed since by other means are not this constraint's to undo.
   *
   * @return the properties whose bounds were cleared
   */
  private static List<String> releaseBounds(final DocumentType type, final String droppedKey, final JSONObject entry) {
    final List<String> bounded = toStrings(entry.getJSONArray("bounds", new JSONArray()));
    if (bounded.isEmpty())
      return bounded;
    final int dimension = dimensionOf(entry);
    final String bound = String.valueOf(dimension);
    final List<String> cleared = new ArrayList<>(bounded.size());
    for (final String propertyName : bounded) {
      final String heir = findTypedHeir(type, droppedKey, propertyName, dimension);
      if (heir != null) {
        final JSONObject heirEntry = entry(type, heir);
        final JSONArray heirBounds = heirEntry.getJSONArray("bounds", new JSONArray());
        if (!toStrings(heirBounds).contains(propertyName)) {
          heirEntry.put("bounds", heirBounds.put(propertyName));
          type.setCustomValue(heir, heirEntry.toString());
        }
        continue;
      }
      final Property property = type.getPropertyIfExists(propertyName);
      if (property == null || dimension == CypherTypeName.NO_DIMENSION || !bound.equals(property.getMin()) || !bound.equals(
          property.getMax()))
        continue;
      property.setMin(null);
      property.setMax(null);
      cleared.add(propertyName);
    }
    return cleared;
  }

  /**
   * Finds a vector type constraint on the type, other than the one being dropped, over the property and with the same
   * dimension: the one that still requires the bounds.
   */
  private static String findTypedHeir(final DocumentType type, final String droppedKey, final String propertyName,
      final int dimension) {
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX) || key.equals(droppedKey))
        continue;
      final JSONObject candidate = entry(type, key);
      if (candidate != null && kindOf(candidate) == ConstraintKind.TYPED && dimensionOf(candidate) == dimension && toStrings(
          candidate.getJSONArray("properties", new JSONArray())).contains(propertyName))
        return key;
    }
    return null;
  }

  /**
   * Finds a type constraint on the type, other than the one being dropped, over the property and declaring exactly the same
   * type (element type and dimension included), or null.
   */
  private static String findEquivalentTyped(final DocumentType type, final String droppedKey, final String propertyName,
      final JSONObject declared) {
    final Type declaredType = typeOf(declared.getString("type", null));
    if (declaredType == null)
      return null;
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX) || key.equals(droppedKey))
        continue;
      final JSONObject candidate = entry(type, key);
      if (candidate != null && kindOf(candidate) == ConstraintKind.TYPED && toStrings(
          candidate.getJSONArray("properties", new JSONArray())).contains(propertyName) && sameDeclaration(
          candidate.getJSONObject("declaredType", null), declaredType, declared.getString("of", null),
          declared.getInt("dimension", CypherTypeName.NO_DIMENSION)))
        return key;
    }
    return null;
  }

  /** The dimension a recorded vector type constraint declared, or {@link CypherTypeName#NO_DIMENSION}. */
  private static int dimensionOf(final JSONObject entry) {
    final JSONObject declaredType = entry.getJSONObject("declaredType", null);
    return declaredType != null ? declaredType.getInt("dimension", CypherTypeName.NO_DIMENSION) : CypherTypeName.NO_DIMENSION;
  }

  /**
   * Puts back the declarations a type constraint replaced, as long as the property still has the type the constraint gave
   * it: a type changed since by other means is not this constraint's to undo.
   */
  private static void restorePreviousDeclarations(final DocumentType type, final String droppedKey, final JSONObject entry,
      final Retyper retyper) {
    final JSONObject previous = entry.getJSONObject("previous", null);
    final JSONObject declared = entry.getJSONObject("declaredType", null);
    if (previous == null || declared == null)
      return;
    for (final String propertyName : previous.keySet()) {
      final Property property = type.getPropertyIfExists(propertyName);
      if (property == null || !sameDeclaration(declared, property.getType(), property.getOfType(),
          declared.getInt("dimension", CypherTypeName.NO_DIMENSION))) {
        LogManager.instance().log(CypherConstraintRegistry.class, Level.FINE,
            "Type constraint on '%s.%s': the property no longer has the type the constraint declared, so the declaration it "
                + "replaced is not restored", type.getName(), propertyName);
        continue;
      }
      final JSONObject old = previous.getJSONObject(propertyName, null);
      final Type oldType = old != null ? typeOf(old.getString("type", null)) : null;
      if (oldType == null)
        continue;

      // another type constraint still requires what this one declared: it takes over the declaration to restore, which goes
      // back when the last of them is dropped, rather than being restored under it (#10862)
      final String heir = findEquivalentTyped(type, droppedKey, propertyName, declared);
      if (heir != null) {
        final JSONObject heirEntry = entry(type, heir);
        final JSONObject heirPrevious = heirEntry.getJSONObject("previous", new JSONObject());
        if (!heirPrevious.has(propertyName)) {
          heirPrevious.put(propertyName, old);
          heirEntry.put("previous", heirPrevious);
          type.setCustomValue(heir, heirEntry.toString());
        }
        continue;
      }
      try {
        retyper.retype(type, property, oldType, old.getString("of", null));
      } catch (final RuntimeException e) {
        throw new SchemaException("Cannot drop the type constraint on '" + type.getName() + "." + propertyName
            + "': it replaced the declaration " + oldType + (old.has("of") ? " OF " + old.getString("of") : "")
            + ", which cannot be restored: " + e.getMessage() + ". The constraint is still in place", e);
      }
    }
  }

  /**
   * Releases the declaration of a property: handed to another constraint that requires it, otherwise removed. A uniqueness constraint
   * says nothing about the type of the values, so it does not keep them converted to the one that goes (issue #15553): it takes the
   * declaration over only when that could not be removed, to remove it with the last of them.
   */
  private static void releaseDeclaration(final DocumentType type, final String droppedKey, final String propertyName) {
    String heir = findUser(type, droppedKey, propertyName, true);
    if (heir == null) {
      if (undeclareKeepingIndexes(type, propertyName))
        return;
      heir = findUser(type, droppedKey, propertyName, false);
    }
    if (heir != null)
      handDeclarationTo(type, heir, propertyName);
  }

  /**
   * As {@link #undeclareIfUnused}, for a declaration the indexes over the property are no reason to keep: an index over an undeclared
   * property keys it as text, and one built over the declaration is built again so.
   */
  static boolean undeclareKeepingIndexes(final DocumentType type, final String propertyName) {
    final Property property = type.getPropertyIfExists(propertyName);
    if (property == null)
      return true;
    if (!carriesOnlyItsType(property))
      return false;
    try {
      ((LocalDocumentType) type).dropPropertyKeepingIndexes(propertyName);
      return true;
    } catch (final NeedRetryException e) {
      throw e;
    } catch (final RuntimeException e) {
      LogManager.instance().log(CypherConstraintRegistry.class, Level.WARNING,
          "The declaration of '%s.%s' stays after the constraint that made it, so the values written are still converted to %s: %s", null,
          type.getName(), propertyName, property.getType(), e.getMessage());
      return false;
    }
  }

  /**
   * Hands the declaration of a property to another constraint that uses it. A type constraint that recorded the declaration
   * it replaced forgets it, since that declaration is the one leaving: dropping the heir later undeclares the property instead
   * of restoring it.
   */
  private static void handDeclarationTo(final DocumentType type, final String heir, final String propertyName) {
    final JSONObject heirEntry = entry(type, heir);
    final JSONObject heirPrevious = heirEntry.getJSONObject("previous", null);
    if (heirPrevious != null)
      heirPrevious.remove(propertyName);
    final JSONArray heirDeclared = heirEntry.getJSONArray("declared", new JSONArray());
    if (!toStrings(heirDeclared).contains(propertyName))
      heirEntry.put("declared", heirDeclared.put(propertyName));
    type.setCustomValue(heir, heirEntry.toString());
  }

  /**
   * Removes the declaration of a property when nothing but the declared type is left on it. Whatever else it carries - a
   * MANDATORY or NOT NULL flag, READONLY, a DEFAULT, bounds, a pattern, HIDDEN - was set by something other than the dropped
   * constraint and goes with the declaration, so the declaration stays; an index over the property keeps it too.
   */
  static boolean undeclareIfUnused(final DocumentType type, final String propertyName) {
    final Property property = type.getPropertyIfExists(propertyName);
    if (property == null)
      return true;
    if (!carriesOnlyItsType(property))
      return false;
    try {
      type.dropProperty(propertyName);
      return true;
    } catch (final SchemaException e) {
      // an index over the property, or a declared TIMESERIES column: the schema refuses, and the declaration stays
      return false;
    }
  }

  static boolean carriesOnlyItsType(final Property property) {
    return !property.isMandatory() && !property.isNotNull() && !property.isReadonly() && !property.isHidden()
        && property.getDefaultValueDefinition() == null && property.getMin() == null && property.getMax() == null
        && property.getRegexp() == null && !property.isExternal() && "none".equalsIgnoreCase(property.getCompression())
        && property.getCustomKeys().isEmpty();
  }

  /**
   * Finds a constraint on the type, other than the one being dropped, that still needs what is being released: with
   * {@code uniqueOver}, a UNIQUE or NODE KEY over exactly those properties IN THAT ORDER (an index over (a, b) is not the
   * index over (b, a), so the order is part of the index's identity); with {@code mandatoryProperty}, a NOT NULL or NODE KEY
   * covering it.
   */
  private static String findHeir(final DocumentType type, final String droppedKey, final String mandatoryProperty,
      final List<String> uniqueOver) {
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX) || key.equals(droppedKey))
        continue;
      final JSONObject candidate = entry(type, key);
      final ConstraintKind kind = candidate != null ? kindOf(candidate) : null;
      if (kind == null)
        continue;
      final List<String> properties = toStrings(candidate.getJSONArray("properties", new JSONArray()));
      if (uniqueOver != null) {
        if ((kind == ConstraintKind.UNIQUE || kind == ConstraintKind.KEY) && properties.equals(uniqueOver))
          return key;
      } else if ((kind == ConstraintKind.NOT_NULL || kind == ConstraintKind.KEY) && properties.contains(mandatoryProperty))
        return key;
    }
    return null;
  }

  /**
   * Finds a constraint on the type, other than the one being dropped, over the property: of any kind, or only one that
   * {@code requiresDeclaration}, which every kind but UNIQUE does.
   */
  private static String findUser(final DocumentType type, final String droppedKey, final String propertyName,
      final boolean requiresDeclaration) {
    for (final String key : type.getCustomKeys()) {
      if (!key.startsWith(KEY_PREFIX) || key.equals(droppedKey))
        continue;
      final JSONObject candidate = entry(type, key);
      final ConstraintKind kind = candidate != null ? kindOf(candidate) : null;
      if (kind != null && !(requiresDeclaration && kind == ConstraintKind.UNIQUE) && toStrings(
          candidate.getJSONArray("properties", new JSONArray())).contains(propertyName))
        return key;
    }
    return null;
  }

  /** Whether a recorded declaration is the given type, element type and, for a vector, dimension. */
  private static boolean sameDeclaration(final JSONObject declaration, final Type type, final String ofType, final int dimension) {
    if (declaration == null)
      return false;
    final String recordedOf = declaration.getString("of", null);
    return type.name().equals(declaration.getString("type", null)) && (recordedOf == null ? ofType == null : recordedOf.equals(ofType))
        && declaration.getInt("dimension", CypherTypeName.NO_DIMENSION) == dimension;
  }

  /** An entry this version does not know (written by a newer one) claims nothing here, and must not abort a drop. */
  private static ConstraintKind kindOf(final JSONObject entry) {
    try {
      return ConstraintKind.valueOf(entry.getString("kind", ""));
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  private static Type typeOf(final String name) {
    if (name == null)
      return null;
    try {
      return Type.valueOf(name);
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * Parses an entry, or returns null when the value is not one this class wrote (edited by hand, corrupted): such an entry
   * claims nothing, and must not abort the drop of another constraint.
   */
  private static JSONObject entry(final DocumentType type, final String key) {
    final Object value = type.getCustomValue(key);
    if (!(value instanceof String))
      return null;
    try {
      return new JSONObject((String) value);
    } catch (final RuntimeException e) {
      return null;
    }
  }

  private static List<String> toStrings(final JSONArray array) {
    final List<String> result = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++)
      result.add(array.getString(i));
    return result;
  }

  /** The unique index of the type over exactly these properties, in this order, or null. */
  static TypeIndex uniqueIndexOver(final DocumentType type, final List<String> properties) {
    for (final TypeIndex index : type.getAllIndexes(false))
      if (index.isUnique() && index.getPropertyNames().equals(properties))
        return index;
    return null;
  }
}
