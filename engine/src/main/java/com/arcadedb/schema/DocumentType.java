package com.arcadedb.schema;/*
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

import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * Schema Document Type.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@ExcludeFromJacocoGeneratedReport
public interface DocumentType {
  String getName();

  void rename(String newName);

  MutableDocument newRecord();

  /**
   * True if a schema mutation invalidated the partition mapping for existing records (bucket
   * add/drop on a partitioned type, or strategy change on populated data). Cleared by a
   * successful {@code REBUILD TYPE ... WITH repartition = true}. Default {@code false} for
   * implementations that don't track it (e.g. unpartitioned types, view types). Exposed on
   * the interface so consumers - including remote clients - can read it without down-casting
   * to a specific implementation.
   */
  default boolean isNeedsRepartition() {
    return false;
  }

  default byte getType() {
    return Document.RECORD_TYPE;
  }

  RecordEvents getEvents();

  Set<String> getPolymorphicPropertiesWithDefaultDefined();

  /**
   * Fills in this type's (polymorphic) default values on the properties of {@code document} that are missing: the rule of a
   * record create, where a property set to NULL on purpose stays NULL (issue #10194).
   * <p>
   * Issue #6134: this is the single definition of the rule. It used to be written twice - once in
   * {@code LocalDatabase.setDefaultValues}, for every record create, and once in {@code ApplyDefaultsStep}, for
   * {@code UPDATE ... APPLY DEFAULTS} and the SQL insert plan - and the two disagreed on what to do when the default
   * evaluates to {@code null}. A default that yields {@code null} fills in nothing, so the property is left untouched
   * rather than explicitly set to {@code null}: {@code has()} stays false and the key stays out of the serialized
   * record. That also keeps {@code NOTNULL} pointing at the real gap, since {@code DocumentValidator} only raises
   * "cannot be null" for a property that is present.
   */
  default void applyDefaultValues(final MutableDocument document) {
    applyDefaultValues(document, false);
  }

  /**
   * Fills in this type's (polymorphic) default values on the properties of {@code document} that are missing, and with
   * {@code fillExplicitNulls} on the ones that are present and null too.
   * <p>
   * Issue #10194: a record CREATE passes {@code false}. A default supplies the value of a property the record does not carry;
   * a property the caller set to NULL on purpose is stored as NULL, as in SQL. {@code UPDATE ... APPLY DEFAULTS} passes
   * {@code true}, because filling what is null is exactly what that statement asks for.
   */
  default void applyDefaultValues(final MutableDocument document, final boolean fillExplicitNulls) {
    final Set<String> withDefault = getPolymorphicPropertiesWithDefaultDefined();
    if (withDefault.isEmpty())
      return;

    // Issue #14766: two super types can both declare a name, and the records of this type are held to both declarations (a
    // MANDATORY on the second one included), so the default is the first one, in lineage order, among the declarations that
    // govern the name, not the default of the first declaration only. Iterating the declarations rather than looking each name
    // up also keeps issue #6799 closed: on the plan-step path (ApplyDefaultsStep), which holds no database lock, a DROP PROPERTY
    // committing between the read of the names and a lookup would leave a name with nothing behind it.
    for (final Property property : getPolymorphicProperties()) {
      final String propertyName = property.getName();
      if (!withDefault.contains(propertyName))
        continue;
      if (fillExplicitNulls ? document.get(propertyName) == null : !document.has(propertyName)) {
        final Object defaultValue = property.getDefaultValue();
        if (defaultValue != null)
          document.set(propertyName, defaultValue);
      }
    }
  }

  /**
   * The first property, declared here or inherited, that applies to a record created WITHOUT that property: a
   * {@code MANDATORY} one, which a record must carry, or one with a default value, which a record is given. The rule
   * {@code DocumentValidator} and {@link #applyDefaultValues} apply on every record create, and therefore the one an edge
   * stored without a record (a LIGHTWEIGHT one) can never honour (issues #9019 and #9846). An optional property, or one
   * that only constrains a value that is present ({@code NOT NULL}, {@code MIN}, {@code MAX}, {@code REGEXP}), is not
   * such a property.
   *
   * @return the property, or {@code null} when the type has none
   */
  default Property findPropertyAppliedToEmptyRecord() {
    for (final Property property : getPolymorphicProperties())
      if (property.isMandatory() || property.hasDefaultFillingInAValue())
        return property;
    return null;
  }

  DocumentType addSuperType(String superName);

  DocumentType addSuperType(DocumentType superType);

  DocumentType removeSuperType(String superTypeName);

  DocumentType removeSuperType(DocumentType superType);

  boolean instanceOf(String type);

  List<DocumentType> getSuperTypes();

  DocumentType setSuperTypes(List<DocumentType> newSuperTypes);

  List<DocumentType> getSubTypes();

  Set<String> getAliases();

  DocumentType setAliases(Set<String> aliases);

  Set<String> getPropertyNames();

  Collection<? extends Property> getProperties();

  Collection<? extends Property> getPolymorphicProperties();

  Set<String> getPolymorphicPropertyNames();

  Property createProperty(String propertyName, String propertyType);

  Property createProperty(String propertyName, Class<?> propertyType);

  default Property createProperty(String propName, JSONObject prop) {
    return createProperty(propName, prop, (attribute, e) -> {
      throw e;
    });
  }

  /**
   * Creates the property {@code prop} describes, in the JSON form of {@link Property#toJSON()}, applying each attribute on its
   * own: an attribute whose setter refuses the value is handed to {@code onRefusedAttribute} with the refusal, under its JSON key
   * ({@code "custom.<key>"} for a custom value), and the next attribute is applied whatever the handler does unless it throws.
   * The schema loader uses this to restore every attribute it can rather than abandon the rest of the schema on the first one it
   * cannot (issue #11301). A refusal to create the property itself is thrown.
   * <p>
   * The custom values are one step: all of them are checked, each refused one handed to {@code onRefusedAttribute}, before the
   * accepted ones are set together ({@link LocalProperty#setCustomValues}, issue #14831). A handler therefore sees the property
   * without any of the custom values of {@code prop}, and one that throws leaves the property without them. A refusal of the whole
   * step (the schema permission, the schema frame) is handed to it once per custom value, as {@code "custom.<key>"}.
   */
  default Property createProperty(final String propName, final JSONObject prop,
      final BiConsumer<String, RuntimeException> onRefusedAttribute) {
    return createProperty(propName, prop, onRefusedAttribute, Property::setDefaultValue);
  }

  /**
   * As {@link #createProperty(String, JSONObject, BiConsumer)}, with the default handed to {@code defaultSetter} together with the
   * property. {@link Property#setDefaultValue} records the calling user as the creator of the default, whatever {@code prop} says: a
   * caller that puts back a default this database already has sets it with the creator it had.
   */
  default Property createProperty(final String propName, final JSONObject prop,
      final BiConsumer<String, RuntimeException> onRefusedAttribute, final BiConsumer<Property, Object> defaultSetter) {
    final Property p = createProperty(propName, prop.getString("type"));

    applyAttribute(prop, "of", onRefusedAttribute, () -> p.setOfType(prop.getString("of")));
    applyAttribute(prop, "default", onRefusedAttribute, () -> defaultSetter.accept(p, prop.get("default")));
    applyAttribute(prop, "readonly", onRefusedAttribute, () -> p.setReadonly(prop.getBoolean("readonly")));
    applyAttribute(prop, "mandatory", onRefusedAttribute, () -> p.setMandatory(prop.getBoolean("mandatory")));
    applyAttribute(prop, "notNull", onRefusedAttribute, () -> p.setNotNull(prop.getBoolean("notNull")));
    applyAttribute(prop, "hidden", onRefusedAttribute, () -> p.setHidden(prop.getBoolean("hidden")));
    applyAttribute(prop, "external", onRefusedAttribute, () -> p.setExternal(prop.getBoolean("external")));
    applyAttribute(prop, "compression", onRefusedAttribute, () -> p.setCompression(prop.getString("compression")));
    applyAttribute(prop, "max", onRefusedAttribute, () -> p.setMax(prop.getString("max")));
    applyAttribute(prop, "min", onRefusedAttribute, () -> p.setMin(prop.getString("min")));
    applyAttribute(prop, "regexp", onRefusedAttribute, () -> p.setRegexp(prop.getString("regexp")));

    if (prop.has("custom")) {
      final Map<String, Object> custom = prop.getJSONObject("custom").toMap();
      // All of them in one copy of the property's map: set one by one, each copies the values before it (#14831)
      if (p instanceof LocalProperty local)
        local.setCustomValues(custom, (key, e) -> onRefusedAttribute.accept("custom." + key, e));
      else
        for (final Map.Entry<String, Object> entry : custom.entrySet())
          try {
            p.setCustomValue(entry.getKey(), entry.getValue());
          } catch (final RuntimeException e) {
            onRefusedAttribute.accept("custom." + entry.getKey(), e);
          }
    }

    return p;
  }

  private static void applyAttribute(final JSONObject prop, final String attribute,
      final BiConsumer<String, RuntimeException> onRefusedAttribute, final Runnable setter) {
    if (!prop.has(attribute))
      return;
    try {
      setter.run();
    } catch (final RuntimeException e) {
      onRefusedAttribute.accept(attribute, e);
    }
  }

  Property createProperty(String propertyName, Type propertyType);

  Property createProperty(String propertyName, Type propertyType, String ofType);

  Property getOrCreateProperty(String propertyName, String propertyType);

  Property getOrCreateProperty(String propertyName, String propertyType, String ofType);

  Property getOrCreateProperty(String propertyName, Class<?> propertyType);

  Property getOrCreateProperty(String propertyName, Type propertyType);

  Property getOrCreateProperty(String propertyName, Type propertyType, String ofType);

  Property dropProperty(String propertyName);

  /**
   * Renames a property in place. See {@link Property#rename(String)}, which delegates here, for the full contract:
   * schema-metadata-only, existing documents are not touched or revisited.
   *
   * @param propertyName    the property's current name
   * @param newPropertyName the name it should have from now on
   *
   * @return the renamed property, under its new name
   */
  Property renameProperty(String propertyName, String newPropertyName);

  TypeIndex createTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String... propertyNames);

  TypeIndex createTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize);

  TypeIndex createTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize,
      Index.BuildIndexCallback callback);

  TypeIndex createTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize,
      LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, Index.BuildIndexCallback callback);

  TypeIndex getOrCreateTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String... propertyNames);

  TypeIndex getOrCreateTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize);

  TypeIndex getOrCreateTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize,
      Index.BuildIndexCallback callback);

  TypeIndex getOrCreateTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize,
      LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, Index.BuildIndexCallback callback);

  List<Bucket> getInvolvedBuckets();

  List<Bucket> getBuckets(boolean polymorphic);

  List<Integer> getBucketIds(boolean polymorphic);

  DocumentType addBucket(Bucket bucket);

  DocumentType removeBucket(Bucket bucket);

  Bucket getBucketIdByRecord(Document record, boolean async);

  /**
   * Resolves the bucket holding the records matching {@code keys}, or -1 when the type's bucket selection strategy
   * cannot tell. {@code propertyNames} states which properties {@code keys} are the values of, so a partitioning
   * strategy can verify they are its own before pruning to a single bucket (issue #5589).
   */
  int getBucketIndexByKeys(List<String> propertyNames, Object[] keys, boolean async);

  /**
   * @deprecated the key array alone cannot be checked against the partition properties (issue #5589). Use
   * {@link #getBucketIndexByKeys(List, Object[], boolean)}; this overload never prunes.
   */
  @Deprecated
  default int getBucketIndexByKeys(final Object[] keys, final boolean async) {
    return getBucketIndexByKeys(null, keys, async);
  }

  BucketSelectionStrategy getBucketSelectionStrategy();

  DocumentType setBucketSelectionStrategy(BucketSelectionStrategy selectionStrategy);

  DocumentType setBucketSelectionStrategy(String selectionStrategyName, Object... args);

  boolean existsProperty(String propertyName);

  boolean existsPolymorphicProperty(String propertyName);

  default Property getPolymorphicPropertyIfExists(final String propertyName) {
    final Property prop = getPropertyIfExists(propertyName);
    if (prop != null)
      return prop;

    // each type above once, whatever the number of paths that lead up to it, up to the first that declares the property
    return TypeHierarchy.findInSuperTypes(this, superType -> superType.getPropertyIfExists(propertyName));
  }

  Property getPropertyIfExists(String propertyName);

  default Property getProperty(final String propertyName) {
    final Property prop = getPropertyIfExists(propertyName);
    if (prop == null)
      throw new SchemaException("Cannot find property '" + propertyName + "' in type '" + getName() + "'");
    return prop;
  }

  default Property getPolymorphicProperty(final String propertyName) {
    final Property prop = getPolymorphicPropertyIfExists(propertyName);
    if (prop == null)
      throw new SchemaException("Cannot find property '" + propertyName + "' in type '" + getName() + "'");
    return prop;
  }

  Collection<TypeIndex> getAllIndexes(boolean polymorphic);

  List<IndexInternal> getPolymorphicBucketIndexByBucketId(int bucketId, List<String> filterByProperties);

  /**
   * The indexes of {@link #getPolymorphicBucketIndexByBucketId} (no property filter) that a write maintains in its transaction,
   * see {@link Schema.INDEX_TYPE#isMaintainedInTransaction()}. The default filters on every call; a type that keeps the list
   * answers it without allocating.
   */
  default List<IndexInternal> getPolymorphicBucketIndexMaintainedInTransaction(final int bucketId) {
    final List<IndexInternal> all = getPolymorphicBucketIndexByBucketId(bucketId, null);
    if (all == null)
      return null;
    final List<IndexInternal> maintained = new ArrayList<>(all.size());
    for (final IndexInternal index : all)
      if (index.getType() == null || index.getType().isMaintainedInTransaction())
        maintained.add(index);
    return maintained;
  }

  List<TypeIndex> getIndexesByProperties(String property1, String... propertiesN);

  List<TypeIndex> getIndexesByProperties(Collection<String> properties);

  TypeIndex getPolymorphicIndexByProperties(String... properties);

  TypeIndex getPolymorphicIndexByProperties(List<String> properties);

  /**
   * Like {@link #getPolymorphicIndexByProperties(List)} but does NOT walk up the type hierarchy.
   * Returns the TypeIndex defined directly on this type for the exact property list, or
   * {@code null} if this type has no such index of its own. Use this when an operation must be
   * scoped strictly to this type (e.g. CREATE INDEX on a sub-type must not match a parent's index
   * and accidentally drop it).
   */
  TypeIndex getIndexByProperties(String... properties);

  TypeIndex getIndexByProperties(List<String> properties);

  /**
   * The COLUMNAR index declared by this type on {@code property} (the document property, with or without BY ITEM), or null. A
   * COLUMNAR index is not returned by the {@code getIndexByProperties} family, which answers key indexes only.
   */
  TypeIndex getColumnarIndex(String property);

  /** As {@link #getColumnarIndex(String)}, walking up the super types. */
  TypeIndex getPolymorphicColumnarIndex(String property);

  Schema getSchema();

  boolean isTheSameAs(Object o);

  boolean hasBucket(String bucketName);

  int getFirstBucketId();

  boolean isSubTypeOf(String type);

  boolean isSuperTypeOf(String type);

  Set<String> getCustomKeys();

  Object getCustomValue(String key);

  Object setCustomValue(String key, Object value);

  JSONObject toJSON();
}
