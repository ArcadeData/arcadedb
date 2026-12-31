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
package com.arcadedb.remote;

import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeHierarchy;
import com.arcadedb.serializer.json.JSONObject;

import java.util.*;
import java.util.stream.Collectors;

/**
 * Document type used by {@link RemoteDatabase} class. The metadata are cached from the server until the schema is changed or
 * {@link RemoteSchema#reload()} is called.
 * <p>
 * This class is not thread safe. For multi-thread usage create one instance of RemoteDatabase per thread.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */

public class RemoteDocumentType implements DocumentType {
  protected final RemoteDatabase              remoteDatabase;
  protected final String                      name;
  private         int                         count;
  private         List<String>                buckets;
  private         String                      bucketSelectionStrategy;
  private         List<String>                parentTypes;
  // replaced as a whole by reload(), never mutated: see there (issue #12188)
  private volatile Map<String, RemoteProperty> properties = Collections.emptyMap();
  private         Set<String>                 aliases = Collections.emptySet();
  private         Map<String, Object>         custom  = new HashMap<>();
  private         boolean                     needsRepartition;

  RemoteDocumentType(final RemoteDatabase remoteDatabase, final Result record) {
    this.remoteDatabase = remoteDatabase;
    this.name = record.getProperty("name");
    reload(record);
  }

  void reload(final Result record) {
    final Object recordsAsObject = record.getProperty("records");
    if (recordsAsObject instanceof Integer recordsAsInt)
      count = recordsAsInt;
    else if (recordsAsObject instanceof Long recordsAsLong)
      count = recordsAsLong.intValue();

    buckets = record.getProperty("buckets");
    bucketSelectionStrategy = record.getProperty("bucketSelectionStrategy");
    parentTypes = record.getProperty("parentTypes");

    if (record.hasProperty("aliases"))
      aliases = new HashSet(record.getProperty("aliases"));

    final List<Map<String, Object>> propertiesMap = record.getProperty("properties");

    // Issue #12188: the server's list is the WHOLE set of properties of the type, so the map is rebuilt from it and a
    // cached property it no longer lists, dropped or renamed, is forgotten. Kept, it answered existsProperty() and
    // decoded the values of records for the rest of the session. Built aside and published whole, like the maps of
    // RemoteSchema.reload(): a reader walking getPropertyNames() is never broken by a reload (it was a live view of a map
    // this method mutated). The property objects are reused while they still describe the same declaration, so a
    // reference a caller holds keeps tracking its attributes.
    final Map<String, RemoteProperty> previous = properties;
    final Map<String, RemoteProperty> reloaded = new HashMap<>(propertiesMap.size());
    for (final Map<String, Object> entry : propertiesMap) {
      final String propertyName = (String) entry.get("name");

      RemoteProperty p = previous.get(propertyName);
      if (p != null && p.describes(entry))
        p.reload(entry);
      else
        // new, or dropped and declared again under the same name with another type, which a property cannot change
        p = new RemoteProperty(this, entry);
      reloaded.put(propertyName, p);
    }
    properties = reloaded;

    if (record.hasProperty("custom"))
      custom = record.getProperty("custom");

    needsRepartition = record.hasProperty("needsRepartition") && Boolean.TRUE.equals(record.getProperty("needsRepartition"));
  }

  @Override
  public boolean isNeedsRepartition() {
    return needsRepartition;
  }

  @Override
  public Schema getSchema() {
    return remoteDatabase.getSchema();
  }

  @Override
  public String toString() {
    return name;
  }

  @Override
  public boolean isTheSameAs(final Object o) {
    return equals(o);
  }

  @Override
  public boolean equals(final Object o) {
    return o instanceof RemoteDocumentType rdt && rdt.getName().equals(name);
  }

  @Override
  public int hashCode() {
    return name.hashCode();
  }

  @Override
  public String getName() {
    return name;
  }

  /**
   * The SQL spelling of {@code <this type>.<property>}, both halves escaped. Every statement in this class that
   * names a property of this type goes through here: the hand-rolled back-ticks it replaced turned a name carrying
   * a backslash into a DIFFERENT name on the server and a name ending in one into a parse error, which is the same
   * defect {@code Identifier.quote()} was extracted for in #7740 item 1 (issue #7914).
   */
  private String qualified(final String propertyName) {
    return Identifier.quote(name) + "." + Identifier.quote(propertyName);
  }

//  @Override
  public void rename(final String newName) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " name " + Identifier.quote(newName));
    remoteDatabase.getSchema().reload();
  }

  /**
   * Through {@link RemoteDatabase#newDocument(String)}, so a type that is not a document type is refused as the embedded API
   * does (issue #12190): a record built straight on a vertex type saved a vertex. {@link RemoteVertexType} and
   * {@link RemoteEdgeType} override it.
   */
  @Override
  public MutableDocument newRecord() {
    return remoteDatabase.newDocument(name);
  }

  public int count() {
    return count;
  }

  @Override
  public Property createProperty(final String propertyName, final String propertyType) {
    remoteDatabase.command("sql", "create property " + qualified(propertyName) + " " + propertyType);
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property createProperty(final String propertyName, final Class<?> propertyType) {
    remoteDatabase.command("sql",
        "create property " + qualified(propertyName) + " " + Type.getTypeByClass(propertyType).name());
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property createProperty(String propertyName, Type propertyType) {
    remoteDatabase.command("sql", "create property " + qualified(propertyName) + " " + propertyType.name());
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property createProperty(final String propertyName, final Type propertyType, final String ofType) {
    remoteDatabase.command("sql", "create property " + qualified(propertyName) + " " + propertyType.name() + " of " + Identifier.quote(ofType));
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property getOrCreateProperty(final String propertyName, final String propertyType) {
    remoteDatabase.command("sql", "create property " + qualified(propertyName) + " if not exists " + propertyType);
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property getOrCreateProperty(final String propertyName, final String propertyType, final String ofType) {
    remoteDatabase.command("sql",
        "create property " + qualified(propertyName) + " if not exists " + propertyType + " of " + Identifier.quote(ofType));
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property getOrCreateProperty(final String propertyName, final Class<?> propertyType) {
    remoteDatabase.command("sql",
        "create property " + qualified(propertyName) + " if not exists " + Type.getTypeByClass(propertyType).name());
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property getOrCreateProperty(final String propertyName, final Type propertyType) {
    remoteDatabase.command("sql", "create property " + qualified(propertyName) + " if not exists " + propertyType.name());
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property getOrCreateProperty(final String propertyName, final Type propertyType, final String ofType) {
    remoteDatabase.command("sql",
        "create property " + qualified(propertyName) + " if not exists " + propertyType.name() + " of " + Identifier.quote(ofType));
    remoteDatabase.getSchema().reload();
    return getProperty(propertyName);
  }

  @Override
  public Property dropProperty(final String propertyName) {
    final Property p = getProperty(propertyName);
    remoteDatabase.command("sql", "drop property " + qualified(propertyName));
    remoteDatabase.getSchema().reload();
    return p;
  }

  @Override
  public Property renameProperty(final String propertyName, final String newPropertyName) {
    // Back-tick quoted like every other identifier this class embeds in hand-built SQL: the local schema accepts
    // names that are not bare identifiers, and NAME's value is parsed as an identifier (AlterPropertyStatement
    // reads it through Expression.getDefaultAlias(), which unescapes a quoted one), so an unquoted name here would
    // let whitespace or a keyword spelling be parsed as more than one token instead of the literal new name.
    remoteDatabase.command("sql",
        "alter property " + qualified(propertyName) + " name " + Identifier.quote(newPropertyName));
    remoteDatabase.getSchema().reload();
    return getProperty(newPropertyName);
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String... propertyNames) {
    final TypeIndex index = remoteDatabase.getSchema().createTypeIndex(indexType, unique, name, propertyNames);
    remoteDatabase.getSchema().invalidateSchema();
    return index;
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String... propertyNames) {
    final TypeIndex index = remoteDatabase.getSchema().getOrCreateTypeIndex(indexType, unique, name, propertyNames);
    remoteDatabase.getSchema().invalidateSchema();
    return index;
  }

  @Override
  public DocumentType addSuperType(final String superName) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " supertype +" + Identifier.quote(superName));
    remoteDatabase.getSchema().reload();
    return this;
  }

  @Override
  public DocumentType addSuperType(final DocumentType superType) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " supertype +" + Identifier.quote(superType.getName()));
    remoteDatabase.getSchema().reload();
    return this;
  }

  @Override
  public DocumentType removeSuperType(final String superTypeName) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " supertype -" + Identifier.quote(superTypeName));
    remoteDatabase.getSchema().reload();
    return this;
  }

  @Override
  public DocumentType removeSuperType(final DocumentType superType) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " supertype -" + Identifier.quote(superType.getName()));
    remoteDatabase.getSchema().reload();
    return this;
  }

//  @Override
  public Set<String> getAliases() {
    return aliases;
  }

//  @Override
  public DocumentType setAliases(final Set<String> aliases) {
    final String aliasesAsString = aliases.stream().map(Identifier::quote).collect(Collectors.joining(","));
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " aliases " + aliasesAsString);
    remoteDatabase.getSchema().reload();
    return this;
  }

  @Override
  public boolean existsProperty(final String propertyName) {
    return properties.containsKey(propertyName);
  }

  @Override
  public boolean existsPolymorphicProperty(final String propertyName) {
    if (existsProperty(propertyName))
      return true;
    // the whole hierarchy, not only the direct parents: a property declared on a grandparent is inherited too (issue #10865), each
    // type once, whatever the number of paths that lead up to it
    return TypeHierarchy.anySuperType(this, s -> s.existsProperty(propertyName));
  }

  /**
   * As {@code LocalDocumentType.isSubTypeOf}: a type is a sub type of itself, of a type above it at any depth, and the names compare
   * without regard to case. An alias the client knows of, here or above, matches like the name.
   */
  @Override
  public boolean isSubTypeOf(final String type) {
    if (type == null)
      return false;
    if (isOrIsAliasedAs(this, type))
      return true;
    return TypeHierarchy.anySuperType(this, s -> isOrIsAliasedAs(s, type));
  }

  private static boolean isOrIsAliasedAs(final DocumentType candidate, final String type) {
    if (type.equalsIgnoreCase(candidate.getName()))
      return true;
    if (candidate instanceof RemoteDocumentType remote) {
      final Set<String> aliases = remote.aliases;
      if (!aliases.isEmpty())
        for (final String alias : aliases)
          if (type.equalsIgnoreCase(alias))
            return true;
    }
    return false;
  }

  /** Whether {@code candidate} is a type below this one, at any depth. */
  private boolean isBelow(final DocumentType candidate) {
    return !name.equals(candidate.getName()) && TypeHierarchy.anySuperType(candidate, s -> name.equals(s.getName()));
  }

  @Override
  public List<DocumentType> getSuperTypes() {
    return parentTypes.stream().map(p -> remoteDatabase.getSchema().getType(p)).collect(Collectors.toList());
  }

  @Override
  public Property getPropertyIfExists(String propertyName) {
    return properties.get(propertyName);
  }

  /** As {@code LocalDocumentType.isSuperTypeOf}: a type is a super type of itself, and a name no type has is no sub type: false, not an exception. */
  @Override
  public boolean isSuperTypeOf(final String type) {
    if (type == null)
      return false;
    if (name.equalsIgnoreCase(type))
      return true;
    // the names of the types below, compared ignoring case as LocalDocumentType does. A scan of the cached types and not
    // getTypeOrNull(): that one reloads the whole schema (two server round trips) for every name it does not hold verbatim
    for (final DocumentType candidate : remoteDatabase.getSchema().getTypes())
      if (type.equalsIgnoreCase(candidate.getName()) && isBelow(candidate))
        return true;
    return false;
  }

  /**
   * As {@code LocalDocumentType.getBuckets}: the polymorphic buckets of a type are its own and the ones of every type BELOW it, the
   * buckets a record of this type can live in. (This used to add the buckets of the types above, which hold records that are not
   * instances of this type.) The server tells a type its parents only, so the sub types are the types of the schema that list this one
   * above them.
   */
  @Override
  public List<Bucket> getBuckets(final boolean polymorphic) {
    final Schema schema = getSchema();
    final Collection<String> names;
    if (polymorphic) {
      final Set<String> all = new LinkedHashSet<>(buckets);
      for (final DocumentType type : schema.getTypes())
        if (isBelow(type))
          all.addAll(((RemoteDocumentType) type).buckets);
      names = all;
    } else
      names = buckets;
    final List<Bucket> result = new ArrayList<>(names.size());
    for (final String bucketName : names)
      result.add(schema.getBucketByName(bucketName));
    return result;
  }

  // Issue #12193: the index lookups answer from the server's schema:indexes, as RemoteSchema.existsIndex() does, with the
  // description RemoteTypeIndex gives of an index. They answered null or an empty list for an existing index, which a caller
  // could not tell from "no index". A RemoteTypeIndex is never ready for queries, so no client side planner reads it.
  //
  // THE COST: ONE ROUND TRIP TO THE SERVER PER TYPE READ, A POLYMORPHIC LOOKUP ONE PER TYPE OF THE HIERARCHY, AND NOTHING IS CACHED:
  // THE IDEMPOTENT SETUP "IF getIndexByProperties(...) == null THEN createTypeIndex(...)" NEEDS AN INDEX ANOTHER CLIENT JUST CREATED
  // OR DROPPED TO BE SEEN, AND A CACHE CLEARED ONLY BY THIS CLIENT'S invalidateSchema() WOULD NOT SEE IT. A CALLER THAT ASKS IN A LOOP
  // KEEPS THE ANSWER. THE GREMLIN STRATEGY DOES NOT ASK AT ALL OVER A RemoteDatabase (ArcadeTraversalStrategy).

  @Override
  public Collection<TypeIndex> getAllIndexes(final boolean polymorphic) {
    final Set<TypeIndex> result = new LinkedHashSet<>(ownIndexes());
    if (polymorphic)
      // each type above once, whatever the number of paths that lead up to it
      for (final DocumentType superType : TypeHierarchy.allSuperTypes(this))
        result.addAll(superType.getAllIndexes(false));
    return Collections.unmodifiableSet(result);
  }

  @Override
  public List<TypeIndex> getIndexesByProperties(final String property1, final String... propertiesN) {
    final Set<String> properties = new HashSet<>(propertiesN.length + 1);
    properties.add(property1);
    Collections.addAll(properties, propertiesN);
    return getIndexesByProperties(properties);
  }

  @Override
  public List<TypeIndex> getIndexesByProperties(final Collection<String> properties) {
    final List<TypeIndex> result = new ArrayList<>();
    for (final RemoteTypeIndex index : ownIndexes())
      for (final String property : index.getPropertyNames())
        if (properties.contains(property)) {
          result.add(index);
          break;
        }
    return result;
  }

  @Override
  public TypeIndex getPolymorphicIndexByProperties(final String... properties) {
    return getPolymorphicIndexByProperties(Arrays.asList(properties));
  }

  @Override
  public TypeIndex getPolymorphicIndexByProperties(final List<String> properties) {
    final TypeIndex index = getIndexByProperties(properties);
    if (index != null)
      return index;
    // each type above once, whatever the number of paths that lead up to it, up to the first that has the index
    return TypeHierarchy.findInSuperTypes(this, superType -> superType.getIndexByProperties(properties));
  }

  @Override
  public TypeIndex getIndexByProperties(final String... properties) {
    return getIndexByProperties(Arrays.asList(properties));
  }

  @Override
  public TypeIndex getIndexByProperties(final List<String> properties) {
    // as the embedded type: the indexes keyed by their exact property list, the COLUMNAR ones apart (getColumnarIndex())
    for (final RemoteTypeIndex index : ownIndexes())
      if (index.getType() != Schema.INDEX_TYPE.COLUMNAR && index.getPropertyNames().equals(properties))
        return index;
    return null;
  }

  @Override
  public TypeIndex getColumnarIndex(final String property) {
    final List<String> byValue = List.of(property);
    final List<String> byItem = List.of(property + ColumnarIndex.BY_ITEM_SUFFIX);
    TypeIndex found = null;
    for (final RemoteTypeIndex index : ownIndexes())
      if (index.getType() == Schema.INDEX_TYPE.COLUMNAR) {
        if (index.getPropertyNames().equals(byValue))
          return index;
        if (found == null && index.getPropertyNames().equals(byItem))
          found = index;
      }
    return found;
  }

  @Override
  public TypeIndex getPolymorphicColumnarIndex(final String property) {
    final TypeIndex index = getColumnarIndex(property);
    if (index != null)
      return index;
    // each type above once, whatever the number of paths that lead up to it, up to the first that has the index
    return TypeHierarchy.findInSuperTypes(this, superType -> superType.getColumnarIndex(property));
  }

  /** The type indexes the server lists for this type, the bucket indexes under them left out. */
  private List<RemoteTypeIndex> ownIndexes() {
    final List<RemoteTypeIndex> result = new ArrayList<>();
    try (final ResultSet rows = remoteDatabase.commandUncounted("sql", "select from schema:indexes where typeName = :name",
        Map.of("name", name))) {
      while (rows.hasNext()) {
        final Result row = rows.next();
        if (RemoteTypeIndex.isTypeIndexRow(row))
          result.add(new RemoteTypeIndex(remoteDatabase, this, row));
      }
    }
    return result;
  }

  @Override
  public boolean hasBucket(final String bucketName) {
    return buckets.contains(bucketName);
  }

  // UNSUPPORTED METHODS. OPEN A NEW ISSUE TO REQUEST THE SUPPORT OF ADDITIONAL METHODS IN REMOTE
  @Override
  public boolean instanceOf(final String type) {
    throw new UnsupportedOperationException("instanceOf() is not supported in remote database. Use getSuperTypes() and walk the hierarchy, or SQL SELECT FROM schema:types.");
  }

  @Override
  public List<DocumentType> getSubTypes() {
    throw new UnsupportedOperationException("getSubTypes() is not supported in remote database. Use SQL SELECT FROM schema:types instead.");
  }

  @Override
  public Set<String> getPropertyNames() {
    return properties.keySet();
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize) {
    throw new UnsupportedOperationException("getOrCreateTypeIndex() is not supported in remote database. Use SQL CREATE INDEX IF NOT EXISTS instead.");
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, Index.BuildIndexCallback callback) {
    throw new UnsupportedOperationException("getOrCreateTypeIndex() is not supported in remote database. Use SQL CREATE INDEX IF NOT EXISTS instead.");
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(Schema.INDEX_TYPE indexType, boolean unique, String[] propertyNames, int pageSize,
      LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, Index.BuildIndexCallback callback) {
    throw new UnsupportedOperationException("getOrCreateTypeIndex() is not supported in remote database. Use SQL CREATE INDEX IF NOT EXISTS instead.");
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize) {
    throw new UnsupportedOperationException("createTypeIndex() is not supported in remote database. Use SQL CREATE INDEX instead.");
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, final Index.BuildIndexCallback callback) {
    throw new UnsupportedOperationException("createTypeIndex() is not supported in remote database. Use SQL CREATE INDEX instead.");
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, final Index.BuildIndexCallback callback) {
    throw new UnsupportedOperationException("createTypeIndex() is not supported in remote database. Use SQL CREATE INDEX instead.");
  }

  @Override
  public RecordEvents getEvents() {
    throw new UnsupportedOperationException("getEvents() is not supported in remote database. Record events are an in-process callback API and cannot fire on a remote client.");
  }

  @Override
  public Set<String> getPolymorphicPropertiesWithDefaultDefined() {
    throw new UnsupportedOperationException("getPolymorphicPropertiesWithDefaultDefined() is not supported in remote database. Use SQL SELECT FROM schema:types instead.");
  }

  @Override
  public DocumentType setSuperTypes(List<DocumentType> newSuperTypes) {
    throw new UnsupportedOperationException("setSuperTypes() is not supported in remote database. Use SQL ALTER TYPE <type> SUPERTYPE instead.");
  }

  @Override
  public Collection<? extends Property> getProperties() {
    return properties.values();
  }

  @Override
  public Collection<? extends Property> getPolymorphicProperties() {
    if (parentTypes.isEmpty())
      return getProperties();

    final Set<Property> allProperties = new HashSet<>(getProperties());
    // each type above once, whatever the number of paths that lead up to it
    for (final DocumentType superType : TypeHierarchy.allSuperTypes(this))
      allProperties.addAll(superType.getProperties());
    return allProperties;
  }

  @Override
  public Set<String> getPolymorphicPropertyNames() {
    if (parentTypes.isEmpty())
      return getPropertyNames();

    final Set<String> allProperties = new HashSet<>(getPropertyNames());
    // the whole hierarchy, as getPolymorphicProperties() and existsPolymorphicProperty() read it: not only the direct parents
    for (final DocumentType superType : TypeHierarchy.allSuperTypes(this))
      allProperties.addAll(superType.getPropertyNames());
    return allProperties;
  }

  @Override
  public List<Bucket> getInvolvedBuckets() {
    throw new UnsupportedOperationException("getInvolvedBuckets() is not supported in remote database. Buckets are an engine-level structure with no remote equivalent. Use SQL SELECT FROM schema:types to list the buckets of a type.");
  }

  @Override
  public List<Integer> getBucketIds(boolean polymorphic) {
    throw new UnsupportedOperationException("getBucketIds() is not supported in remote database. Buckets are an engine-level structure with no remote equivalent. Use SQL SELECT FROM schema:types to list the buckets of a type.");
  }

  @Override
  public DocumentType addBucket(Bucket bucket) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " bucket +" + Identifier.quote(bucket.getName()));
    return remoteDatabase.getSchema().reload().getType(name);
  }

  @Override
  public DocumentType removeBucket(Bucket bucket) {
    throw new UnsupportedOperationException("removeBucket() is not supported in remote database. Use SQL ALTER TYPE <type> BUCKET instead.");
  }

  @Override
  public Bucket getBucketIdByRecord(Document record, boolean async) {
    throw new UnsupportedOperationException("getBucketIdByRecord() is not supported in remote database. Bucket selection happens on the server and has no remote equivalent.");
  }

  @Override
  public int getBucketIndexByKeys(List<String> propertyNames, Object[] keys, boolean async) {
    throw new UnsupportedOperationException("getBucketIndexByKeys() is not supported in remote database. Bucket selection happens on the server and has no remote equivalent.");
  }

  @Override
  public BucketSelectionStrategy getBucketSelectionStrategy() {
    throw new UnsupportedOperationException("getBucketSelectionStrategy() is not supported in remote database. Use SQL SELECT FROM schema:types instead.");
  }

  @Override
  public DocumentType setBucketSelectionStrategy(BucketSelectionStrategy selectionStrategy) {
    throw new UnsupportedOperationException("setBucketSelectionStrategy() is not supported in remote database. Use SQL ALTER TYPE <type> BUCKETSELECTIONSTRATEGY instead.");
  }

  @Override
  public DocumentType setBucketSelectionStrategy(String selectionStrategyName, Object... args) {
    throw new UnsupportedOperationException("setBucketSelectionStrategy() is not supported in remote database. Use SQL ALTER TYPE <type> BUCKETSELECTIONSTRATEGY instead.");
  }

  @Override
  public List<IndexInternal> getPolymorphicBucketIndexByBucketId(int bucketId, List<String> filterByProperties) {
    throw new UnsupportedOperationException("getPolymorphicBucketIndexByBucketId() is not supported in remote database. Bucket sub-indexes are an engine-level structure with no remote equivalent. Use SQL SELECT FROM schema:indexes instead.");
  }

  @Override
  public int getFirstBucketId() {
    throw new UnsupportedOperationException("getFirstBucketId() is not supported in remote database. Bucket ids are an engine-level structure with no remote equivalent.");
  }

  @Override
  public Set<String> getCustomKeys() {
    return custom.keySet();
  }

  @Override
  public Object getCustomValue(final String key) {
    return custom.get(key);
  }

  @Override
  public Object setCustomValue(final String key, Object value) {
    remoteDatabase.command("sql", "alter type " + Identifier.quote(name) + " custom " + Identifier.quote(key) + " = ?", value);
    return custom.put(key, value);
  }

  @Override
  public JSONObject toJSON() {
    throw new UnsupportedOperationException("toJSON() is not supported in remote database. Use SQL SELECT FROM schema:types instead.");
  }
}
