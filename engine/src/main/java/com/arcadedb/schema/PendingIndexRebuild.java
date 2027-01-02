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

import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The definition of an index that was dropped to be created again, as data: what TRUNCATE TYPE keeps while the index is gone
 * (issue #14339), and an openCypher constraint while its unique index takes the place of the index (issue #16374). It is written as
 * JSON into the schema, so a crash between the drop and the rebuild leaves the definition, and the next open builds the index from it.
 * <p>
 * The JSON is the index's own {@link TypeIndex#toJSON()} (the definition the schema persists for it, so a setting that survives a
 * restart survives here) plus what that leaves out: the type, the user-supplied {@code TypeIndex} name, the page size, the ids of
 * the buckets it covered and the types an undeclared property is keyed as. It is read back with the {@code fromJSON} of the metadata
 * class of the kind, the reader a schema load uses.
 * The definition is held only as that JSON: {@link #of} reads its own output back, so what a live definition creates and what one
 * read from disk creates cannot differ.
 * <p>
 * Immutable: {@link #withTypeName} and {@link #withFailure} answer another definition.
 */
public final class PendingIndexRebuild {
  /** The build settings of a creation nobody set up: those of the builder. */
  public static final Consumer<TypeIndexBuilder> DEFAULT_BUILD_SETTINGS = builder -> {
  };

  private static final String TYPE            = "type";
  private static final String TYPE_NAME       = "typeName";
  private static final String TYPE_INDEX_NAME = "typeIndexName";
  private static final String PROPERTIES      = "properties";
  private static final String UNIQUE          = "unique";
  private static final String NULL_STRATEGY   = "nullStrategy";
  private static final String PAGE_SIZE       = "pageSize";
  private static final String BUCKET          = "bucket";
  private static final String FAILURE         = "failure";
  /** The state of the dropped vector index's build, and the name of its file: per index, nothing a new index is created from. */
  private static final String BUILD_STATE     = "buildState";
  private static final String FILE_NAME       = "indexName";
  /**
   * The corpus counters of a full-text index, which describe the records of the dropped index. Named one by one: the per-field settings
   * of a property whose name starts with {@code ft_} ({@code ft_title_analyzer}, {@code ft_title_boost}) share their prefix.
   */
  private static final Set<String> FULL_TEXT_STATE = Set.of("ft_totalDocs", "ft_sumDocLength", "ft_countersValid", "ft_countersEpoch",
      "ft_lengthSignature", "ft_rescanRequired");
  /**
   * The ids of the buckets the dropped index covered, the buckets of its type: what tells the type the definition was taken from from
   * another one created under its name since. A bucket keeps its id through a rename of its type, and an id is never handed out again.
   */
  private static final String TYPE_BUCKET_IDS = "typeBucketIds";

  /**
   * The key type of each indexed property the type does not declare, by property name: nothing but the index tells it. Text when the
   * definition does not say, which is what openCypher keys such a property as (issue #16374).
   */
  private static final String UNDECLARED_KEY_TYPES = "undeclaredKeyTypes";

  private final String                             name;
  private final JSONObject                         json;
  private final String                             typeName;
  private final List<String>                       propertyNames;
  private final Schema.INDEX_TYPE                  indexType;
  private final boolean                            unique;
  private final int                                pageSize;
  private final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy;
  private final IndexMetadata                      metadata;
  private final String                             failure;
  /** {@link #TYPE_BUCKET_IDS}, empty when the definition does not carry them. */
  private final int[]                              typeBucketIds;
  /** {@link #UNDECLARED_KEY_TYPES}, by position. */
  private final Type[]                             undeclaredKeyTypes;

  private PendingIndexRebuild(final String name, final JSONObject json) {
    this.name = name;
    this.json = json;
    this.typeName = json.getString(TYPE_NAME);
    this.propertyNames = List.copyOf(json.getJSONArray(PROPERTIES).toListOfStrings());
    this.indexType = Schema.INDEX_TYPE.valueOf(json.getString(TYPE));
    this.unique = json.getBoolean(UNIQUE, false);
    this.pageSize = json.getInt(PAGE_SIZE);
    this.nullStrategy = LSMTreeIndexAbstract.NULL_STRATEGY.valueOf(
        json.getString(NULL_STRATEGY, LSMTreeIndexAbstract.NULL_STRATEGY.ERROR.name()));
    this.failure = json.getString(FAILURE, null);
    final JSONArray bucketIds = json.getJSONArray(TYPE_BUCKET_IDS, null);
    this.typeBucketIds = new int[bucketIds != null ? bucketIds.length() : 0];
    for (int i = 0; i < typeBucketIds.length; i++)
      typeBucketIds[i] = bucketIds.getInt(i);

    final JSONObject keyTypes = json.getJSONObject(UNDECLARED_KEY_TYPES, null);
    this.undeclaredKeyTypes = new Type[propertyNames.size()];
    for (int i = 0; i < undeclaredKeyTypes.length; i++)
      undeclaredKeyTypes[i] = keyTypes != null ? Type.valueOf(keyTypes.getString(propertyNames.get(i), Type.STRING.name())) : Type.STRING;

    // The JSON carries the typeName, so every metadata class reads the base settings too (collations, manual name), which the
    // bucket-level JSON a schema load reads does not let it do
    final String[] properties = propertyNames.toArray(new String[0]);
    this.metadata = switch (indexType) {
      case FULL_TEXT -> new FullTextIndexMetadata(typeName, properties, -1);
      case GEOSPATIAL -> new GeoIndexMetadata(typeName, properties, -1);
      case LSM_VECTOR -> new LSMVectorIndexMetadata(typeName, properties, -1);
      case LSM_SPARSE_VECTOR -> new LSMSparseVectorIndexMetadata(typeName, properties, -1);
      case COLUMNAR -> new ColumnarIndexMetadata(typeName, properties, -1);
      case LSM_TREE, HASH -> new IndexMetadata(typeName, properties, -1);
    };
    metadata.fromJSON(json);
  }

  /**
   * The definition of a live index, to create it again once it is dropped.
   * <p>
   * {@code getPageSizeForNewFile()}/{@code getMetadataForNewFile()}, not {@code getPageSize()}/{@code getMetadata()}: the
   * definition is replayed through the creation path after the index has been dropped, so the page size carried over has to be
   * one that path accepts (#5713), and the manual name has to be read where a WRAPPER index type keeps its definition, which a
   * schema reload fills from both halves (#5742).
   */
  public static PendingIndexRebuild of(final TypeIndex index) {
    final JSONObject json = index.toJSON();
    // the file of one bucket of the type, which the drop removes: nothing a new index is created from
    json.remove(BUCKET);
    removeRuntimeState(json);
    json.put(TYPE, index.getType().name());
    json.put(TYPE_NAME, index.getTypeName());
    json.put(PROPERTIES, index.getPropertyNames());
    // a vector index writes neither: it is never unique and always skips nulls
    if (!json.has(UNIQUE))
      json.put(UNIQUE, index.isUnique());
    if (!json.has(NULL_STRATEGY))
      json.put(NULL_STRATEGY, index.getNullStrategy().name());
    json.put(PAGE_SIZE, index.getPageSizeForNewFile());
    final IndexMetadata metadata = index.getMetadataForNewFile();
    if (metadata != null && metadata.typeIndexName != null)
      json.put(TYPE_INDEX_NAME, metadata.typeIndexName);
    final JSONArray bucketIds = new JSONArray();
    for (final IndexInternal bucketIndex : index.getIndexesOnBuckets())
      bucketIds.put(bucketIndex.getAssociatedBucketId());
    json.put(TYPE_BUCKET_IDS, bucketIds);
    final JSONObject keyTypes = undeclaredKeyTypesOf(index);
    if (!keyTypes.isEmpty())
      json.put(UNDECLARED_KEY_TYPES, keyTypes);
    return new PendingIndexRebuild(index.getName(), json);
  }

  /** The key types of the undeclared properties of the index, without the ones keyed as text, which is what a definition means by default. */
  private static JSONObject undeclaredKeyTypesOf(final TypeIndex index) {
    final JSONObject result = new JSONObject();
    final Type[] keyTypes = index.getKeyTypes();
    if (keyTypes == null)
      return result;
    final List<String> properties = index.getPropertyNames();
    for (int i = 0; i < keyTypes.length && i < properties.size(); i++)
      if (keyTypes[i] != null && keyTypes[i] != Type.STRING
          && index.getDocumentType().getPolymorphicPropertyIfExists(properties.get(i)) == null)
        result.put(properties.get(i), keyTypes[i].name());
    return result;
  }

  /**
   * The definition of an index of which only the entry of one of its buckets in the schema file is left (issue #16253), to create it
   * again on every bucket of its type.
   *
   * @param name       the name of the logical index
   * @param typeName   the type that declares it
   * @param definition the persisted entry of one of its bucket indexes, which is not changed
   * @param pageSize   the page size of the file of that bucket index
   */
  static PendingIndexRebuild ofBucketDefinition(final String name, final String typeName, final JSONObject definition,
      final int pageSize) {
    final JSONObject json = definition.copy();
    json.remove(BUCKET);
    json.remove(LocalSchema.LOGICAL_INDEX_NAME);
    json.remove(LocalSchema.AWAITING_FILL);
    removeRuntimeState(json);
    json.put(TYPE_NAME, typeName);
    json.put(PAGE_SIZE, pageSize);
    return new PendingIndexRebuild(name, json);
  }

  /**
   * Takes out of an index's own JSON what describes the index that is dropped rather than the one to create (the vector index's build
   * state and file name, the full-text corpus counters), so the schema holds only the definition. {@link #create} would not carry them
   * over anyway: it creates the index from a copy of the metadata, which leaves them out.
   */
  private static void removeRuntimeState(final JSONObject json) {
    json.remove(BUILD_STATE);
    json.remove(FILE_NAME);
    for (final String key : FULL_TEXT_STATE)
      json.remove(key);
  }

  /**
   * Reads a definition {@link #toJSON()} wrote.
   *
   * @param name the name of the index, which the JSON does not carry: it is the key the definition is held under
   */
  public static PendingIndexRebuild fromJSON(final String name, final JSONObject json) {
    return new PendingIndexRebuild(name, json.copy());
  }

  public JSONObject toJSON() {
    return json.copy();
  }

  public String name() {
    return name;
  }

  public String typeName() {
    return typeName;
  }

  public List<String> propertyNames() {
    return propertyNames;
  }

  public Schema.INDEX_TYPE indexType() {
    return indexType;
  }

  public boolean unique() {
    return unique;
  }

  /**
   * Whether {@code type} is the type this definition was taken from, and not one created under its name since: it holds a bucket the
   * dropped index covered. True for a definition that does not name its buckets. The buckets of the subtypes count: the index of a
   * type covers them, and a type with no bucket of its own names only theirs. A type created under the name since has buckets of its
   * own and subtypes of its own, with ids none of the dropped index had
   */
  public boolean isOfType(final DocumentType type) {
    if (typeBucketIds.length == 0)
      return true;
    final List<Integer> bucketIds = type.getBucketIds(true);
    for (final int bucketId : typeBucketIds)
      if (bucketIds.contains(bucketId))
        return true;
    return false;
  }

  /** The ids of the buckets the dropped index covered, those of the subtypes included: a copy. Empty when the definition names none. */
  public int[] typeBucketIds() {
    return typeBucketIds.clone();
  }

  /** Why the last attempt to create the index failed, or null when none did. */
  public String failure() {
    return failure;
  }

  /** The same definition for the type under another name, as a rename of the type asks. */
  public PendingIndexRebuild withTypeName(final String newTypeName) {
    final JSONObject renamed = json.copy();
    renamed.put(TYPE_NAME, newTypeName);
    return new PendingIndexRebuild(name, renamed);
  }

  /** Whether the user gave the index its name, rather than the index taking the one derived from its type. */
  public boolean hasManualName() {
    return json.has(TYPE_INDEX_NAME);
  }

  /** The same definition for an index of another name. */
  public PendingIndexRebuild withName(final String newName) {
    final JSONObject renamed = json.copy();
    final String manual = LocalDocumentType.manualIndexName(typeName, propertyNames, indexType, newName);
    if (manual != null)
      renamed.put(TYPE_INDEX_NAME, manual);
    else
      renamed.remove(TYPE_INDEX_NAME);
    return new PendingIndexRebuild(newName, renamed);
  }

  /** The same definition, marked as one whose creation failed for {@code reason}. */
  public PendingIndexRebuild withFailure(final String reason) {
    final JSONObject failed = json.copy();
    failed.put(FAILURE, reason);
    return new PendingIndexRebuild(name, failed);
  }

  /** The same definition, without the mark of a failed creation: one a caller asks to try again. */
  public PendingIndexRebuild withoutFailure() {
    if (failure == null)
      return this;
    final JSONObject cleared = json.copy();
    cleared.remove(FAILURE);
    return new PendingIndexRebuild(name, cleared);
  }

  /** Creates the index this definition describes. */
  public TypeIndex create(final Schema schema) {
    return create(schema, DEFAULT_BUILD_SETTINGS);
  }

  /**
   * Creates the index this definition describes, the build set up by {@code buildSettings} (its batch size, its attempts, its callback),
   * once the definition has set the builder up: nothing of the definition is set through it.
   */
  public TypeIndex create(final Schema schema, final Consumer<TypeIndexBuilder> buildSettings) {
    final String[] properties = propertyNames.toArray(new String[0]);

    // withType() may swap the builder to a type-specific subclass (e.g. TypeLSMVectorIndexBuilder
    // for LSM_VECTOR), so call it first and keep the returned reference instead of chaining.
    final TypeIndexBuilder builder = schema.buildTypeIndex(typeName, properties).withType(indexType);
    builder.withUnique(unique);
    builder.withPageSize(pageSize);
    builder.withNullStrategy(nullStrategy);
    // an index over an undeclared property is created again over an undeclared property (issue #16374)
    builder.withDefaultKeyTypesForUndeclaredProperties(undeclaredKeyTypes);

    // Type-specific metadata must be carried over, otherwise the recreated index loses its configuration: a vector
    // index comes back with dimensions 0 and rejects every insert (issue #4359), a full-text one with a different
    // analyzer and a different ranking, a geospatial one with a different cell size (issue #5742). withType() above
    // has already swapped in the builder subclass that owns those settings, so the polymorphic withMetadata() call
    // lands on the override that reinstates them - no per-index-type branch here to forget one.
    //
    // A copy - rather than the original reference - keeps the dropped index's per-index runtime state (notably the
    // vector index's buildState and the full-text corpus counters, which describe records that are about to be gone)
    // off the rebuilt one, and resets associatedBucketId so the per-bucket builder sets it during create().
    builder.withMetadata(metadata.copy(typeName, properties, -1));
    buildSettings.accept(builder);

    return builder.create();
  }
}
