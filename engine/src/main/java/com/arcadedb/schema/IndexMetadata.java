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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

public class IndexMetadata {
  public static final String COLLATION_CI      = "CI";
  public static final String COLLATION_DEFAULT = "DEFAULT";

  public String       typeName;
  public List<String> propertyNames;
  public List<String> collations;
  public int          associatedBucketId;

  /**
   * User-supplied name of the {@link com.arcadedb.index.TypeIndex} aggregating this bucket-level
   * index, or {@code null} when no manual name was provided (then the auto-derived
   * {@code typeName + "[" + propertyNames + "]"} form is used). Persisted in the bucket-level
   * indexJSON so the manual name survives schema reload (issue #4139).
   */
  public String       typeIndexName;

  public IndexMetadata(final String typeName, final String[] propertyNames, final int bucketId) {
    this.typeName = typeName;
    this.propertyNames = propertyNames != null ? List.of(propertyNames) : List.of();
    this.associatedBucketId = bucketId;
  }

  /**
   * Returns a fresh instance carrying every SETTING of this definition, retargeted to the given type, properties and
   * bucket. This is what "carry the index configuration over into a new index file" means: a rebuild, a truncate, the
   * propagation to a freshly added bucket or sub type, a {@code copyType()}.
   * <p>
   * Two things the copy deliberately leaves behind. Anything that is per-index RUNTIME state rather than a setting -
   * the dense vector index's {@code buildState}, the full-text corpus counters - because the new file starts empty and
   * would otherwise inherit statistics describing a different set of records. And the association to a bucket, which
   * the caller re-establishes by passing the target {@code bucketId} (or -1 when the per-bucket builder will bind it
   * during {@code create()}).
   * <p>
   * Every subclass overrides this so its own settings ride along; there is no second field list to keep in sync, which
   * is the point. Missing overrides are how a page size (issue #5713), a null strategy, a collation and a whole
   * type-specific configuration all ended up being replaced by defaults on {@code copyType()} (issue #5723).
   *
   * @param typeName      type the copy belongs to
   * @param propertyNames indexed properties of the copy
   * @param bucketId      associated bucket, or -1 when not bound yet
   */
  public IndexMetadata copy(final String typeName, final String[] propertyNames, final int bucketId) {
    return copyCommonTo(new IndexMetadata(typeName, propertyNames, bucketId));
  }

  /**
   * Copies the settings held by this base class onto a copy an override has just instantiated, and hands it back so the
   * override can keep chaining. {@code collations} is shared rather than cloned: it is assigned wholesale and never
   * mutated in place.
   */
  protected final <T extends IndexMetadata> T copyCommonTo(final T copy) {
    copy.collations = collations;
    copy.typeIndexName = typeIndexName;
    return copy;
  }

  /**
   * The in-place form of {@link #copyCommonTo}: takes the base-class settings from the definition of the index this one
   * sits on top of.
   * <p>
   * A WRAPPER index type - full-text, geospatial, sparse-vector - splits its definition in two: the base settings
   * (collations, the user-supplied {@code TypeIndex} name) belong to the underlying LSM-Tree's plain
   * {@link IndexMetadata}, while the type-specific ones live in a subclass instance the wrapper holds. Creation
   * populates a single instance carrying both halves, but a schema RELOAD builds the subclass instance from the
   * bucket-level index JSON, which carries no {@code typeName} key and therefore skips {@link #fromJSON}'s base-field
   * read entirely. Without this hop, {@link com.arcadedb.index.IndexInternal#getMetadataForNewFile()} would answer with
   * the type-specific settings and NO collations and NO manual index name after a restart, and every carry-over site
   * reading it would trade one silent loss for another (issue #5742).
   *
   * @param source the underlying index's definition, or {@code null} when there is none to inherit from
   */
  public final void inheritCommonSettingsFrom(final IndexMetadata source) {
    if (source == null || source == this)
      return;
    collations = source.collations;
    typeIndexName = source.typeIndexName;
  }

  public void fromJSON(final JSONObject metadata) {
    typeName = metadata.getString("typeName");
    propertyNames = metadata.getJSONArray("properties").toListOfStrings();
    associatedBucketId = metadata.getInt("associatedBucketId", -1);
    final JSONArray collationsJSON = metadata.getJSONArray("collations", null);
    if (collationsJSON != null)
      collations = collationsJSON.toListOfStrings();
    typeIndexName = metadata.getString("typeIndexName", null);
  }

  /**
   * Applies the {@code METADATA} clause of {@code CREATE INDEX}, reporting a key this index type does not understand
   * instead of dropping it: a silently ignored METADATA is what kept two missing forwardings invisible (issues #5600
   * and #5639).
   * <p>
   * Deliberately distinct from {@link #fromJSON(JSONObject)}, which reads a PERSISTED definition. There, an absent key
   * can mean "written by an older version" and carries its own backward-compatible default (a geospatial index with no
   * {@code tokenization} is a pre-26.8.1 index and therefore FULL); here it just means the user did not ask for
   * anything, so the creation-time default must stand. A persisted definition also carries structural keys
   * ({@code type}, {@code bucket}, {@code version}, ...) that a user has no business writing, which is why the two key
   * spaces cannot be merged into one reader.
   *
   * @param json      the METADATA clause, or {@code null} when the statement carried none
   * @param indexType the index type, named in the error message
   *
   * @throws IllegalArgumentException if a key is not one this index type understands
   */
  public final void fromUserMetadata(final JSONObject json, final Schema.INDEX_TYPE indexType) {
    if (json == null)
      return;

    for (final String key : json.keySet())
      if (!isUserMetadataKey(key))
        throw new IllegalArgumentException("Unsupported metadata key '" + key + "' for a " + indexType
            + " index. Supported keys: " + describeUserMetadataKeys());

    applyUserMetadata(json);
  }

  /**
   * Keys the {@code METADATA} clause of {@code CREATE INDEX} may carry for this index type. Empty (the default) means
   * the index type has no user-facing setting at all, so any METADATA is a mistake.
   */
  public Set<String> getUserMetadataKeys() {
    return Set.of();
  }

  /**
   * Recognises one key of the {@code METADATA} clause. The default answers from {@link #getUserMetadataKeys()};
   * override where the key space is open-ended, such as the full-text per-field {@code <field>_analyzer}.
   */
  protected boolean isUserMetadataKey(final String key) {
    return getUserMetadataKeys().contains(key);
  }

  /**
   * Describes the accepted key space for the unknown-key message. Sorted so the list is stable and easy to scan;
   * override to document keys that {@link #getUserMetadataKeys()} cannot enumerate.
   */
  protected String describeUserMetadataKeys() {
    return new TreeSet<>(getUserMetadataKeys()).toString();
  }

  /**
   * Applies the recognised keys of the {@code METADATA} clause. Called only after every key has been validated, and
   * only for the keys actually present: an absent key must leave the creation-time default alone.
   * <p>
   * Not atomic, deliberately: a key that fails its own validation leaves the keys read before it already applied. That
   * is safe because the metadata being written belongs to a builder whose {@code create()} the failure prevents, so the
   * half-applied state is discarded with it - no index is ever built from it. A builder reused after a rejected clause
   * would carry those earlier values, which is why the callers construct one per statement.
   */
  protected void applyUserMetadata(final JSONObject json) {
    // no user-facing setting on a plain index
  }

  /**
   * Reads back the current value of one {@code METADATA} key, the inverse of the corresponding branch of
   * {@link #applyUserMetadata}. Answers {@code null} for a key this index type does not have.
   * <p>
   * Every key {@link #getUserMetadataKeys()} declares must be readable here. {@code IndexMetadataUserSettingComparisonTest}
   * enforces it, so a setting added to one of the two lists and not the other fails a test instead of silently
   * becoming invisible to {@link #findUserSettingMismatches}.
   */
  protected Object getUserMetadataValue(final String key) {
    return null;
  }

  /**
   * The settings of the {@code METADATA} clause this definition carries with another value than {@code defaults}, by key in
   * key order: what a statement has to name to create the same index again (discussion #10893). A setting with no value on
   * this definition is left out, since there is nothing to ask for.
   *
   * @param defaults a definition of the same index type as created with no {@code METADATA}
   */
  public final Map<String, Object> getUserSettingsDifferingFrom(final IndexMetadata defaults) {
    final Map<String, Object> settings = new TreeMap<>();
    for (final String key : getUserSettingKeys()) {
      final Object value = getUserMetadataValue(key);
      if (value != null && !Objects.equals(value, defaults.getUserMetadataValue(key)))
        settings.put(key, value);
    }
    return settings;
  }

  /**
   * The settings of the {@code METADATA} clause in force on this definition, by key in key order: every setting this index type
   * has with the value it holds, the defaults included, which is what {@code schema:indexes} and {@code schema:index:<name>}
   * report. A reader wants the value in force rather than the difference from a default, since a default can change between
   * releases. A setting with no value on this definition is left out.
   * <p>
   * The values are plain ones (a boolean, a number, a string, an enum as its name, a JSON object as a map), so they read the
   * same from a result set and over HTTP.
   */
  public Map<String, Object> getUserSettings() {
    final Map<String, Object> settings = new TreeMap<>();
    for (final String key : getUserSettingKeys()) {
      final Object value = getUserMetadataValue(key);
      if (value instanceof Enum<?> e)
        settings.put(key, e.name());
      else if (value instanceof JSONObject json)
        settings.put(key, json.toMap());
      else if (value != null)
        settings.put(key, value);
    }
    return settings;
  }

  /**
   * The keys of the {@code METADATA} clause this definition has a value for. The default is {@link #getUserMetadataKeys()};
   * override where the key space is open-ended, to name the keys of it this definition carries.
   */
  protected Set<String> getUserSettingKeys() {
    return getUserMetadataKeys();
  }

  /**
   * Answers which of the settings {@code requested} NAMES this definition does not already carry, so an
   * {@code IF NOT EXISTS} request can tell "the index that is there is the one I asked for" from "the index that is
   * there happens to sit on the same properties".
   * <p>
   * Only the keys the clause actually wrote are compared. A setting the caller did not name is one they expressed no
   * opinion about, so the existing index satisfies it by definition - which is what keeps a guarded statement with no
   * {@code METADATA} the plain no-op it has always been. Everything named IS compared, including the tuning knobs a
   * rebuild would not be needed to change ({@code efSearch}, {@code inactivityRebuildTimeoutMs}): writing a value into
   * a statement and having it silently discarded is the surprise this exists to remove, and the caller who meant the
   * no-op simply leaves the key out.
   * <p>
   * The comparison runs on the INTERNAL representation, not on the JSON: the request is first read through this index
   * type's own {@link #applyUserMetadata} onto a copy, so {@code "384"} and {@code 384}, {@code "cosine"} and
   * {@code COSINE} compare as the one value each denotes rather than as the two spellings they are. It also means an
   * unreadable value is reported by the reader that owns it, with its own message, instead of surfacing here as a
   * spurious mismatch.
   *
   * @param requested the {@code METADATA} clause of the request, or {@code null} when it carried none
   * @param indexType the requested index type, named in the reader's error messages
   *
   * @return one human-readable line per differing setting, empty when the request is already satisfied
   */
  public final List<String> findUserSettingMismatches(final JSONObject requested, final Schema.INDEX_TYPE indexType) {
    if (requested == null || requested.isEmpty())
      return List.of();

    final IndexMetadata asRequested = copy(typeName,
        propertyNames == null ? null : propertyNames.toArray(new String[0]), associatedBucketId);
    asRequested.fromUserMetadata(requested, indexType);

    final List<String> mismatches = new ArrayList<>();
    for (final String key : requested.keySet()) {
      final Object current = getUserMetadataValue(key);
      final Object wanted = asRequested.getUserMetadataValue(key);
      if (!isSameUserSetting(key, current, wanted))
        mismatches.add(key + "=" + current + " (requested " + wanted + ")");
    }
    // Stable order: a JSONObject key set is unordered, and an error message that reshuffles between two identical
    // statements is one nobody can match on.
    Collections.sort(mismatches);
    return mismatches;
  }

  /**
   * Whether the value this definition holds for {@code key} satisfies the {@code wanted} one of a request. Equality, unless
   * the index type has a setting that stops being meaningful once it has taken effect.
   */
  protected boolean isSameUserSetting(final String key, final Object current, final Object wanted) {
    return Objects.equals(current, wanted);
  }

  /**
   * Reads an integer-valued key of the {@code METADATA} clause.
   * <p>
   * Every value in that clause comes from the statement, so a value of the wrong shape is a client mistake and must
   * answer HTTP 400. Reading it straight off the JSON getters does not achieve that: a cast to {@code Number} raises
   * {@code ClassCastException} and a JSON object raises {@code UnsupportedOperationException}, neither of which the SQL
   * layer turns into a parsing error, so they escaped as a 500 (issue #5639).
   * <p>
   * A quoted number is accepted - {@code {"dimensions": "8"}} means 8, the same as everywhere else in the clause - but
   * a fractional value is refused rather than truncated: these keys are counts and limits, so silently reading
   * {@code 8.5} as {@code 8} would drop the very kind of typo this reader exists to report.
   */
  protected static int metadataInt(final JSONObject json, final String key) {
    final Number number = metadataNumber(json, key, "a whole number");
    final double value = number.doubleValue();
    if (value != Math.rint(value))
      throw new IllegalArgumentException(
          "Index metadata '" + key + "' must be a whole number, got: " + json.get(key));
    // Report an overflow as an overflow. Sharing the "must be a whole number" message here would be technically true
    // of 3000000000 and useless to whoever wrote it.
    if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE)
      throw new IllegalArgumentException("Index metadata '" + key + "' must be between " + Integer.MIN_VALUE + " and "
          + Integer.MAX_VALUE + ", got: " + json.get(key));
    return number.intValue();
  }

  /**
   * Reads a decimal-valued key of the {@code METADATA} clause, accepting the quoted form. See {@link #metadataInt} for
   * why the raw JSON getters are not enough.
   */
  protected static float metadataFloat(final JSONObject json, final String key) {
    final float value = metadataNumber(json, key, "a number").floatValue();
    // A magnitude no float can hold arrives as an infinity, and an infinite tuning factor is not a value the caller can
    // have meant. Report it for the same reason metadataInt reports an overflow instead of truncating.
    if (!Float.isFinite(value))
      throw new IllegalArgumentException(
          "Index metadata '" + key + "' must be a finite number, got: " + json.get(key));
    return value;
  }

  /**
   * Reads a boolean-valued key of the {@code METADATA} clause. Only a real boolean, or the strings {@code "true"} /
   * {@code "false"}, are accepted, so {@code {"addHierarchy": "yes"}} cannot quietly disable the setting the user was
   * asking for (issue #5639).
   * <p>
   * {@link JSONObject#getBoolean(String)} enforces the same rule since issue #5935, but it reports a violation with a
   * {@code JSONException}. This stays on {@link IllegalArgumentException}, which is what the DDL path expects and what
   * the HTTP layer already maps to 400, and keeps the message naming the offending metadata key.
   */
  protected static boolean metadataBoolean(final JSONObject json, final String key) {
    final Object value = json.get(key);
    if (value instanceof Boolean b)
      return b;
    if (value instanceof String s) {
      if ("true".equalsIgnoreCase(s.trim()))
        return true;
      if ("false".equalsIgnoreCase(s.trim()))
        return false;
    }
    throw new IllegalArgumentException("Index metadata '" + key + "' must be true or false, got: " + value);
  }

  private static Number metadataNumber(final JSONObject json, final String key, final String expected) {
    final Object value = json.get(key);
    if (value instanceof Number n)
      return n;
    if (value instanceof String s)
      try {
        return new BigDecimal(s.trim());
      } catch (final NumberFormatException e) {
        throw new IllegalArgumentException("Index metadata '" + key + "' must be " + expected + ", got: " + value, e);
      }
    throw new IllegalArgumentException("Index metadata '" + key + "' must be " + expected + ", got: " + value);
  }

  /**
   * Whether this definition carries the indications of WHAT to index - a type and the properties of it whose values
   * populate the index - which is what {@link com.arcadedb.index.Index#isAutomatic()} answers.
   * <p>
   * The empty check is the whole point and cannot be dropped for a plain null check: the constructor above coerces a
   * null property list to {@link List#of()}, so {@code propertyNames} is never null and a manual index - the one kind
   * built with {@code new IndexMetadata(null, null, -1)} and never bound to a type - used to report itself as
   * automatic. {@code REBUILD INDEX *} and {@code COMPACT INDEX *} both select their targets on that answer, so every
   * manual index entered a sweep that could only fail on it (issue #5780).
   *
   * @return true when the index is derived from records, false when its entries are whatever the caller put in it
   */
  public boolean hasIndexedProperties() {
    return propertyNames != null && !propertyNames.isEmpty();
  }

  /**
   * The canonical spelling of a collation keyword, and the one chokepoint every path that sets one goes through.
   * <p>
   * Two things used to go wrong here, both silently. The keyword was upper-cased with the no-argument
   * {@code toUpperCase()}, so on a Turkish, Azeri or Lithuanian server {@code "ci"} became {@code "Cİ"} (a DOTTED
   * capital I, U+0130) which matches {@link #COLLATION_CI} nowhere - and the result was not rejected, it was stored.
   * {@code CREATE INDEX ... (n COLLATE ci) UNIQUE} therefore built an ordinary case-SENSITIVE index: the unique
   * constraint stopped rejecting {@code 'alpha'} next to {@code 'Alpha'}, and {@code WHERE n = 'ALPHA'} answered
   * zero rows. Because the collation list is PERSISTED, moving the database to a normal-locale server did not
   * repair an index already built (issue #7900).
   * <p>
   * {@code Locale.ROOT} fixes the first half. Refusing a keyword this engine does not implement fixes the second,
   * and covers every other way a wrong one can arrive - a typo included - instead of only the locale one.
   * <p>
   * {@link #fromJSON} deliberately does NOT come through here. It is the load-from-disk path, and an index built
   * before this fix can carry the corrupted {@code "Cİ"} on disk: validating there would turn a database that
   * opens today - silently case-sensitive, but open - into one that refuses to. Such an index stays wrong until
   * it is rebuilt, which is what the issue records; the chokepoint's job is to stop a NEW one being written.
   */
  public static String normalizeCollation(final String collation) {
    if (collation == null)
      return COLLATION_DEFAULT;

    final String normalized = collation.trim().toUpperCase(Locale.ROOT);
    if (COLLATION_CI.equals(normalized) || COLLATION_DEFAULT.equals(normalized))
      return normalized;

    throw new IllegalArgumentException(
        "Unsupported collation '" + collation + "'. Supported collations are: " + COLLATION_CI + ", " + COLLATION_DEFAULT);
  }

  /**
   * Returns true if the property at the given index has case-insensitive collation.
   */
  public boolean isCaseInsensitive(final int propertyIndex) {
    return collations != null && propertyIndex < collations.size()
        && COLLATION_CI.equals(collations.get(propertyIndex));
  }

  /**
   * Returns true if any property in this index has case-insensitive collation.
   */
  public boolean hasAnyCaseInsensitive() {
    if (collations == null)
      return false;
    for (final String c : collations)
      if (COLLATION_CI.equals(c))
        return true;
    return false;
  }

  /**
   * The metadata an index rebuild has to carry over into the new index file: everything
   * {@link com.arcadedb.index.IndexInternal#getMetadataForNewFile()} answers, retargeted to the type and properties the
   * rebuilt index is created against, with the two adjustments a rebuild - and only a rebuild - is entitled to make.
   * <p>
   * FULL_TEXT's BM25 corpus counters are left behind (which {@link FullTextIndexMetadata#copy} already does) so the
   * re-index pass recomputes them from scratch instead of doubling the persisted totals. GEOSPATIAL's tokenization is
   * reset to {@link GeoIndexMetadata#DEFAULT_TOKENIZATION}: a rebuild is a full re-read of every record, which is the
   * one safe moment to publish the compact FRONTIER layout on an index created before 26.8.1 (#5478).
   * <p>
   * Reads through the accessor rather than round-tripping the index's persisted JSON, which is what it used to do for
   * FULL_TEXT and GEOSPATIAL and could not do at all for LSM_SPARSE_VECTOR: falling through to {@code getMetadata()}
   * there answered with the underlying LSM-Tree's plain metadata, and the sparse builder refuses it outright, so
   * {@code REBUILD INDEX} and {@code CHECK DATABASE FIX} on a sparse-vector index failed with "requires
   * LSMSparseVectorIndexMetadata but got IndexMetadata" (issue #5742). One accessor answers for every index type, so an
   * index type added later cannot be forgotten here.
   * <p>
   * Shared by {@code RebuildIndexStatement.buildIndex()} and {@code DatabaseChecker}'s auto-fix rebuild path, which
   * both drop and recreate a corrupted or explicitly-rebuilt index the same way (issue #5934).
   *
   * @param idx           the index being rebuilt, read before it is dropped
   * @param typeName      the type name the rebuilt index will be created against
   * @param propertyNames the property names the rebuilt index will be created against
   */
  public static IndexMetadata reconstructForRebuild(final IndexInternal idx, final String typeName,
      final String[] propertyNames) {
    final IndexMetadata source = idx.getMetadataForNewFile();
    if (source == null)
      return null;

    // bucketId -1: the per-bucket builder binds each sub-index during create().
    final IndexMetadata metadata = source.copy(typeName, propertyNames, -1);
    if (metadata instanceof GeoIndexMetadata geoMetadata) {
      geoMetadata.setTokenization(GeoIndexMetadata.DEFAULT_TOKENIZATION);
      // re-tokenized from every record under the current reading of a shape (issue #10210)
      geoMetadata.setPlanar(true);
      // and at the bounded level, which a polar shape needs to stay a few hundred cells
      geoMetadata.setBoundedDetail(true);
    } else if (metadata instanceof FullTextIndexMetadata fullTextMetadata)
      // every posting is written again, each property with its own analyzer (issue #12163)
      fullTextMetadata.setFieldAnalyzersApplied(true);
    return metadata;
  }
}
