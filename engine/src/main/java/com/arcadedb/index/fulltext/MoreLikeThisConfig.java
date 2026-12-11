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
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.index.fulltext;

import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.serializer.json.JSONObject;

import java.util.Objects;
import java.util.Set;

/**
 * Configuration for More Like This (MLT) queries. Holds all parameters that control
 * term selection and query generation for finding similar documents.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class MoreLikeThisConfig {
  /**
   * Keys accepted by {@link #fromOptions(FunctionOptions)}. Exposed so SQL functions can wire this set into
   * {@link FunctionOptions} for unknown-key rejection.
   */
  public static final Set<String> OPTION_KEYS = Set.of("minTermFreq", "minDocFreq", "maxDocFreqPercent", "maxQueryTerms",
      "minWordLen", "maxWordLen", "boostByScore", "excludeSource", "maxSourceDocs");

  private int   minTermFreq       = 2;
  private int   minDocFreq        = 5;
  private Float maxDocFreqPercent = null;
  private int   maxQueryTerms     = 25;
  private int   minWordLen        = 0;
  private int   maxWordLen        = 0;
  private boolean boostByScore  = true;
  private boolean excludeSource = true;
  private int     maxSourceDocs = 25;

  /**
   * Creates a configuration with default values.
   */
  public MoreLikeThisConfig() {
  }

  /**
   * Creates a configuration from JSON parameters. Missing parameters use defaults.
   *
   * @param json JSON object with configuration parameters (can be null for defaults)
   * @return configuration instance
   */
  public static MoreLikeThisConfig fromJSON(final JSONObject json) {
    final MoreLikeThisConfig config = new MoreLikeThisConfig();

    if (json == null) {
      return config;
    }

    if (json.has("minTermFreq")) {
      config.setMinTermFreq(json.getInt("minTermFreq"));
    }
    if (json.has("minDocFreq")) {
      config.setMinDocFreq(json.getInt("minDocFreq"));
    }
    // null means no limit; any other value is read as a number like the other options, never silently ignored
    if (!json.isNull("maxDocFreqPercent"))
      config.setMaxDocFreqPercent(json.getFloat("maxDocFreqPercent"));
    if (json.has("maxQueryTerms")) {
      config.setMaxQueryTerms(json.getInt("maxQueryTerms"));
    }
    if (json.has("minWordLen")) {
      config.setMinWordLen(json.getInt("minWordLen"));
    }
    if (json.has("maxWordLen")) {
      config.setMaxWordLen(json.getInt("maxWordLen"));
    }
    if (json.has("boostByScore")) {
      config.boostByScore = json.getBoolean("boostByScore");
    }
    if (json.has("excludeSource")) {
      config.excludeSource = json.getBoolean("excludeSource");
    }
    if (json.has("maxSourceDocs")) {
      config.setMaxSourceDocs(json.getInt("maxSourceDocs"));
    }

    config.checkWordLenRange();
    return config;
  }

  /**
   * Creates a configuration from a typed {@link FunctionOptions} bag. Missing keys keep the defaults. The caller is responsible
   * for building the {@code FunctionOptions} with {@link #OPTION_KEYS} as the set of allowed keys so that typos are rejected.
   */
  public static MoreLikeThisConfig fromOptions(final FunctionOptions opts) {
    final MoreLikeThisConfig config = new MoreLikeThisConfig();
    if (opts == null || opts.isEmpty())
      return config;

    config.setMinTermFreq(opts.getInt("minTermFreq", config.minTermFreq));
    config.setMinDocFreq(opts.getInt("minDocFreq", config.minDocFreq));
    // null means no limit, as the default: reading it as 0 would refuse it as out of range
    if (opts.get("maxDocFreqPercent") != null)
      config.setMaxDocFreqPercent((float) opts.getDouble("maxDocFreqPercent", 0d));
    config.setMaxQueryTerms(opts.getInt("maxQueryTerms", config.maxQueryTerms));
    config.setMinWordLen(opts.getInt("minWordLen", config.minWordLen));
    config.setMaxWordLen(opts.getInt("maxWordLen", config.maxWordLen));
    config.boostByScore = opts.getBoolean("boostByScore", config.boostByScore);
    config.excludeSource = opts.getBoolean("excludeSource", config.excludeSource);
    config.setMaxSourceDocs(opts.getInt("maxSourceDocs", config.maxSourceDocs));

    config.checkWordLenRange();
    return config;
  }

  /**
   * Minimum term frequency in the source document(s) to consider a term.
   * Terms appearing less frequently are ignored.
   * Default: 2
   */
  public int getMinTermFreq() {
    return minTermFreq;
  }

  /**
   * Minimum document frequency across the index for a term to be considered.
   * Terms appearing in fewer documents are ignored (too rare).
   * Default: 5
   */
  public int getMinDocFreq() {
    return minDocFreq;
  }

  /**
   * Maximum document frequency as a fraction of total documents, greater than 0.0 and at most 1.0 (0.5 = 50%).
   * Terms appearing in a larger fraction of the documents are ignored (too common).
   * Null means no limit.
   * Default: null
   */
  public Float getMaxDocFreqPercent() {
    return maxDocFreqPercent;
  }

  /**
   * Maximum number of query terms to select from the source document(s).
   * Limits the complexity of the generated query.
   * Default: 25
   */
  public int getMaxQueryTerms() {
    return maxQueryTerms;
  }

  /**
   * Minimum word length to consider. Words shorter than this are ignored.
   * 0 means no minimum.
   * Default: 0
   */
  public int getMinWordLen() {
    return minWordLen;
  }

  /**
   * Maximum word length to consider. Words longer than this are ignored.
   * 0 means no maximum.
   * Default: 0
   */
  public int getMaxWordLen() {
    return maxWordLen;
  }

  /**
   * Whether to boost terms by their TF-IDF score in the source document.
   * When true, more important terms get higher weight in the query.
   * Default: true
   */
  public boolean isBoostByScore() {
    return boostByScore;
  }

  /**
   * Whether to exclude the source document(s) from results.
   * Default: true
   */
  public boolean isExcludeSource() {
    return excludeSource;
  }

  /**
   * Maximum number of source documents to analyze for term extraction.
   * Only applies when searching from multiple documents.
   * Default: 25
   */
  public int getMaxSourceDocs() {
    return maxSourceDocs;
  }

  public MoreLikeThisConfig setMinTermFreq(final int minTermFreq) {
    checkAtLeast("minTermFreq", minTermFreq, 0);
    this.minTermFreq = minTermFreq;
    return this;
  }

  public MoreLikeThisConfig setMinDocFreq(final int minDocFreq) {
    checkAtLeast("minDocFreq", minDocFreq, 0);
    this.minDocFreq = minDocFreq;
    return this;
  }

  public MoreLikeThisConfig setMaxDocFreqPercent(final Float maxDocFreqPercent) {
    // a fraction of the documents: 0 would drop every term a document holds, and NaN fails both comparisons
    if (maxDocFreqPercent != null && !(maxDocFreqPercent > 0f && maxDocFreqPercent <= 1f))
      throw new IllegalArgumentException(
          "More Like This option 'maxDocFreqPercent' must be a fraction of the documents greater than 0.0 and at most 1.0 (0.5 = 50%), found: "
              + maxDocFreqPercent);
    this.maxDocFreqPercent = maxDocFreqPercent;
    return this;
  }

  public MoreLikeThisConfig setMaxQueryTerms(final int maxQueryTerms) {
    checkAtLeast("maxQueryTerms", maxQueryTerms, 1);
    this.maxQueryTerms = maxQueryTerms;
    return this;
  }

  public MoreLikeThisConfig setMinWordLen(final int minWordLen) {
    checkAtLeast("minWordLen", minWordLen, 0);
    this.minWordLen = minWordLen;
    return this;
  }

  public MoreLikeThisConfig setMaxWordLen(final int maxWordLen) {
    checkAtLeast("maxWordLen", maxWordLen, 0);
    this.maxWordLen = maxWordLen;
    return this;
  }

  public MoreLikeThisConfig setBoostByScore(final boolean boostByScore) {
    this.boostByScore = boostByScore;
    return this;
  }

  public MoreLikeThisConfig setExcludeSource(final boolean excludeSource) {
    this.excludeSource = excludeSource;
    return this;
  }

  public MoreLikeThisConfig setMaxSourceDocs(final int maxSourceDocs) {
    checkAtLeast("maxSourceDocs", maxSourceDocs, 1);
    this.maxSourceDocs = maxSourceDocs;
    return this;
  }

  /**
   * A minimum word length above the maximum lets no term through, so the query would silently answer nothing. Checked once every
   * option is applied, not in the setters, so the setters can still be chained in any order.
   */
  private void checkWordLenRange() {
    if (maxWordLen > 0 && minWordLen > maxWordLen)
      throw new IllegalArgumentException(
          "More Like This option 'minWordLen' (" + minWordLen + ") must not be greater than 'maxWordLen' (" + maxWordLen
              + ") when 'maxWordLen' is set (0 means no maximum)");
  }

  private static void checkAtLeast(final String option, final int value, final int min) {
    if (value < min)
      throw new IllegalArgumentException("More Like This option '" + option + "' must be " + min + " or greater, found: " + value);
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;

    final MoreLikeThisConfig that = (MoreLikeThisConfig) o;

    return minTermFreq == that.minTermFreq &&
           minDocFreq == that.minDocFreq &&
           maxQueryTerms == that.maxQueryTerms &&
           minWordLen == that.minWordLen &&
           maxWordLen == that.maxWordLen &&
           boostByScore == that.boostByScore &&
           excludeSource == that.excludeSource &&
           maxSourceDocs == that.maxSourceDocs &&
           Objects.equals(maxDocFreqPercent, that.maxDocFreqPercent);
  }

  @Override
  public int hashCode() {
    return Objects.hash(minTermFreq, minDocFreq, maxDocFreqPercent, maxQueryTerms,
                        minWordLen, maxWordLen, boostByScore, excludeSource, maxSourceDocs);
  }
}
