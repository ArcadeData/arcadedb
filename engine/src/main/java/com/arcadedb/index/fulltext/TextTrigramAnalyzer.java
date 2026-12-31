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
package com.arcadedb.index.fulltext;

import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.Schema;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.ngram.NGramTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The analyzer of a Cypher {@code TEXT} index (issue #13472): the whole value split into its case-sensitive trigrams, the
 * structure of Neo4j's {@code text-2.0} index provider, which serves {@code CONTAINS} and {@code ENDS WITH} as well as
 * {@code STARTS WITH} and equality. No lower-casing and no stop words: a TEXT index matches the exact characters of the value.
 * A value shorter than three characters has no trigram.
 * <p>
 * A TEXT index is a FULL_TEXT index built with this analyzer, and the analyzer is what tells it apart from a
 * {@code CREATE FULLTEXT INDEX}: its class name is persisted with the index, so {@link #isTextIndex} answers after a reopen.
 */
public final class TextTrigramAnalyzer extends Analyzer {
  public static final int GRAM_SIZE = 3;

  /**
   * The instance the searches split their patterns with: an analyzer is thread-safe, each thread reusing its own token stream,
   * and this one has no setting, so it splits a pattern exactly as the analyzer the index was built with split the values.
   */
  private static final TextTrigramAnalyzer SHARED = new TextTrigramAnalyzer();

  public TextTrigramAnalyzer() {
  }

  /**
   * The distinct trigrams of {@code text}, in the order they first appear: the keys a TEXT index holds for a value containing it.
   * Empty for a text shorter than {@link #GRAM_SIZE} characters, which a trigram lookup cannot narrow.
   * <p>
   * At most {@link LSMTreeFullTextIndex#MAX_QUERY_TOKENS} are answered, the first ones: a search on a subset of them narrows less
   * and is exact all the same, as the predicate is evaluated on every candidate.
   */
  public static Set<String> distinctTrigrams(final String text) {
    final Set<String> trigrams = new LinkedHashSet<>();
    try (final TokenStream stream = SHARED.tokenStream("", text)) {
      final CharTermAttribute term = stream.addAttribute(CharTermAttribute.class);
      stream.reset();
      while (trigrams.size() < LSMTreeFullTextIndex.MAX_QUERY_TOKENS && stream.incrementToken())
        trigrams.add(term.toString());
      stream.end();
    } catch (final IOException e) {
      // a string reader does not fail
      throw new UncheckedIOException(e);
    }
    return trigrams;
  }

  @Override
  protected TokenStreamComponents createComponents(final String fieldName) {
    return new TokenStreamComponents(new NGramTokenizer(GRAM_SIZE, GRAM_SIZE));
  }

  /**
   * Whether {@code index} is a Cypher TEXT index: a FULL_TEXT index on one property built with this analyzer. A FULL_TEXT index on
   * several properties that names this analyzer is a full-text index like any other, since a TEXT index has one property.
   */
  public static boolean isTextIndex(final Index index) {
    if (index == null || index.getType() != Schema.INDEX_TYPE.FULL_TEXT || index.getPropertyNames().size() != 1)
      return false;
    // the analyzer is in the configuration of the bucket indexes, the same on each of them. One snapshot of them: a drop removes
    // them one by one, so the list can be empty by a second read
    final Index bucketIndex;
    if (index instanceof TypeIndex typeIndex) {
      final Index[] bucketIndexes = typeIndex.getIndexesOnBuckets();
      bucketIndex = bucketIndexes.length > 0 ? bucketIndexes[0] : null;
    } else
      bucketIndex = index;
    if (!(bucketIndex instanceof LSMTreeFullTextIndex fullText))
      return false;
    final FullTextIndexMetadata metadata = fullText.getFullTextMetadata();
    return metadata != null && TextTrigramAnalyzer.class.getName().equals(metadata.getAnalyzerClass());
  }
}
