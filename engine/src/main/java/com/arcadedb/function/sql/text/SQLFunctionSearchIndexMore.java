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
package com.arcadedb.function.sql.text;

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.index.fulltext.MoreLikeThisConfig;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;

import java.util.*;

/**
 * SQL function to search for documents similar to source documents using More Like This.
 *
 * Usage: SEARCH_INDEX_MORE('indexName', [sourceRIDs], {metadata})
 * Example: SELECT FROM Article WHERE SEARCH_INDEX_MORE('Article[title,body]', [#1:0])
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionSearchIndexMore extends SQLFunctionAbstract {
  public static final String NAME  = "fulltext.searchIndexMore";
  public static final String ALIAS = "search_index_more";

  public SQLFunctionSearchIndexMore() {
    super(NAME);
  }

  @Override
  public String getAlias() {
    return ALIAS;
  }

  /**
   * The declared arity is the contract the parse-time gate enforces (issue #11927): it used to be checked only inside
   * execute(), and a fourth argument was ignored without a word.
   */
  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public Object execute(final Object iThis, final Identifiable iCurrentRecord, final Object iCurrentResult,
      final Object[] iParams, final CommandContext iContext) {

    checkArity(iParams);

    if (iParams[0] == null || iParams[1] == null)
      throw new InvalidArgumentException("SEARCH_INDEX_MORE() parameters cannot be null");

    final String indexName = iParams[0].toString();

    // Convert sourceRIDs to Set<RID>
    final Set<RID> sourceRids = parseSourceRIDs(iParams[1]);

    // Parse optional options. Preferred form is a typed map, validated against MoreLikeThisConfig.OPTION_KEYS.
    // A JSON string is still accepted for backward compatibility.
    final MoreLikeThisConfig config;
    if (iParams.length >= 3 && iParams[2] != null) {
      if (iParams[2] instanceof Map<?, ?> rawMap) {
        config = MoreLikeThisConfig.fromOptions(new FunctionOptions(NAME, rawMap, MoreLikeThisConfig.OPTION_KEYS));
      } else {
        try {
          config = MoreLikeThisConfig.fromJSON(new JSONObject(iParams[2].toString()));
        } catch (final JSONException e) {
          // issue #11589: options that are neither a map nor a JSON object are the caller's mistake
          throw new InvalidArgumentException(NAME + "() options must be a map or a JSON object: " + e.getMessage(), e);
        }
      }
    } else {
      config = new MoreLikeThisConfig();
    }

    // Validate source RID count
    if (sourceRids.isEmpty())
      throw new InvalidArgumentException("SEARCH_INDEX_MORE requires at least one source RID");

    if (sourceRids.size() > config.getMaxSourceDocs())
      throw new InvalidArgumentException("Source RIDs (" + sourceRids.size() + ") exceeds maxSourceDocs limit (" + config.getMaxSourceDocs() + ")");

    // Cache key, kept in the opaque cache rather than the variable namespace, which reads a '.' as a nested path (issue #4734)
    final String cacheKey = "search_index_more:" + indexName + ":" + sourceRids + ":" + config.hashCode();

    // Try to get cached results
    @SuppressWarnings("unchecked")
    Map<RID, float[]> allResults = (Map<RID, float[]>) iContext.getCachedValue(cacheKey);

    if (allResults == null) {
      allResults = new HashMap<>();

      final Database database = iContext.getDatabase();
      final Schema schema = database.getSchema();
      // The name of a full-text index over several labels (issue #11137) designates the per-type indexes it spans. An index name is
      // unique across the database, so a name that is an index is not a logical one, and the walk of the types is paid only by a
      // name that is not
      final List<TypeIndex> logical = schema.existsIndex(indexName) ? null : MultiTypeIndexes.resolve(schema, indexName);
      final List<Index> bucketIndexes = new ArrayList<>();
      if (logical != null) {
        if (logical.isEmpty())
          throw new CommandExecutionException("Index '" + indexName + "' has no full-text index left");
        // The members share the indexed properties, so the terms of a source document are read the same way through each of them,
        // whatever its type: every member is searched with every source, and a record belongs to one type, so no two members match
        // the same RID. The scores are those of each member (see MultiTypeIndexes)
        for (final TypeIndex member : logical) {
          final Index[] memberBuckets = member.getIndexesOnBuckets();
          if (memberBuckets.length == 0 || !(memberBuckets[0] instanceof LSMTreeFullTextIndex))
            throw new InvalidArgumentException("Index '" + member.getName() + "' is not a full-text index");
          bucketIndexes.addAll(Arrays.asList(memberBuckets));
        }
      } else {
        final Index index = schema.getIndexByName(indexName);

        if (index == null)
          throw new SchemaException("Index '" + indexName + "' not found");

        if (!(index instanceof final TypeIndex typeIndex))
          throw new InvalidArgumentException("Index '" + indexName + "' is not a type index");

        final Index[] buckets = typeIndex.getIndexesOnBuckets();

        if (buckets.length == 0 || !(buckets[0] instanceof LSMTreeFullTextIndex))
          throw new InvalidArgumentException("Index '" + indexName + "' is not a full-text index");
        // a TEXT index is a full-text index over trigrams: the terms of a source document are not what it holds (issue #15231)
        FullTextSearch.requireNotTextIndex(typeIndex, indexName);
        bucketIndexes.addAll(Arrays.asList(buckets));
      }

      // Validate source RIDs exist
      for (final RID rid : sourceRids) {
        if (!database.existsRecord(rid))
          throw new RecordNotFoundException("Record " + rid + " not found", rid);
      }

      // Execute MLT search across all bucket indexes, stopping when the statement is terminated or past its deadline (#9894)
      final WorkGuard guard = WorkGuard.forCommandDeadline(iContext);
      float maxScore = 0f;

      for (final Index bucketIndex : bucketIndexes) {
        if (bucketIndex instanceof final LSMTreeFullTextIndex ftIndex) {
          try (final IndexCursor cursor = ftIndex.searchMoreLikeThis(sourceRids, config, guard)) {
            while (cursor.hasNext()) {
              final Identifiable match = cursor.next();
              final float score = (float) cursor.getScore();

              allResults.compute(match.getIdentity(), (k, v) -> {
                if (v == null) return new float[] { score, 0f };
                v[0] += score;
                return v;
              });

              if (score > maxScore)
                maxScore = score;
            }
          }
        }
      }

      // Normalize scores to 0.0-1.0 for $similarity
      if (maxScore > 0f) {
        for (final float[] scoreAndSim : allResults.values()) {
          scoreAndSim[1] = scoreAndSim[0] / maxScore;
        }
      }

      iContext.setCachedValue(cacheKey, allResults);
    }

    // Check if current record matches
    if (iCurrentRecord != null) {
      final RID rid = iCurrentRecord.getIdentity();
      final boolean matches = allResults.containsKey(rid);

      if (matches) {
        final float[] scoreAndSim = allResults.get(rid);
        iContext.setVariable("$score", scoreAndSim[0]);
        iContext.setVariable("$similarity", scoreAndSim[1]);
      } else {
        iContext.setVariable("$score", 0f);
        iContext.setVariable("$similarity", 0f);
      }

      return matches;
    }

    // Return cursor with all results
    final List<IndexCursorEntry> entries = new ArrayList<>();
    for (final Map.Entry<RID, float[]> entry : allResults.entrySet()) {
      entries.add(new IndexCursorEntry(new Object[] {}, entry.getKey(), (int) entry.getValue()[0]));
    }
    entries.sort((a, b) -> Integer.compare(b.score, a.score));

    return new TempIndexCursor(entries);
  }

  private Set<RID> parseSourceRIDs(final Object sourceRIDsParam) {
    final Set<RID> result = new HashSet<>();

    if (sourceRIDsParam instanceof Collection) {
      for (final Object item : (Collection<?>) sourceRIDsParam) {
        if (item == null)
          throw new InvalidArgumentException(NAME + "() source RIDs cannot be null");
        if (item instanceof RID) {
          result.add((RID) item);
        } else if (item instanceof Identifiable) {
          result.add(((Identifiable) item).getIdentity());
        } else {
          result.add(new RID(item.toString()));
        }
      }
    } else if (sourceRIDsParam instanceof RID) {
      result.add((RID) sourceRIDsParam);
    } else {
      throw new TypeMismatchException("sourceRIDs must be a Collection of RIDs");
    }

    return result;
  }

  /** Sets {@code $score} and {@code $similarity} on every record it is evaluated on, 0 for one it does not match (#11773). */
  @Override
  public boolean setsScore() {
    return true;
  }

  @Override
  public boolean setsSimilarity() {
    return true;
  }

  @Override
  public String getSyntax() {
    return "SEARCH_INDEX_MORE(<index-name>, <source-rids>, [<metadata>])";
  }
}
