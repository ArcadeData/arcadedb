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
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.MoreLikeThisConfig;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;

import java.util.*;

/**
 * SQL function to search for documents similar to source documents using More Like This,
 * based on field names (automatically finding the appropriate full-text index).
 *
 * Usage: SEARCH_FIELDS_MORE(['field1', 'field2'], [sourceRIDs], {metadata})
 * Example: SELECT FROM Article WHERE SEARCH_FIELDS_MORE(['title', 'body'], [#1:0])
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionSearchFieldsMore extends SQLFunctionAbstract {
  public static final String NAME  = "fulltext.searchFieldsMore";
  public static final String ALIAS = "search_fields_more";

  public SQLFunctionSearchFieldsMore() {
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
  public Object execute(final Object iThis, final Identifiable iCurrentRecord, final Object iCurrentResult,
      final Object[] iParams, final CommandContext iContext) {

    checkArity(iParams);

    if (iParams[0] == null || iParams[1] == null)
      throw new InvalidArgumentException("SEARCH_FIELDS_MORE() parameters cannot be null");

    // Parse field names from first parameter
    final List<String> fieldNames = parseFieldNames(iParams[0]);

    if (fieldNames.isEmpty())
      throw new InvalidArgumentException("SEARCH_FIELDS_MORE() requires at least one field name");

    // Convert sourceRIDs to Set<RID>
    final Set<RID> sourceRids = parseSourceRIDs(iParams[1]);

    if (sourceRids.isEmpty())
      throw new InvalidArgumentException("SEARCH_FIELDS_MORE() requires at least one source RID");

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
    if (sourceRids.size() > config.getMaxSourceDocs())
      throw new InvalidArgumentException("Source RIDs (" + sourceRids.size() + ") exceeds maxSourceDocs limit (" + config.getMaxSourceDocs() + ")");

    final Database database = iContext.getDatabase();

    // Determine the type from the current record or query context
    String typeName = null;
    if (iCurrentRecord != null) {
      typeName = iCurrentRecord.asDocument().getTypeName();
    }

    if (typeName == null)
      throw new InvalidArgumentException("SEARCH_FIELDS_MORE() requires a type context (use in WHERE clause with FROM)");

    // Cache key, kept in the opaque cache rather than the variable namespace, which reads a '.' in a field name as a nested
    // path (issue #4734)
    final String cacheKey = "search_fields_more:" + typeName + ":" + fieldNames + ":" + sourceRids + ":" + config.hashCode();

    // Try to get cached results
    MoreLikeThisFunctionSearch search = (MoreLikeThisFunctionSearch) iContext.getCachedValue(cacheKey);

    if (search == null) {
      final DocumentType type = database.getSchema().getType(typeName);

      // Find full-text index matching the fields. A Cypher TEXT index is a FULL_TEXT index over trigrams, not words: the terms of
      // the source records would be their trigrams, so it is never chosen (issue #13934)
      final Collection<TypeIndex> indexes = type.getAllIndexes(true);
      TypeIndex matchingIndex = matchingIndex(TypeIndex.filterReadyForQueries(indexes), fieldNames);
      if (matchingIndex == null) {
        // Only an index can answer: one created after this transaction wrote to the type is refused, not reported as missing (#14689)
        matchingIndex = matchingIndex(TypeIndex.filterHiddenFromTransaction(indexes), fieldNames);
        if (matchingIndex != null)
          matchingIndex.requireVisibleToTransaction();
      }

      if (matchingIndex == null)
        throw new InvalidArgumentException("No full-text index found for fields: " + fieldNames);

      search = new MoreLikeThisFunctionSearch(List.of(matchingIndex), sourceRids, config, iContext);
      iContext.setCachedValue(cacheKey, search);
    }

    return search.evaluate(iCurrentRecord, iContext);
  }

  private static TypeIndex matchingIndex(final List<TypeIndex> indexes, final List<String> fieldNames) {
    for (final TypeIndex typeIndex : indexes)
      if (typeIndex.getType() == Schema.INDEX_TYPE.FULL_TEXT && !TextTrigramAnalyzer.isTextIndex(typeIndex)
          && typeIndex.getPropertyNames().containsAll(fieldNames))
        return typeIndex;
    return null;
  }

  private List<String> parseFieldNames(final Object fieldsParam) {
    final List<String> fieldNames = new ArrayList<>();

    if (fieldsParam instanceof Collection) {
      for (final Object f : (Collection<?>) fieldsParam)
        fieldNames.add(fieldName(f));
    } else if (fieldsParam instanceof Object[] array) {
      for (final Object f : array)
        fieldNames.add(fieldName(f));
    } else {
      fieldNames.add(fieldsParam.toString());
    }

    return fieldNames;
  }

  private static String fieldName(final Object field) {
    if (field == null)
      throw new InvalidArgumentException("SEARCH_FIELDS_MORE() field names cannot be null");
    return field.toString();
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
    return "SEARCH_FIELDS_MORE(<field-names>, <source-rids>, [<metadata>])";
  }
}
