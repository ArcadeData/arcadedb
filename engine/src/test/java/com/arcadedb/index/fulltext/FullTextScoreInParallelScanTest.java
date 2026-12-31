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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15442: a WHERE that sets {@code $score} / {@code $similarity} on every record it is evaluated on
 * (SEARCH_INDEX_MORE, SEARCH_FIELDS_MORE, and a full-text call the index cannot serve) is the filter of the type scan. A
 * parallel scan evaluates its filter in the workers, each on a context of its own, so the variables never reached the
 * projection on the consumer and every row answered {@code null}. The scan stays sequential when its filter sets the score:
 * every answer here is the one the same statement gives with parallel scans disabled.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FullTextScoreInParallelScanTest extends TestHelper {
  // THE DATA OF THE ISSUE: EVERY MATCH OF ONE TERM HAS THE SAME SCORE
  private static final String TYPE   = "D4";
  // EVERY BUCKET HOLDS MATCHES OF DIFFERENT SCORES AND NON-MATCHES BETWEEN THEM, SO A SCORE READ FROM ANOTHER ROW THAN ITS OWN
  // (THE LAST ONE A WORKER FILTERED) CHANGES THE ANSWER
  private static final String VARIED = "Varied";

  private final Map<String, String> sources = new HashMap<>();

  @Override
  protected void beginTest() {
    final List<String> texts = new ArrayList<>();
    texts.add("alpha beta");
    for (int i = 1; i <= 6; i++)
      texts.add("alpha");
    texts.add("beta gamma");
    texts.add("beta gamma");
    create(TYPE, texts);

    final String[] shapes = { "alpha", "omega", "alpha beta", "zeta", "alpha beta gamma", "beta delta", "omega zeta", "gamma" };
    final List<String> varied = new ArrayList<>();
    varied.add("alpha beta gamma delta");
    for (int i = 0; i < 40; i++)
      varied.add(shapes[i % shapes.length]);
    create(VARIED, varied);

    // a filter that sets no score is still scanned in parallel: the fix does not take the parallel scan away from them
    assertThat(explain("SELECT id FROM " + TYPE + " WHERE id > 0")).contains("FETCH FROM TYPE " + TYPE + " WITH FILTER (parallel)");
  }

  private void create(final String type, final List<String> texts) {
    database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 4");
    database.command("sql", "CREATE PROPERTY " + type + ".t STRING");
    database.command("sql", "CREATE INDEX ON " + type + " (t) FULL_TEXT");
    database.transaction(() -> {
      for (int i = 0; i < texts.size(); i++)
        database.newDocument(type).set("id", i).set("t", texts.get(i)).save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM " + type + " WHERE id = 0")) {
      sources.put(type, rs.next().<RID>getProperty("rid").toString());
    }

    // the records are spread over the buckets, or the type would not be scanned in parallel to begin with
    final Set<Integer> used = new HashSet<>();
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM " + type)) {
      while (rs.hasNext())
        used.add(rs.next().<RID>getProperty("rid").getBucketId());
    }
    assertThat(used).hasSize(4);
  }

  @Test
  void moreLikeThisScoreAndSimilarityReachTheProjection() {
    // the statement of the issue: 8 matches, all with a score
    for (final String condition : new String[] { indexMore(TYPE), fieldsMore(TYPE) }) {
      final String query = "SELECT id, $score AS s, $similarity AS sim FROM " + TYPE + " WHERE " + condition + " = true ORDER BY id";

      final List<Map<String, Object>> rows = rows(query);
      assertThat(rows).as(condition).hasSize(8);
      for (final Map<String, Object> row : rows) {
        assertThat(row.get("s")).as(condition).isInstanceOf(Number.class);
        assertThat(row.get("sim")).as(condition).isInstanceOf(Number.class);
      }
      assertThat(rows).as(condition).isEqualTo(sequentialRows(query));
      assertThat(explain(query)).as(condition).contains("FETCH FROM TYPE " + TYPE + " WITH FILTER").doesNotContain("(parallel)");
    }

    // every row with its own score, not the one of another row
    for (final String condition : new String[] { indexMore(VARIED), fieldsMore(VARIED) }) {
      final String query = "SELECT id, $score AS s, $similarity AS sim FROM " + VARIED + " WHERE " + condition + " = true ORDER BY id";

      final List<Map<String, Object>> rows = rows(query);
      final Set<Object> scores = new HashSet<>();
      for (final Map<String, Object> row : rows)
        scores.add(row.get("s"));
      assertThat(scores).as(condition).doesNotContainNull().hasSizeGreaterThan(2);
      assertThat(rows).as(condition).isEqualTo(sequentialRows(query));
    }
  }

  @Test
  void theScoreIsKeptThroughCompositeConditions() {
    for (final String condition : new String[] { //
        indexMore(VARIED) + " = true AND id > 2", //
        "(" + fieldsMore(VARIED) + " = true OR id = 100)", //
        "NOT (" + indexMore(VARIED) + " = false)", //
        "(SEARCH_INDEX('" + VARIED + "[t]', 'gamma') = true OR id = 1)" }) {
      final String query = "SELECT id, $score AS s FROM " + VARIED + " WHERE " + condition + " ORDER BY id";

      final List<Map<String, Object>> rows = rows(query);
      assertThat(rows).as(condition).isNotEmpty();
      for (final Map<String, Object> row : rows)
        assertThat(row.get("s")).as(condition).isInstanceOf(Number.class);
      assertThat(rows).as(condition).isEqualTo(sequentialRows(query));
    }
  }

  @Test
  void theScoreIsKeptByAggregationsAndOrderings() {
    for (final String query : new String[] { //
        "SELECT count(*) AS n, sum($score) AS total, max($score) AS m, min($similarity) AS sim FROM " + VARIED + " WHERE "
            + indexMore(VARIED) + " = true", //
        "SELECT id, $score AS s FROM " + VARIED + " WHERE " + fieldsMore(VARIED) + " = true ORDER BY $score DESC, id LIMIT 3", //
        "SELECT id FROM " + VARIED + " WHERE " + indexMore(VARIED) + " = true ORDER BY $score DESC, id LIMIT 3" }) {
      final List<Map<String, Object>> rows = rows(query);
      assertThat(rows).as(query).isNotEmpty();
      for (final Map<String, Object> row : rows)
        assertThat(row.values()).as(query).doesNotContainNull();
      assertThat(rows).as(query).isEqualTo(sequentialRows(query));
      assertThat(explain(query)).as(query).doesNotContain("(parallel)");
    }
  }

  private String indexMore(final String type) {
    return "SEARCH_INDEX_MORE('" + type + "[t]', [" + sources.get(type) + "], {minTermFreq: 1, minDocFreq: 1})";
  }

  private String fieldsMore(final String type) {
    return "SEARCH_FIELDS_MORE(['t'], [" + sources.get(type) + "], {minTermFreq: 1, minDocFreq: 1})";
  }

  private List<Map<String, Object>> sequentialRows(final String query) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
    try {
      assertThat(explain(query)).doesNotContain("(parallel)");
      return rows(query);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);
    }
  }

  /** The rows, each with every property of its projection, a null one included. */
  private List<Map<String, Object>> rows(final String query) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Map<String, Object> values = new LinkedHashMap<>();
        for (final String name : row.getPropertyNames())
          values.put(name, row.getProperty(name));
        rows.add(values);
      }
    }
    return rows;
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }
}
