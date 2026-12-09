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
package com.arcadedb.query.sql.parser;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.FilterVerdictCache;
import com.arcadedb.query.sql.executor.SqlAstInspector;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.Map;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13963: {@code map CONTAINSVALUE (condition)} applies its condition to every map value, as {@code CONTAINS
 * (condition)} does to every item, and remembers the verdict per record the same way. The parser does not build the
 * condition form yet (it reads the parenthesized condition as an expression, #14957), so this test builds the node from
 * parsed parts and evaluates it on every row as the WHERE filter would.
 */
class ContainsValueConditionVerdictCacheTest extends TestHelper {
  private static final int RECORDS           = 30;
  private static final int CHUNKS_PER_RECORD = 10;
  private static final int VISIBLE_EVERY     = 5;

  @Override
  protected void beginTest() {
    database.command("sqlscript", """
        CREATE VERTEX TYPE Record;
        CREATE PROPERTY Record.status STRING;
        CREATE PROPERTY Record.partition STRING;
        CREATE DOCUMENT TYPE Chunk;
        CREATE PROPERTY Chunk.external_id STRING;
        CREATE PROPERTY Chunk.partition STRING;
        CREATE PROPERTY Chunk.links MAP;
        """).close();

    database.transaction(() -> {
      for (int r = 0; r < RECORDS; r++) {
        final String partition = r % VISIBLE_EVERY == 0 ? "p0" : "p1";
        final var record = database.newVertex("Record").set("status", "completed", "partition", partition).save();
        for (int c = 0; c < CHUNKS_PER_RECORD; c++)
          database.newDocument("Chunk").set("external_id", "R%03d-C%d".formatted(r, c), "links", Map.of("of", record.getIdentity()),
              "partition", c == 0 ? "p0" : null).save();
      }
    });
  }

  @Test
  void aContainsValueConditionIsEvaluatedOncePerDistinctRecord() {
    final ContainsValueCondition containsValue = containsValue("status = :status AND partition = 'p0'");
    final BasicCommandContext context = context();

    final TreeSet<String> ids = filter(containsValue, context);

    assertThat(ids).hasSize(RECORDS / VISIBLE_EVERY * CHUNKS_PER_RECORD);
    assertThat(ids).allMatch(id -> Integer.parseInt(id.substring(1, 4)) % VISIBLE_EVERY == 0);

    final FilterVerdictCache cache = (FilterVerdictCache) context.getCachedValue(FilterVerdictCache.CONTEXT_KEY);
    assertThat(cache).as("verdict cache in use").isNotNull();
    assertThat(cache.getMisses()).as("one evaluation per distinct record").isEqualTo(RECORDS);
    assertThat(cache.getHits()).isEqualTo(RECORDS * CHUNKS_PER_RECORD - RECORDS);
    assertThat(cache.size()).isEqualTo(RECORDS);
  }

  /** A condition that compares the map value with the row ({@code $current}) has a verdict per row and is not remembered. */
  @Test
  void aContainsValueConditionReadingTheRowIsNotCached() {
    final ContainsValueCondition containsValue = containsValue("partition = $current.partition");
    final BasicCommandContext context = context();

    final TreeSet<String> ids = filter(containsValue, context);

    // EVERY FIRST CHUNK CARRIES p0: IT MATCHES WHEN ITS RECORD IS IN p0, THE OTHER CHUNKS CARRY NO PARTITION AND NEVER MATCH
    assertThat(ids).hasSize(RECORDS / VISIBLE_EVERY);
    assertThat(ids).allMatch(id -> id.endsWith("-C0"));
    assertThat(context.getCachedValue(FilterVerdictCache.CONTEXT_KEY)).as("nothing remembered for a row-dependent condition").isNull();
  }

  private TreeSet<String> filter(final ContainsValueCondition containsValue, final BasicCommandContext context) {
    final TreeSet<String> ids = new TreeSet<>();
    database.transaction(() -> {
      for (final Iterator<? extends Identifiable> it = database.iterateType("Chunk", false); it.hasNext(); ) {
        final Document chunk = it.next().asDocument();
        context.setVariable("current", chunk);
        if (Boolean.TRUE.equals(containsValue.evaluate((Identifiable) chunk, context)))
          ids.add(chunk.getString("external_id"));
      }
    });
    return ids;
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(Map.of("status", "completed"));
    return context;
  }

  /** {@code links CONTAINSVALUE (condition)}, assembled from parsed parts: the parser reads only the expression form. */
  private ContainsValueCondition containsValue(final String condition) {
    final ContainsValueCondition containsValue = (ContainsValueCondition) find(
        "SELECT FROM Chunk WHERE links CONTAINSVALUE 1", ContainsValueCondition.class).copy();
    final Modifier filter = (Modifier) find("SELECT FROM Chunk WHERE links.values()[" + condition + "].size() > 0", Modifier.class);
    containsValue.condition = filter.condition.copy();
    containsValue.expression = null;
    return containsValue;
  }

  private SimpleNode find(final String sql, final Class<? extends SimpleNode> type) {
    final Statement statement = ((DatabaseInternal) database).getStatementCache().get(sql);
    final SimpleNode[] found = new SimpleNode[1];
    SqlAstInspector.allNodesMatch(statement, (SimpleNode node) -> {
      if (found[0] == null && type.isInstance(node) && (!(node instanceof Modifier modifier) || modifier.condition != null))
        found[0] = node;
      return true;
    });
    assertThat(found[0]).as(type.getSimpleName() + " in " + sql).isNotNull();
    return found[0];
  }
}
