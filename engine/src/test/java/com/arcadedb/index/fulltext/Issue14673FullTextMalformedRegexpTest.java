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

import com.arcadedb.TestHelper;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code /pattern/} clause with a malformed pattern makes the query fail with {@link FullTextQueryParseException}, the same as
 * any other query that does not parse. It does not match nothing, and it does not silently change the boolean query around it
 * (issue #14673).
 */
class Issue14673FullTextMalformedRegexpTest extends TestHelper {

  @Test
  void aMalformedRegexpClauseIsRefused() {
    createDocuments();

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];
      for (final String query : new String[] { "/[a/", "/al(pha/", "alpha -/[a/", "+alpha +/[a/", "alpha OR text:/a{2,1}/" })
        assertThatThrownBy(() -> new FullTextQueryExecutor(ftIndex).search(query, -1)).as(query)
            .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining("regular expression");

      // a well-formed pattern still matches
      final IndexCursor cursor = new FullTextQueryExecutor(ftIndex).search("/alp.a/", -1);
      int found = 0;
      while (cursor.hasNext()) {
        cursor.next();
        found++;
      }
      assertThat(found).isEqualTo(2);
    });
  }

  @Test
  void aMalformedRegexpClauseIsRefusedBySql() {
    createDocuments();

    for (final String function : new String[] { "SEARCH_INDEX('Doc[text]', :q)", "SEARCH_FIELDS(['text'], :q)" })
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE " + function + " = true", Map.of("q", "alpha -/[a/"))) {
          while (rs.hasNext())
            rs.next();
        }
      }).as(function).satisfies(thrown -> assertThat(causes(thrown)).hasAtLeastOneElementOfType(FullTextQueryParseException.class));
  }

  private void createDocuments() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.text STRING");
      database.command("sql", "CREATE INDEX ON Doc (text) FULL_TEXT");
      database.command("sql", "INSERT INTO Doc SET id = 1, text = 'alpha beta'");
      database.command("sql", "INSERT INTO Doc SET id = 2, text = 'alpha gamma'");
    });
  }

  private static List<Throwable> causes(final Throwable thrown) {
    final List<Throwable> causes = new ArrayList<>();
    for (Throwable cause = thrown; cause != null && !causes.contains(cause); cause = cause.getCause())
      causes.add(cause);
    return causes;
  }
}
