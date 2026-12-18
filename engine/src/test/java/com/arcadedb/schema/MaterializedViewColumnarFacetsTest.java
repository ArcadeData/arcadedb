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

import com.arcadedb.TestHelper;
import com.arcadedb.index.columnar.FacetOracle;
import com.arcadedb.query.facet.FacetBucket;
import com.arcadedb.query.facet.FacetResult;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A COLUMNAR index on the backing type of a materialized view answers FACETS over the view, and keeps answering them right as the
 * view is rewritten: by a full refresh (rows rewritten in place, the surplus deleted), by the per-record incremental maintenance
 * (rows created, rewritten and deleted from the source's commits) and by the grouped incremental maintenance (one row per group,
 * its aggregate rewritten). Everything the test does goes through SQL, as a user would write it. Each step compares the counts the
 * step should have produced, written out by hand so a view that silently stopped refreshing cannot pass, with the GROUP BY of the
 * view's rows and with the FACETS answer, which must come from the index rather than from a fallback scan.
 */
class MaterializedViewColumnarFacetsTest extends TestHelper {

  @Test
  void aFullRefreshKeepsTheColumnarFacetsInStepWithTheView() {
    createSource();
    sql("INSERT INTO Product SET id = 1, brand = 'nike', price = 10");
    sql("INSERT INTO Product SET id = 2, brand = 'nike', price = 20");
    sql("INSERT INTO Product SET id = 3, brand = 'adidas', price = 30");
    sql("CREATE MATERIALIZED VIEW ProductView AS SELECT id, brand, price FROM Product REFRESH MANUAL");
    createColumnarIndex("ProductView", "brand", "STRING");

    assertFacets("ProductView", "brand", Map.of("nike", 2L, "adidas", 1L));

    // a row changes its value, a new value appears, the view grows past what it had
    sql("UPDATE Product SET brand = 'puma' WHERE id = 2");
    sql("INSERT INTO Product SET id = 4, brand = 'puma', price = 40");
    sql("INSERT INTO Product SET id = 5, brand = 'reebok', price = 50");
    assertFacets("ProductView", "brand", Map.of("nike", 2L, "adidas", 1L)); // MANUAL: nothing moves before the refresh
    sql("REFRESH MATERIALIZED VIEW ProductView");
    assertFacets("ProductView", "brand", Map.of("nike", 1L, "adidas", 1L, "puma", 2L, "reebok", 1L));

    // the view shrinks: the surplus rows are deleted, a value disappears from the facet
    sql("DELETE FROM Product WHERE brand IN ['adidas', 'reebok']");
    sql("REFRESH MATERIALIZED VIEW ProductView");
    assertFacets("ProductView", "brand", Map.of("nike", 1L, "puma", 2L));

    // a refresh that reproduces the same rows changes nothing
    sql("REFRESH MATERIALIZED VIEW ProductView");
    assertFacets("ProductView", "brand", Map.of("nike", 1L, "puma", 2L));
  }

  @Test
  void thePerRecordIncrementalViewKeepsTheColumnarFacetsInStepWithItsSource() {
    createSource();
    sql("INSERT INTO Product SET id = 1, brand = 'nike', price = 10");
    sql("INSERT INTO Product SET id = 2, brand = 'adidas', price = 20");
    sql("CREATE MATERIALIZED VIEW IncrementalView AS SELECT id, brand FROM Product WHERE price < 100 REFRESH INCREMENTAL");
    createColumnarIndex("IncrementalView", "brand", "STRING");

    assertFacets("IncrementalView", "brand", Map.of("nike", 1L, "adidas", 1L));

    sql("INSERT INTO Product SET id = 3, brand = 'nike', price = 30");
    sql("INSERT INTO Product SET id = 4, brand = 'puma', price = 500"); // filtered out by the view's WHERE
    assertFacets("IncrementalView", "brand", Map.of("nike", 2L, "adidas", 1L));

    sql("UPDATE Product SET brand = 'puma' WHERE id = 1");
    assertFacets("IncrementalView", "brand", Map.of("nike", 1L, "adidas", 1L, "puma", 1L));

    // a source row leaves the view through its WHERE, another through a delete
    sql("UPDATE Product SET price = 1000 WHERE id = 3");
    sql("DELETE FROM Product WHERE id = 2");
    assertFacets("IncrementalView", "brand", Map.of("puma", 1L));
  }

  @Test
  void theGroupedIncrementalViewKeepsTheColumnarFacetsInStepWithItsSource() {
    createSource();
    sql("INSERT INTO Product SET id = 1, brand = 'nike', price = 10");
    sql("INSERT INTO Product SET id = 2, brand = 'nike', price = 20");
    sql("INSERT INTO Product SET id = 3, brand = 'adidas', price = 30");
    sql("CREATE MATERIALIZED VIEW BrandTotals AS SELECT brand, count(*) AS products FROM Product GROUP BY brand REFRESH INCREMENTAL");
    createColumnarIndex("BrandTotals", "products", "LONG");

    assertFacets("BrandTotals", "products", Map.of(2L, 1L, 1L, 1L));

    // a group grows, a new group appears
    sql("INSERT INTO Product SET id = 4, brand = 'adidas', price = 40");
    sql("INSERT INTO Product SET id = 5, brand = 'adidas', price = 50");
    sql("INSERT INTO Product SET id = 6, brand = 'puma', price = 60");
    assertFacets("BrandTotals", "products", Map.of(2L, 1L, 3L, 1L, 1L, 1L));

    // a group empties and its row goes away
    sql("DELETE FROM Product WHERE brand = 'puma'");
    assertFacets("BrandTotals", "products", Map.of(2L, 1L, 3L, 1L));
  }

  private void sql(final String command) {
    database.transaction(() -> database.command("sql", command).close());
  }

  private void createSource() {
    sql("CREATE DOCUMENT TYPE Product");
    sql("CREATE PROPERTY Product.id INTEGER");
    sql("CREATE PROPERTY Product.brand STRING");
    sql("CREATE PROPERTY Product.price INTEGER");
  }

  private void createColumnarIndex(final String view, final String property, final String type) {
    sql("CREATE PROPERTY `" + view + "`.`" + property + "` " + type);
    sql("CREATE INDEX ON `" + view + "` (`" + property + "`) COLUMNAR");
    try (final ResultSet rs = database.query("sql", "SELECT indexType FROM schema:indexes WHERE typeName = ?", view)) {
      assertThat(rs.stream().map(row -> String.valueOf(row.<Object>getProperty("indexType"))))
          .as("the COLUMNAR index must be on the view's backing type")
          .contains("COLUMNAR");
    }
  }

  /**
   * The expected counts against the GROUP BY of the view's rows, then against the FACETS answer. The projection is let catch up
   * first, so the facet is read from it: a facet over a projection still applying a commit is exact too, but through records it
   * reads directly ({@code meta.patched}), which would not prove that the projection itself followed the view.
   */
  private void assertFacets(final String view, final String property, final Map<Object, Long> expected) {
    final Map<Object, Long> groupBy = new HashMap<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT `" + property + "` AS v, count(*) AS c FROM `" + view + "` GROUP BY `" + property + "`")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        groupBy.put(key(row.getProperty("v")), row.<Number>getProperty("c").longValue());
      }
    }
    assertThat(groupBy).as("the rows of view " + view + " (GROUP BY " + property + ")").isEqualTo(expected);

    FacetOracle.awaitCaughtUp(database);
    final FacetResults facets;
    try (final ResultSet rs = database.query("sql", "SELECT FROM `" + view + "` FACETS f: `" + property + "` TERMS TOP 100")) {
      facets = rs.getFacets();
    }
    assertThat(facets).as("FACETS over view " + view).isNotNull();
    assertThat(facets.exact()).isTrue();
    assertThat(facets.patched()).as("the projection had caught up: no record read to patch it").isZero();
    final FacetResult result = facets.get("f");
    assertThat(result.source()).as("facet " + property + " of view " + view + " (" + result.reason() + ")").isEqualTo("index");
    final Map<Object, Long> answered = new HashMap<>();
    for (final FacetBucket bucket : result.buckets())
      if (!bucket.isMissing())
        answered.put(key(bucket.value()), bucket.count());
    assertThat(answered).as("FACETS " + property + " of view " + view).isEqualTo(expected);
  }

  private static Object key(final Object value) {
    return value instanceof Number number ? (Object) number.longValue() : value;
  }
}
