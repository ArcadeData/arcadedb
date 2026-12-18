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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A COLUMNAR index on the backing type of a materialized view answers FACETS over the view, and keeps answering them right as the
 * view is rewritten: by a full refresh (rows rewritten in place, the surplus deleted), by the per-record incremental maintenance
 * (rows created, rewritten and deleted from the source's commits) and by the grouped incremental maintenance (one row per group,
 * its aggregate rewritten). Each step compares three counts of the same facet: what the step should have produced, written out by
 * hand so a view that silently stopped refreshing cannot pass; the GROUP BY of the view's records; and the facet the projection
 * answers, which must come from the index rather than from a fallback scan.
 */
class MaterializedViewColumnarFacetsTest extends TestHelper {

  @Test
  void aFullRefreshKeepsTheColumnarFacetsInStepWithTheView() {
    createSource();
    insert(1, "nike", 10);
    insert(2, "nike", 20);
    insert(3, "adidas", 30);
    database.transaction(() -> database.getSchema().buildMaterializedView()
        .withName("ProductView")
        .withQuery("SELECT id, brand, price FROM Product")
        .withRefreshMode(MaterializedViewRefreshMode.MANUAL)
        .create());
    createColumnarIndex("ProductView", "brand");

    assertFacets("ProductView", "brand", Map.of("nike", 2L, "adidas", 1L));

    // a row changes its value, a new value appears, the view grows past what it had
    database.transaction(() -> database.command("sql", "UPDATE Product SET brand = 'puma' WHERE id = 2").close());
    insert(4, "puma", 40);
    insert(5, "reebok", 50);
    assertFacets("ProductView", "brand", Map.of("nike", 2L, "adidas", 1L)); // MANUAL: nothing moves before the refresh
    refresh("ProductView");
    assertFacets("ProductView", "brand", Map.of("nike", 1L, "adidas", 1L, "puma", 2L, "reebok", 1L));

    // the view shrinks: the surplus rows are deleted, a value disappears from the facet
    database.transaction(() -> database.command("sql", "DELETE FROM Product WHERE brand IN ['adidas', 'reebok']").close());
    refresh("ProductView");
    assertFacets("ProductView", "brand", Map.of("nike", 1L, "puma", 2L));

    // a refresh that reproduces the same rows changes nothing
    refresh("ProductView");
    assertFacets("ProductView", "brand", Map.of("nike", 1L, "puma", 2L));
  }

  @Test
  void thePerRecordIncrementalViewKeepsTheColumnarFacetsInStepWithItsSource() {
    createSource();
    insert(1, "nike", 10);
    insert(2, "adidas", 20);
    database.transaction(() -> database.getSchema().buildMaterializedView()
        .withName("IncrementalView")
        .withQuery("SELECT id, brand FROM Product WHERE price < 100")
        .withRefreshMode(MaterializedViewRefreshMode.INCREMENTAL)
        .create());
    createColumnarIndex("IncrementalView", "brand");

    assertFacets("IncrementalView", "brand", Map.of("nike", 1L, "adidas", 1L));

    insert(3, "nike", 30);
    insert(4, "puma", 500); // filtered out by the view's WHERE
    assertFacets("IncrementalView", "brand", Map.of("nike", 2L, "adidas", 1L));

    database.transaction(() -> database.command("sql", "UPDATE Product SET brand = 'puma' WHERE id = 1").close());
    assertFacets("IncrementalView", "brand", Map.of("nike", 1L, "adidas", 1L, "puma", 1L));

    // a source row leaves the view through its WHERE, another through a delete
    database.transaction(() -> database.command("sql", "UPDATE Product SET price = 1000 WHERE id = 3").close());
    database.transaction(() -> database.command("sql", "DELETE FROM Product WHERE id = 2").close());
    assertFacets("IncrementalView", "brand", Map.of("puma", 1L));
  }

  @Test
  void theGroupedIncrementalViewKeepsTheColumnarFacetsInStepWithItsSource() {
    createSource();
    insert(1, "nike", 10);
    insert(2, "nike", 20);
    insert(3, "adidas", 30);
    database.transaction(() -> database.getSchema().buildMaterializedView()
        .withName("BrandTotals")
        .withQuery("SELECT brand, count(*) AS products FROM Product GROUP BY brand")
        .withRefreshMode(MaterializedViewRefreshMode.INCREMENTAL)
        .create());
    createColumnarIndex("BrandTotals", "products");

    assertFacets("BrandTotals", "products", Map.of(2L, 1L, 1L, 1L));

    // a group grows, a new group appears
    insert(4, "adidas", 40);
    insert(5, "adidas", 50);
    insert(6, "puma", 60);
    assertFacets("BrandTotals", "products", Map.of(2L, 1L, 3L, 1L, 1L, 1L));

    // a group empties and its row goes away
    database.transaction(() -> database.command("sql", "DELETE FROM Product WHERE brand = 'puma'").close());
    assertFacets("BrandTotals", "products", Map.of(2L, 1L, 3L, 1L));
  }

  private void createSource() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("Product");
      type.createProperty("id", Type.INTEGER);
      type.createProperty("brand", Type.STRING);
      type.createProperty("price", Type.INTEGER);
    });
  }

  private void insert(final int id, final String brand, final int price) {
    database.transaction(() -> database.newDocument("Product").set("id", id).set("brand", brand).set("price", price).save());
  }

  private void createColumnarIndex(final String view, final String property) {
    final Type type = "products".equals(property) ? Type.LONG : Type.STRING;
    database.command("sql", "CREATE PROPERTY `" + view + "`.`" + property + "` " + type.name()).close();
    database.command("sql", "CREATE INDEX ON `" + view + "` (`" + property + "`) COLUMNAR").close();
    assertThat(database.getSchema().getType(view).getIndexesByProperties(property))
        .as("the COLUMNAR index must be on the view's backing type")
        .anyMatch(index -> index.getType() == Schema.INDEX_TYPE.COLUMNAR);
  }

  private void refresh(final String view) {
    database.getSchema().getMaterializedView(view).refresh();
  }

  /**
   * The expected counts against the view's records, then the projection against the records, then a FACETS query against the
   * records, answered from the index.
   */
  private void assertFacets(final String view, final String property, final Map<Object, Long> expected) {
    final Map<Object, Long> groupBy = new HashMap<>(FacetOracle.expectedCounts(database, view, property, null));
    groupBy.remove(FacetOracle.MISSING);
    assertThat(groupBy).as("the records of view " + view + " (GROUP BY " + property + ")").isEqualTo(expected);

    FacetOracle.assertEquivalent(database, view, property, null);

    final FacetResults facets;
    try (final ResultSet rs = database.query("sql", "SELECT FROM `" + view + "` FACETS f: `" + property + "` TERMS TOP 100")) {
      facets = rs.getFacets();
    }
    assertThat(facets).as("FACETS over view " + view).isNotNull();
    final FacetResult result = facets.get("f");
    assertThat(result.source()).as("facet " + property + " of view " + view + " (" + result.reason() + ")").isEqualTo("index");
    final Map<Object, Long> answered = new HashMap<>();
    for (final FacetBucket bucket : result.buckets())
      if (!bucket.isMissing())
        answered.put(bucket.value() instanceof Number number ? (Object) number.longValue() : bucket.value(), bucket.count());
    assertThat(answered).as("FACETS " + property + " of view " + view).isEqualTo(expected);
  }
}
