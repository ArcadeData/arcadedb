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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A bucket page size has an upper limit ({@link LocalBucket#MAXIMUM_PAGE_SIZE}), checked wherever the size is chosen.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class BucketPageSizeLimitTest extends TestHelper {
  private static final int MAXIMUM = 1024 * 1024;

  @Test
  void statementsRefuseAPageSizeAboveTheMaximum() {
    database.command("sql", "CREATE DOCUMENT TYPE Source").close();

    for (final int tooLarge : new int[] { MAXIMUM + 1, 134_217_727, Integer.MAX_VALUE }) {
      for (final String statement : new String[] { "CREATE DOCUMENT TYPE Large PAGESIZE ", "CREATE VERTEX TYPE Large PAGESIZE ",
          "CREATE EDGE TYPE Large PAGESIZE ", "CREATE DOCUMENT TYPE Large BUCKETS 3 PAGESIZE ",
          "CREATE MATERIALIZED VIEW Large AS SELECT FROM Source PAGESIZE " })
        assertThatThrownBy(() -> database.command("sql", statement + tooLarge).close()).as(statement + tooLarge)
            .hasMessageContaining("Large_0").hasMessageContaining("the maximum is " + MAXIMUM);

      assertThatThrownBy(() -> ((LocalSchema) database.getSchema()).createBucket("Loose", tooLarge))
          .isInstanceOf(SchemaException.class).hasMessageContaining("the maximum is " + MAXIMUM);
    }

    assertThat(database.getSchema().existsType("Large")).isFalse();
    assertThat(database.getSchema().existsBucket("Large_0")).isFalse();
    assertThat(database.getSchema().existsBucket("Loose")).isFalse();
  }

  @Test
  void settingsRefuseAPageSizeAboveTheMaximum() {
    for (final GlobalConfiguration setting : new GlobalConfiguration[] { GlobalConfiguration.BUCKET_DEFAULT_PAGE_SIZE,
        GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_DEFAULT_PAGE_SIZE, GlobalConfiguration.INDEX_DEFAULT_PAGE_SIZE }) {
      assertThat(setting.getMaximum()).isEqualTo(MAXIMUM);
      assertThat(setting.getDescription()).contains("Maximum is " + MAXIMUM + " bytes");

      final Object before = database.getConfiguration().getValue(setting);
      assertThatThrownBy(() -> database.command("sql", "ALTER DATABASE `" + setting.getKey() + "` " + (MAXIMUM + 1)).close())
          .hasMessageContaining("Maximum is " + MAXIMUM);
      assertThat((Object) database.getConfiguration().getValue(setting)).isEqualTo(before);
    }
  }

  @Test
  void theMaximumPageSizeIsAccepted() {
    database.command("sql", "CREATE DOCUMENT TYPE Largest BUCKETS 1 PAGESIZE " + MAXIMUM).close();
    assertThat(((LocalBucket) database.getSchema().getBucketByName("Largest_0")).getPageSize()).isEqualTo(MAXIMUM);

    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> rids.add(database.newDocument("Largest").set("n", 1).save().getIdentity()));
    assertThat(database.lookupByRID(rids.getFirst(), true).asDocument().getInteger("n")).isEqualTo(1);
  }
}
