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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How many records {@code LOAD CSV} reads ahead of its consumer: as many as asked for, fewer when they are long.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LoadCSVStepBatchSizeTest extends TestHelper {
  @TempDir
  private Path dataDir;

  @Test
  void longRecordsAreHandedOnBeforeTheWholeBatchIsRead() throws IOException {
    // The last record cannot be read: whoever reads it ahead fails before handing on the first one
    final String longRecord = "a".repeat(1_500_000) + "\n";
    final Path file = dataDir.resolve("long-records.csv");
    Files.writeString(file, longRecord.repeat(10) + "\"never closed\n");

    try (final ResultSet rs = pull(file)) {
      for (int i = 0; i < 9; i++)
        assertThat(rs.next().<List<String>>getProperty("row").getFirst()).hasSize(1_500_000);

      assertThatThrownBy(() -> {
        while (rs.hasNext())
          rs.next();
      }).isInstanceOf(ExternalResourceException.class);
    }
  }

  @Test
  void everyLongRecordIsReturned() throws IOException {
    final Path file = dataDir.resolve("all-records.csv");
    Files.writeString(file, ("b".repeat(1_500_000) + "\n").repeat(10));

    int rows = 0;
    try (final ResultSet rs = pull(file)) {
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
    }
    assertThat(rows).isEqualTo(10);
  }

  private ResultSet pull(final Path file) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final String url = file.toAbsolutePath().toUri().toString();
    final LoadCSVClause clause = new LoadCSVClause(new LiteralExpression(url, url), "row", false, ",");
    return new LoadCSVStep(clause, context, new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance())).syncPull(context, 100);
  }
}
