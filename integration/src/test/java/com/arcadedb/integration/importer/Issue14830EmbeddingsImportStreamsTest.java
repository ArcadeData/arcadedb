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
package com.arcadedb.integration.importer;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.integration.importer.vector.TextEmbeddingsImporterLSM;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14830: the text embeddings importer (Word2Vec, GloVe, FastText) parsed its whole source into a list before it
 * inserted the first vertex, so the heap it needed grew with the source.
 * <p>
 * The source here is a stream that produces its lines on demand and looks at the database when it is asked for more than it
 * has: an importer that reads everything first reaches that point with nothing inserted, one that inserts as it reads has
 * committed most of the source by then.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14830EmbeddingsImportStreamsTest extends TestHelper {
  private static final int ROWS = 3_500;

  @Test
  void embeddingsAreInsertedWhileTheSourceIsRead() throws Exception {
    final GeneratedEmbeddings source = new GeneratedEmbeddings(ROWS);
    final ImporterContext context = new ImporterContext();

    new TextEmbeddingsImporterLSM((DatabaseInternal) database, source, settings()).setContext(context).run();

    assertThat(source.insertedAtEndOfSource)
        .as("vertices already committed when the importer reads the end of the source: none when the source is buffered whole")
        .isGreaterThanOrEqualTo(2_000);

    assertThat(database.countType("Word", true)).isEqualTo(ROWS);
    assertThat(database.getSchema().getIndexByName("Word[vector]").countEntries()).isEqualTo(ROWS);
    // THE HEADER IS A PARSED LINE AND A SKIPPED RECORD: PARSED = CREATED + SKIPPED
    assertThat(context.parsed.get()).isEqualTo(ROWS + 1L);
    assertThat(context.createdVertices.get()).isEqualTo(ROWS);
    assertThat(context.skippedRecords.get()).isEqualTo(1L);
    assertThat(database.query("sql", "select from Word where name = 'w0'").next().<float[]>getProperty("vector")).containsExactly(0F,
        1F, 2F, 3F);
    assertThat(database.query("sql", "select from Word where name = 'w" + (ROWS - 1) + "'").next().<float[]>getProperty("vector"))
        .containsExactly(ROWS - 1F, ROWS, ROWS + 1F, ROWS + 2F);
  }

  @Test
  void theLimitStillCapsTheImportAcrossBatches() throws Exception {
    final GeneratedEmbeddings source = new GeneratedEmbeddings(ROWS);
    final ImporterSettings settings = settings();
    // THE HEADER COUNTS AS AN ENTRY: 2,500 EMBEDDINGS, TWO FULL BATCHES AND HALF OF A THIRD
    settings.parsingLimitEntries = 2_501;
    final ImporterContext context = new ImporterContext();

    new TextEmbeddingsImporterLSM((DatabaseInternal) database, source, settings).setContext(context).run();

    assertThat(database.countType("Word", true)).isEqualTo(2_500);
    assertThat(context.parsed.get()).isEqualTo(2_501L);
    assertThat(context.createdVertices.get()).isEqualTo(2_500L);
    assertThat(context.skippedRecords.get()).isEqualTo(1L);
  }

  @Test
  void aSourceWithNoEmbeddingCreatesNothing() throws Exception {
    final ImporterContext context = new ImporterContext();

    new TextEmbeddingsImporterLSM((DatabaseInternal) database, new GeneratedEmbeddings(0), settings()).setContext(context).run();

    assertThat(database.getSchema().existsType("Word")).isFalse();
    assertThat(context.createdVertices.get()).isZero();
    assertThat(context.skippedRecords.get()).isEqualTo(1L);
  }

  @Override
  protected String getDatabasePath() {
    return "target/databases/test-import-14830-embeddings";
  }

  private static ImporterSettings settings() {
    final ImporterSettings settings = new ImporterSettings();
    settings.vertexTypeName = "Word";
    settings.verboseLevel = 0;
    // THE WORD2VEC "<count> <dimensions>" HEADER
    settings.documentsSkipEntries = 1L;
    return settings;
  }

  /** A Word2Vec text source of {@code rows} embeddings of 4 dimensions, produced one line at a time. */
  private class GeneratedEmbeddings extends InputStream {
    private final int    rows;
    private       int    nextRow  = -1;
    private       byte[] line     = null;
    private       int    position = 0;
    long                 insertedAtEndOfSource = -1;

    GeneratedEmbeddings(final int rows) {
      this.rows = rows;
    }

    @Override
    public int read() {
      if (line == null || position >= line.length) {
        if (nextRow >= rows) {
          if (insertedAtEndOfSource < 0)
            insertedAtEndOfSource = database.getSchema().existsType("Word") ? database.countType("Word", true) : 0;
          return -1;
        }
        final int row = nextRow++;
        final String text = row < 0 ? rows + " 4\n" : "w" + row + " " + row + " " + (row + 1) + " " + (row + 2) + " " + (row + 3) + "\n";
        line = text.getBytes(StandardCharsets.UTF_8);
        position = 0;
      }
      return line[position++] & 0xFF;
    }
  }
}
