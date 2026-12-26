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
package com.arcadedb.integration.importer.vector;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.integration.importer.ImporterContext;
import com.arcadedb.integration.importer.ImporterSettings;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.CodeUtils;
import com.arcadedb.utility.DateUtils;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Imports Embeddings using LSMVector index instead of HNSW.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TextEmbeddingsImporterLSM {
  public static final String DEFAULT_VECTOR_PROPERTY = "vector";
  public static final String DEFAULT_ID_PROPERTY     = "name";
  /** How many embeddings are inserted per transaction, and the most that are held in memory at once. */
  private static final int   BATCH_SIZE              = 1000;

  private final    InputStream      inputStream;
  private final    ImporterSettings settings;
  private final    ConsoleLogger    logger;
  private          boolean          normalizeVectors  = false;
  private          String           databasePath;
  private          boolean          overwriteDatabase = false;
  private          long             errors            = 0L;
  private          long             warnings          = 0L;
  private          DatabaseFactory  factory;
  private          Database         database;
  private          long             beginTime;
  private          boolean          error             = false;
  private          ImporterContext  context           = new ImporterContext();
  private          String           vectorTypeName;
  private          String           similarityFunctionName;
  private final    String           vectorPropertyName;
  private final    String           idPropertyName;
  private          int              maxConnections    = 32;
  private          int              beamWidth         = 100;
  private volatile long             embeddingsParsed  = 0L;
  private volatile long             verticesCreated   = 0L;

  public TextEmbeddingsImporterLSM(final DatabaseInternal database, final InputStream inputStream,
      final ImporterSettings settings) {
    this.settings = settings;
    this.database = database;
    this.databasePath = database.getDatabasePath();
    this.inputStream = inputStream;
    this.logger = new ConsoleLogger(settings.verboseLevel);

    similarityFunctionName = settings.getValue("distanceFunction", "Cosine");
    similarityFunctionName =
        Character.toUpperCase(similarityFunctionName.charAt(0)) + similarityFunctionName.substring(1).toLowerCase(Locale.ENGLISH);

    vectorTypeName = settings.getValue("vectorType", "Float");
    // USE CAMEL CASE FOR THE VECTOR TYPE
    vectorTypeName = Character.toUpperCase(vectorTypeName.charAt(0)) + vectorTypeName.substring(1).toLowerCase(Locale.ENGLISH);

    // BOTH THROUGH THE ONE ACCESSOR THAT TAKES A DEFAULT AND REFUSES A BLANK NAME: vectorProperty USED TO BE READ ONLY
    // WHEN PRESENT, SO A SNIFFED WORD2VEC/GLOVE IMPORT WITH NO OPTIONS DIED ON A NULL MAP KEY IN THE SCHEMA (ISSUE #10767)
    this.vectorPropertyName = settings.getPropertyNameValue("vectorProperty", DEFAULT_VECTOR_PROPERTY);
    this.idPropertyName = settings.getPropertyNameValue("idProperty", DEFAULT_ID_PROPERTY);

    this.maxConnections = settings.getIntValue("m", 32);
    this.beamWidth = settings.getIntValue("beamWidth", 100);

    if (settings.options.containsKey("normalizeVectors"))
      this.normalizeVectors = Boolean.parseBoolean(settings.getValue("normalizeVectors", null));
  }

  public Database run() throws IOException, ClassNotFoundException, InterruptedException {
    if (!createDatabase())
      return null;

    beginTime = System.currentTimeMillis();

    // THE EMBEDDINGS ARE INSERTED AS THEY ARE READ, ONE BATCH IN MEMORY AT A TIME: THE WHOLE SOURCE USED TO BE PARSED INTO A LIST
    // BEFORE THE FIRST INSERT, SO THE HEAP GREW WITH THE SOURCE (ISSUE #14830)
    long embeddings = 0;
    final TextFloatsEmbedding[] batch = new TextFloatsEmbedding[BATCH_SIZE];
    int batchLength = 0;

    try (final BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream))) {
      final Iterator<TextFloatsEmbedding> source = parse(reader).iterator();

      while (source.hasNext()) {
        final TextFloatsEmbedding embedding = source.next();

        if (embeddings++ == 0) {
          // THE DIMENSIONS OF THE INDEX ARE THOSE OF THE FIRST EMBEDDING
          logger.logLine(2, "- Found embeddings with %,d dimensions", embedding.dimensions());
          createSchema(embedding.dimensions());
          logger.logLine(2, "- Created schema and LSM_VECTOR index");
        }

        batch[batchLength++] = embedding;
        if (batchLength == BATCH_SIZE) {
          insert(batch, batchLength);
          batchLength = 0;

          if ((verticesCreated / BATCH_SIZE) % 10 == 1)
            logger.logLine(2, "- Inserted %,d vertices", verticesCreated);
        }
      }

      if (batchLength > 0)
        insert(batch, batchLength);

      // THE LINES SKIPPED IN FRONT ARE SKIPPED RECORDS, NO MORE OF THEM THAN THE SOURCE HAS LINES
      final long skipEntries = settings.documentsSkipEntries != null ? settings.documentsSkipEntries : 0L;
      if (skipEntries > 0)
        context.skippedRecords.addAndGet(Math.min(skipEntries, embeddingsParsed));
    }

    if (embeddings > 0)
      logger.logLine(2, "- Inserted all %,d vertices with vector index", verticesCreated);

    logger.logLine(1, "***************************************************************************************************");
    logger.logLine(1, "Import of Text Embeddings database completed in %s with %,d errors and %,d warnings.",
        DateUtils.formatElapsed(System.currentTimeMillis() - beginTime), errors, warnings);
    logger.logLine(1, "\nSUMMARY\n");
    logger.logLine(1, "- Embeddings.................................: %,d", embeddings);
    logger.logLine(1, "- Vertices created...........................: %,d", verticesCreated);
    logger.logLine(1, "***************************************************************************************************");
    logger.logLine(1, "");

    if (database != null) {
      logger.logLine(1, "NOTES:");
      logger.logLine(1, "- you can find your new ArcadeDB database in '" + database.getDatabasePath() + "'");
    }

    return database;
  }

  public void printProgress() {
    float progressPerc = 0F;
    if (verticesCreated > 0 && embeddingsParsed > 0)
      progressPerc = verticesCreated * 100F / embeddingsParsed;

    String result = "- %.2f%%".formatted(progressPerc);

    if (embeddingsParsed > 0)
      result += " - %,d embeddings parsed".formatted(embeddingsParsed);
    if (verticesCreated > 0)
      result += " - %,d vertices created".formatted(verticesCreated);

    result += " (elapsed " + DateUtils.formatElapsed(System.currentTimeMillis() - beginTime) + ")";

    logger.logLine(2, result);
  }

  private boolean createDatabase() {
    if (database == null) {
      factory = new DatabaseFactory(databasePath);
      if (factory.exists()) {
        if (!overwriteDatabase) {
          logger.errorLine("Database already exists on path '%s'", databasePath);
          ++errors;
          return false;
        } else {
          database = factory.open();
          logger.errorLine("Found existent database at '%s', dropping it and recreate a new one", databasePath);
          database.drop();
        }
      }

      // CREATE THE DATABASE
      database = factory.create();
    }
    return true;
  }

  public boolean isError() {
    return error;
  }

  public ImporterContext getContext() {
    return context;
  }

  public TextEmbeddingsImporterLSM setContext(final ImporterContext context) {
    this.context = context;
    return this;
  }

  /** Creates what is missing of the vertex type, its two properties and the LSM_VECTOR index of {@code dimensions}. */
  private void createSchema(final int dimensions) {
    // Normalize similarity function name for SQL
    final String normalizedSimilarity = switch (similarityFunctionName) {
      case "Cosine" -> "COSINE";
      case "Euclidean" -> "EUCLIDEAN";
      case "Dot_product", "Dotproduct" -> "DOT_PRODUCT";
      default -> similarityFunctionName.toUpperCase(Locale.ENGLISH);
    };

    // Create vertex type and LSM_VECTOR index
    // Check if type exists first
    if (!database.getSchema().existsType(settings.vertexTypeName))
      database.getSchema().createVertexType(settings.vertexTypeName);

    // Create properties through the schema API: a name is a value there, never SQL text to be parsed
    final var type = database.getSchema().getType(settings.vertexTypeName);
    if (!type.existsProperty(idPropertyName))
      type.createProperty(idPropertyName, Type.STRING);
    if (!type.existsProperty(vectorPropertyName))
      type.createProperty(vectorPropertyName, Type.ARRAY_OF_FLOATS);

    // Create LSM_VECTOR index
    final String indexName = settings.vertexTypeName + "[" + vectorPropertyName + "]";
    try {
      database.getSchema().getIndexByName(indexName);
      // Index already exists
    } catch (final Exception e) {
      // Index doesn't exist, create it. Every name is escaped for the SQL context it lands in - an identifier, or a string
      // literal in the metadata - so a name SQL reserves or cannot parse still works
      database.command("sql", "CREATE INDEX ON " + Identifier.quote(settings.vertexTypeName) + " (" + Identifier.quote(
          vectorPropertyName) + ") LSM_VECTOR " +
          "METADATA {dimensions: " + dimensions + ", similarity: '" + normalizedSimilarity + "', " +
          "maxConnections: " + maxConnections + ", beamWidth: " + beamWidth + ", idPropertyName: '" + Expression.encodeSingle(idPropertyName) + "'}").close();
    }
  }

  /** Inserts the first {@code length} embeddings of {@code batch} in one transaction. */
  private void insert(final TextFloatsEmbedding[] batch, final int length) {
    database.transaction(() -> {
      for (int i = 0; i < length; i++) {
        final TextFloatsEmbedding embedding = batch[i];
        final MutableDocument vertex = database.newVertex(settings.vertexTypeName);
        vertex.set(idPropertyName, embedding.id());
        vertex.set(vectorPropertyName, embedding.vector());
        vertex.save();
      }
    });

    // COUNTED ONCE THE BATCH IS COMMITTED, NOT PER SAVE: transaction() RETRIES THE WHOLE BLOCK ON A CONFLICT, SO A
    // PER-SAVE COUNT WOULD REPORT THE REPLAYED VERTICES TWICE. THE CONTEXT IS WHAT THE IMPORT REPORT CARRIES (#8174)
    verticesCreated += length;
    context.createdVertices.addAndGet(length);
  }

  /**
   * The embeddings of the source, parsed lazily: a line is read and parsed when the caller asks for the next embedding, and
   * nothing is kept of the ones already handed over.
   */
  private Stream<TextFloatsEmbedding> parse(final BufferedReader reader) {
    Stream<String> parser = reader.lines();

    if (settings.parsingLimitEntries > 0)
      parser = parser.limit(settings.parsingLimitEntries);

    // EVERY LINE READ IS A PARSED RECORD, INCLUDING THE ONES SKIPPED BELOW, SO THE REPORT ADDS UP:
    // parsedRecords = createdVertices + skippedRecords (#8174)
    parser = parser.peek(line -> {
      ++embeddingsParsed;
      context.parsed.incrementAndGet();
    });

    // SKIP BEFORE PARSING: A SKIPPED LINE (E.G. THE WORD2VEC "<count> <dimensions>" HEADER) IS NOT AN EMBEDDING
    final long skipEntries = settings.documentsSkipEntries != null ? settings.documentsSkipEntries : 0L;
    if (skipEntries > 0)
      parser = parser.skip(skipEntries);

    // A BLANK LINE, THE EMPTY LAST LINE OF A TEXT FILE FIRST OF ALL, IS NO EMBEDDING: IT IS SKIPPED, AND COUNTED AS SKIPPED SO THE
    // REPORT STILL ADDS UP (issue #12772)
    parser = parser.filter(line -> {
      if (!line.isBlank())
        return true;
      context.skippedRecords.incrementAndGet();
      return false;
    });

    final AtomicInteger vectorSize = new AtomicInteger(301);

    return parser.map(line -> {
      final List<String> tokens = CodeUtils.split(line, ' ', -1, vectorSize.get());

      // THE WORD IS THE FIRST TOKEN WITH CONTENT: A LINE THAT STARTS WITH A SEPARATOR HAS AN EMPTY ONE IN FRONT OF IT. THE LINE
      // IS NOT BLANK, SO THERE IS ONE
      int first = 0;
      while (tokens.get(first).isEmpty())
        ++first;
      final String word = tokens.get(first);

      float[] vector = new float[tokens.size() - 1 - first];
      int dimensions = 0;
      for (int i = first + 1; i < tokens.size(); i++) {
        final String token = tokens.get(i);
        // TWO SEPARATORS IN A ROW LEAVE AN EMPTY TOKEN BETWEEN THEM, WHICH IS NO COMPONENT (issue #12772)
        if (!token.isEmpty())
          vector[dimensions++] = Float.parseFloat(token);
      }
      if (dimensions < vector.length)
        vector = Arrays.copyOf(vector, dimensions);

      vectorSize.set(vector.length);

      if (normalizeVectors)
        // FOR INNER PRODUCT SEARCH NORMALIZE VECTORS
        vector = VectorUtils.normalize(vector);

      return new TextFloatsEmbedding(word, vector);
    });
  }
}
