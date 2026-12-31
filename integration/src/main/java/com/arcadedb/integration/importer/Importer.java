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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.security.LocalSourceAccess;
import com.arcadedb.utility.UrlRedaction;
import com.univocity.parsers.common.TextParsingException;

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class Importer extends AbstractImporter {
  /**
   * The source URL currently being read, recorded BEFORE the read rather than after it succeeds, so a failure while
   * reading can name it. {@link AbstractImporter#source} cannot: it is assigned only once the sniff has succeeded.
   * <p>
   * Plain instance state, reset at the top of {@link #load()}, because an {@code Importer} is single-use and
   * single-threaded - every caller constructs a fresh one and {@code load()} walks its four routes in sequence. That
   * is the same assumption {@link AbstractImporter#source}, {@code parser}, {@code format} and {@code context}
   * already make; concurrent {@code load()} calls on ONE instance would race on all five alike.
   */
  private String loadingUrl;
  /** The sources of this import found empty so far. The same plain state as {@link #loadingUrl}, reset at the top of {@link #load()}. */
  private int    emptySources;

  public Importer(final String[] args) {
    super(args);
  }

  /**
   * Embeds the importer into an already-open {@code database}, which the caller keeps owning (and may keep using)
   * after {@link #load()} returns. Note: a CSV vertex import in default "abort" mode registers its own
   * {@code database.async().onError(...)} handler for the duration of the import and does not restore whatever
   * handler {@code database} had before - there is no getter on {@code DatabaseAsyncExecutor} to read it back (see
   * {@code CSVImporterFormat.loadVertices}). If the caller had a custom handler of their own registered before
   * calling {@link #load()}, it is gone afterward.
   * <p>
   * The database must be an EMBEDDED one (issue #7701): every format writes through {@code DatabaseInternal}, so
   * a client that only reaches its target over the network imports by issuing {@code IMPORT DATABASE '<url>'} as
   * SQL - which is what {@code ImportDatabaseStatement} does with this very constructor, on the server side of the
   * connection. The cast is checked so that handing this a non-embedded database says which of the two it is,
   * rather than raising a {@code ClassCastException} naming a class the caller never mentioned.
   */
  public Importer(final Database database, final String url) {
    super(asEmbedded(database));
    settings.url = url;
  }

  /**
   * The embedded database behind {@code database}, or a refusal naming the supported alternative.
   * <p>
   * {@code null} passes through, as the cast this replaced did: it means "no database yet", and
   * {@code openDatabase()} then opens one from {@code settings.database}.
   */
  private static DatabaseInternal asEmbedded(final Database database) {
    if (database == null || database instanceof DatabaseInternal)
      return (DatabaseInternal) database;
    throw new IllegalArgumentException("The importer loads into an embedded database, and '"
        + database.getClass().getSimpleName() + "' is not one. To import into a database you reach over the "
        + "network, run the SQL statement IMPORT DATABASE '<url>' on it: the server executes it against its own "
        + "embedded instance");
  }

  public static void main(final String[] args) {
    new Importer(args).load();
    System.exit(0);
  }

  /**
   * Overrides {@link com.arcadedb.GlobalConfiguration#SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS} for this import.
   * The server command handler calls this reflectively with the value it already validated the URL against, so the
   * deep fetch inside {@link SourceDiscovery} cannot land on a stricter-or-looser answer than the pre-check that
   * accepted the command (issue #6474, mirroring the restore-side fix in #6381/#6449).
   */
  public Importer setAllowLocalUrls(final boolean allowLocalUrls) {
    settings.allowLocalUrls = allowLocalUrls;
    return this;
  }

  /**
   * Overrides {@link com.arcadedb.GlobalConfiguration#SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS} for this import. The SQL
   * statement calls this reflectively with the value of the configuration its command runs with, which for a command a server
   * runs is the server's own: a database the server opens inherits none of it.
   */
  public Importer setAllowedLocalPaths(final String allowedLocalPaths) {
    settings.allowedLocalPaths = allowedLocalPaths;
    return this;
  }

  public Map<String, Object> load() {
    source = null;
    loadingUrl = null;
    emptySources = 0;

    // BEFORE THE TRY: THIS IS A REFUSAL OF THE SETTINGS, NOT A FAILURE OF A SOURCE, AND NO DATABASE MAY BE CREATED FOR IT.
    // THE FOUR loadFromSource() CALLS BELOW EACH RETURN QUIETLY FOR A SOURCE THAT IS NOT SET, SO WITH NONE SET THE IMPORT
    // ANSWERED OK HAVING READ NOTHING (ISSUE #11311)
    if (namedSources() == 0)
      throw new IllegalArgumentException("Nothing to import: none of url, documents, vertices, edges is set");

    // ALSO BEFORE THE TRY: THE OPTION PARSING BELOW CAN THROW BEFORE openDatabase() RECORDS WHETHER THE CALLER HAD A TRANSACTION
    // OPEN, AND A FAILED IMPORT ROLLS BACK ONLY THE LEVELS ABOVE THE ONES THE CALLER HAD (ISSUE #14234)
    final int callerTransactionDepth = callerTransactionDepth();

    try {
      final int cfgValue = settings.getIntValue("maxValueSampling", 100);
      final AnalyzedSchema analyzedSchema = new AnalyzedSchema(cfgValue);

      openDatabase();

      startImporting();

      // Determine entity type for the main URL: if vertexType or edgeType is explicitly set, route accordingly
      AnalyzedEntity.EntityType urlEntityType = AnalyzedEntity.EntityType.DATABASE;
      if (settings.options.containsKey("vertexType") && settings.vertices == null)
        urlEntityType = AnalyzedEntity.EntityType.VERTEX;
      else if (settings.options.containsKey("edgeType") && settings.edges == null)
        urlEntityType = AnalyzedEntity.EntityType.EDGE;

      loadFromSource(settings.url, urlEntityType, analyzedSchema);
      loadFromSource(settings.documents, AnalyzedEntity.EntityType.DOCUMENT, analyzedSchema);
      loadFromSource(settings.vertices, AnalyzedEntity.EntityType.VERTEX, analyzedSchema);
      loadFromSource(settings.edges, AnalyzedEntity.EntityType.EDGE, analyzedSchema);

      if (settings.probeOnly)
        return null;

      // Each loadFromSource() call above already commits its own transaction when it owns it (see
      // CSVImporterFormat's ownsTransaction / JSONImporterFormat's own nesting), so a transaction still active here
      // for an externally-managed database that genuinely had one active before this import began (see
      // ImporterContext#callerTransactionActiveOnEntry) means a format deliberately left it open because it belongs
      // to the caller - committing it here would undo that on the success path the same way an unconditional commit
      // would on failure.
      if (!context.callerTransactionActiveOnEntry && database.isTransactionActive())
        database.commit();

    } catch (final Exception e) {
      discardTransactionOfFailedImport(e, callerTransactionDepth);
      if (settings.probeOnly)
        throw new IllegalArgumentException(e);
      else
        throw new ImportException(importFailureMessage(e), e);
    } finally {
      stopImporting();
      if (database != null) {
        closeDatabase();
      }
    }

    return context.toMap();
  }

  /**
   * A transaction the import began on a database it did not create and leaves open for {@code load()} to commit once every source
   * is loaded (the lazy creation of a type, the vertices pass) is still on the caller's thread when a LATER source fails: a
   * refused edges file, an edges source that is missing. Each row loop rolls back its own transaction, none of them can roll back
   * one an earlier source left, so the caller kept an active transaction it never began (and could not even drop the database,
   * "Cannot drop the database in transaction"). Only the levels above {@code callerDepth}, the nesting the caller had on entry, are
   * rolled back: a transaction the caller had open is the caller's and stays, while a level the import nested on top of it goes.
   */
  private void discardTransactionOfFailedImport(final Exception failure, final int callerDepth) {
    if (callerDepth < 0 || database == null)
      return;

    try {
      for (int depth = transactionDepth(); depth > callerDepth; ) {
        database.rollback();
        final int after = transactionDepth();
        if (after >= depth)
          break;
        depth = after;
      }
    } catch (final Exception rollbackFailure) {
      failure.addSuppressed(rollbackFailure);
    }
  }

  /**
   * The transaction nesting the caller has on the database it handed to the import, taken before anything in the import can throw;
   * -1 when the import opens or creates the database itself, which it then owns along with every transaction on it.
   */
  private int callerTransactionDepth() {
    if (databaseCreatedDuringImporting || database == null || !database.isOpen())
      return -1;
    return transactionDepth();
  }

  /** The active transaction levels on this thread: 0 without a transaction, otherwise the nesting depth. */
  private int transactionDepth() {
    return database.isTransactionActive() ? database.getNestedTransactions() : 0;
  }

  /**
   * The message an import failure is reported with.
   * <p>
   * It used to be {@code "Error on parsing source '" + source + "'"} and nothing else, which failed the caller twice
   * over: {@code source} is only assigned once the sniff has SUCCEEDED, so anything that goes wrong while reading the
   * source - the case a remote import most often hits - named the source {@code null}; and the cause's own message,
   * the only part that says WHAT went wrong, appeared nowhere in the text a client is shown. A read timeout on a
   * stalled remote source then reached the operator as {@code "Error on parsing source 'null'"}, naming neither the
   * timeout nor the setting that relaxes it (issues #7500, #7346, #7461).
   * <p>
   * The URL is the one being read when the failure happened, which is known from the start, and the cause's message
   * is appended. In production mode the server conceals this whole string before it reaches a client - see
   * {@code ArcadeDBServer.isProductionMode()} - so naming the cause here costs nothing there and everything is still
   * in the server log.
   */
  private String importFailureMessage(final Exception e) {
    final String where = loadingUrl != null ? loadingUrl : source != null ? source.toString() : settings.url;
    return "Error on parsing source '" + UrlRedaction.redact(where) + "': " + UrlRedaction.redact(causeChain(e));
  }

  /**
   * {@code e} and its causes as one line, {@code outermost -> cause -> cause}.
   * <p>
   * The WHOLE chain and not just {@code e.getMessage()}, because the message that says what actually went wrong is
   * rarely the outermost one. A read timeout hit while a FORMAT is consuming the source - after the sniff has
   * already succeeded - arrives here wrapped as {@code ImportException("Error on importing CSV", timeout)}, and
   * reporting only that wrapper threw away the timeout, the wait and the setting name that the fetch layer had gone
   * to the trouble of putting in the cause (issues #7500, #7346, #7461).
   * <p>
   * Stops on a cause already seen, by identity, so a cyclic chain cannot loop.
   */
  private static String causeChain(final Throwable e) {
    final StringBuilder buffer = new StringBuilder(128).append(describe(e));

    final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    visited.add(e);
    for (Throwable current = reportableCause(e); current != null && visited.add(current); current = reportableCause(current))
      buffer.append(" -> ").append(describe(current));

    return buffer.toString();
  }

  /**
   * The cause of {@code e} worth reporting. Only the overflow of a buffer of the parser is left out, because
   * {@link #describeParsingFailure} says what it means: the parser wraps a failure of the input (a read timeout, a truncated
   * stream) in a {@link TextParsingException} too, and there the cause is the only part that tells what went wrong.
   */
  private static Throwable reportableCause(final Throwable e) {
    return isParserLimitExceeded(e) ? null : e.getCause();
  }

  /** The CSV/TSV parser has fixed-size buffers for the characters of a value and for the columns of a row, and fails by overflowing one. */
  private static boolean isParserLimitExceeded(final Throwable e) {
    return e instanceof TextParsingException && e.getCause() instanceof ArrayIndexOutOfBoundsException;
  }

  /** A throwable's message, or its simple class name when it has none - a link in the chain is never blank. */
  private static String describe(final Throwable e) {
    if (e instanceof TextParsingException parsing)
      return describeParsingFailure(parsing);
    return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
  }

  /**
   * What went wrong, the line of the source the parser stopped at and, for a value or a row over a limit of the parser, the setting
   * that raises it.
   */
  private static String describeParsingFailure(final TextParsingException e) {
    final String reason = parsingFailureReason(e);
    final long line = e.getLineIndex() + 1;

    if (!isParserLimitExceeded(e))
      return line > 0 ? reason + " (near line " + line + " of the source)" : reason;

    // THE TWO LIMITS FAIL WITH THE SAME EXCEPTION: ONLY THE WORDING OF THE LIBRARY (UNIVOCITY 2.9.1) TELLS THEM APART, AND
    // CsvValueLongerThanTheLimitTest PINS BOTH
    if (reason.contains("exceeds the maximum number of characters"))
      return reason + " (line " + line + " of the source). A value longer than that is refused: raise the limit with -maxPropertySize "
          + "(WITH maxPropertySize = <characters>)";

    // THE COLUMN THAT DID NOT FIT IS ALREADY COUNTED. WHEN IT IS THE LAST ONE OF ITS ROW, SO IS THE LINE: HENCE "NEAR"
    return "A row has more than " + (e.getColumnIndex() - 1) + " columns (near line " + line
        + " of the source), the most the parser reads: raise the limit with -maxProperties (WITH maxProperties = <columns>)";
  }

  /**
   * The first line of the message of a CSV/TSV parser failure. The rest of it, about 40 lines, is the dump of the parser's settings
   * and the text it had read.
   */
  static String parsingFailureReason(final TextParsingException e) {
    final String message = e.getMessage();
    return message == null ? "the text cannot be parsed" : message.lines().findFirst().orElse("").trim();
  }

  protected void loadFromSource(final String url, AnalyzedEntity.EntityType entityType, final AnalyzedSchema analyzedSchema)
      throws IOException {
    if (url == null)
      // SKIP IT
      return;

    // THE SOURCE BEING READ, RECORDED BEFORE THE READ RATHER THAN AFTER IT SUCCEEDS, SO A FAILURE CAN NAME IT
    loadingUrl = url;

    final SourceDiscovery sourceDiscovery = newSourceDiscovery(url);

    if (settings.probeOnly) {
      // OPENING IT IS THE PROBE
      try (final Source ignored = sourceDiscovery.getSource()) {
        return;
      }
    }

    final SourceSchema sourceSchema;
    try {
      sourceSchema = sourceDiscovery.getSchema(settings, entityType, analyzedSchema, logger);
    } catch (final EmptySourceException e) {
      // WHEN EVERY SOURCE IS EMPTY THE IMPORT CANNOT READ ANYTHING. BESIDE ONE THAT IS NOT IT IS SKIPPED: THE url OF IMPORT DATABASE
      // WAS ONCE MANDATORY, SO SCRIPTS NAME AN EMPTY FILE THERE AND THE REAL ONES IN vertices AND edges (ISSUE #2267)
      if (++emptySources == namedSources())
        throw e;
      context.addWarning(e.getMessage());
      return;
    }

    // REFUSED HERE AND NOT ONLY IN THE FORMAT THAT USED TO ANSWER IT, SO THAT NO ANALYZER CAN TURN A FAILURE INTO A QUIET
    // "NOTHING TO DO" AGAIN: THE IMPORT ANSWERED OK WITH NOTHING READ (ISSUE #11309)
    if (sourceSchema == null)
      throw new ImportException("Unable to determine the schema of the source '" + UrlRedaction.redact(url) + "'");

    if (entityType == AnalyzedEntity.EntityType.DOCUMENT || entityType == AnalyzedEntity.EntityType.DATABASE)
      checkDocumentsCarryTheTypeIdProperty(sourceSchema.getSchema());
    if (entityType == AnalyzedEntity.EntityType.DOCUMENT)
      createDeferredTypeIdProperty();

    sourceSchema.getContentImporter().checkSchema(sourceSchema.getSchema(), entityType, database, context);

    updateDatabaseSchema(sourceSchema.getSchema());

    // THE SOURCE IS OWNED BY THIS SCOPE, NOT BY THE FIELD: AN IMPORT READS UP TO FOUR SOURCES (url, documents, vertices,
    // edges), AND A FIELD THAT EACH PHASE OVERWROTE AND THAT WAS CLOSED ONCE AT THE END LEAKED ALL BUT THE LAST (ISSUE #10772).
    // THE FIELD ONLY POINTS AT THE SOURCE BEING READ, FOR THE PROGRESS REPORT AND FOR THE MESSAGE OF A FAILURE
    try (final Source loading = sourceDiscovery.getSource()) {
      source = loading;
      parser = new Parser(loading, 0);
      parser.reset();

      format = sourceSchema.getContentImporter();

      // ONE ImporterContext SERVES EVERY PHASE OF AN IMPORT, SO THE ROW COUNTER ARRIVES CARRYING WHATEVER THE PREVIOUS
      // PHASE LEFT IN IT. ZEROED HERE, ONCE, RATHER THAN BY EACH FORMAT ON ENTRY TO ITS OWN load(): TWO OF THE ELEVEN
      // FORMATS DID NOT, AND THE TWO THAT TOOK A DECISION OFF THE VALUE - THE -parsingLimitEntries CHECK AND THE COMMIT
      // CADENCE - TRUNCATED OR SKIPPED A WHOLE PHASE WHEN THEY INHERITED A NON-ZERO ONE (ISSUES #7288, #7313). A FORMAT
      // ADDED LATER NOW INHERITS THE RESET INSTEAD OF HAVING TO REMEMBER IT (ISSUE #7342)
      context.beginPhase();

      final long createdBefore = context.getCreatedTotal();

      format.load(sourceSchema, entityType, parser, database, context, settings);

      // A SOURCE WITH NO RECORDS IS A LEGITIMATE ANSWER (A HEADER-ONLY CSV, AN EMPTY ARRAY, A ROOT-ONLY XML DOCUMENT), SO IT
      // IS NOT REFUSED, BUT IT IS SAID: THE FORMAT THE SOURCE WAS READ AS IS WHAT TELLS AN EMPTY SOURCE FROM A MISREAD ONE
      // (ISSUE #11311)
      if (context.getCreatedTotal() == createdBefore)
        context.addWarning(
            "No record was created from the source '" + UrlRedaction.redact(url) + "', read as " + format.getFormat());
    }
  }

  /**
   * Refuses a {@code typeIdProperty} the documents of a pure documents import would not carry: one their header has no column for,
   * or one {@code documentPropertiesInclude} leaves out. The vertices route refuses it in {@code loadVertices()}; the documents route
   * created the property and its unique index anyway and imported every document without a key, answering OK (issue #14273).
   * <p>
   * Checked here, after the analysis and before {@link #updateDatabaseSchema}, so a refused import creates no type, property or
   * index on the url route, and no property or index on the documents route (see {@link #typeIdPropertyDeferredOn}). Against the
   * columns the header declares, not the properties the analysis derived: a header-only source derives none, and a sample of short
   * rows only some. Only formats that record a header (CSV) are checked; with vertices or edges in the same import the
   * {@code typeIdProperty} is theirs.
   */
  private void checkDocumentsCarryTheTypeIdProperty(final AnalyzedSchema schema) {
    if (settings.typeIdProperty == null || settings.vertices != null || settings.edges != null)
      return;

    final List<String> headerNames = schema.getHeaderNames(settings.documentTypeName);
    if (headerNames == null)
      return;

    if (!headerNames.contains(settings.typeIdProperty))
      throw new IllegalArgumentException(
          "Property Id '" + settings.documentTypeName + "." + settings.typeIdProperty + "' is null: the source header has no such column "
              + headerNames + ". Importing is aborted");

    // THE SAME RESOLUTION THE FORMATS APPLY TO THE SETTING (TRIMMED NAMES, BLANK OR * KEEPS ALL), SO THE CHECK CANNOT DISAGREE WITH THEM
    final Set<String> included = ImporterSettings.includedProperties(settings.documentPropertiesInclude);
    if (included != null && !included.contains(settings.typeIdProperty))
      throw new IllegalArgumentException(
          "Property Id '" + settings.documentTypeName + "." + settings.typeIdProperty + "' is not in documentPropertiesInclude '"
              + settings.documentPropertiesInclude + "'. Importing is aborted");
  }

  /** How many of the four sources of an import are set. */
  private int namedSources() {
    return (settings.url != null ? 1 : 0) + (settings.documents != null ? 1 : 0) + (settings.vertices != null ? 1 : 0)
        + (settings.edges != null ? 1 : 0);
  }

  /**
   * The discovery of the source at {@code url}, for one phase of the import. Every source it hands out is owned by the scope that
   * asked for it, which closes it.
   */
  protected SourceDiscovery newSourceDiscovery(final String url) {
    return new SourceDiscovery(url, settings.allowLocalUrls)
        // SO A REMOTE FETCH IS BOUNDED BY THE TIMEOUT THE OPERATOR CONFIGURED, WHICH LIVES IN THIS OVERLAY AND NOT
        // IN THE GlobalConfiguration ENUM (PR #7755 REVIEW)
        .setConfiguration(database != null ? database.getConfiguration() : null)
        // THE USER THE IMPORT RUNS AS, BOUND TO THIS THREAD: IT DECIDES WHICH LOCAL FILES THE SOURCES MAY BE
        .setLocalAccess(settings.allowedLocalPaths, LocalSourceAccess.currentUser(database));
  }

  protected void closeDatabase() {
    if (!databaseCreatedDuringImporting)
      return;

    if (database != null) {
      if (database.isTransactionActive())
        database.commit();
      database.close();
    }
  }
}
