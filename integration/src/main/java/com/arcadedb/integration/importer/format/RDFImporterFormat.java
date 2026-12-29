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
package com.arcadedb.integration.importer.format;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.integration.importer.AnalyzedEntity;
import com.arcadedb.integration.importer.AnalyzedProperty;
import com.arcadedb.integration.importer.AnalyzedSchema;
import com.arcadedb.integration.importer.ImportException;
import com.arcadedb.integration.importer.ImporterContext;
import com.arcadedb.integration.importer.ImporterSettings;
import com.arcadedb.integration.importer.ImporterTransactions;
import com.arcadedb.integration.importer.Parser;
import com.arcadedb.integration.importer.SourceSchema;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.univocity.parsers.csv.CsvParserSettings;

import java.io.IOException;
import java.io.Reader;
import java.util.Iterator;
import java.util.logging.Level;

public class RDFImporterFormat extends CSVImporterFormat {
  /**
   * The one property {@link #load} puts on the edges it creates: the statement's predicate. Named here because
   * {@link #analyze} declares it and the loop below writes it, and the two must agree.
   */
  private static final String LABEL_PROPERTY = "label";

  /**
   * The properties of the vertex of a literal object that a user reads (issue #12049): its lexical form with the escapes
   * decoded and no quotes, its language tag and its datatype IRI (left out for a plain literal). The key property holds the
   * literal's canonical N-Triples form instead, which keeps a literal from ever being the vertex of the IRI it spells.
   */
  public static final String LITERAL_VALUE_PROPERTY    = "value";
  public static final String LITERAL_LANGUAGE_PROPERTY = "lang";
  public static final String LITERAL_DATATYPE_PROPERTY = "datatype";

  /**
   * The key property an RDF source resolves its subject and object IRIs against when the caller named none. A
   * DEFAULT, not an invariant: nothing on this path requires the literal {@code "id"} - whatever name is in force is
   * used consistently for the vertex property, its index and the lookup of every term by it - so an explicit
   * {@code -typeIdProperty} / {@code WITH typeIdProperty = ...} wins over it (issue #7891).
   */
  public static final String DEFAULT_TYPE_ID_PROPERTY = "id";

  /**
   * The key property this format resolves its IRIs against, or null when the format was built without one, in which
   * case {@code settings.typeIdProperty} and then {@link #DEFAULT_TYPE_ID_PROPERTY} apply. Carried here rather than
   * written back into {@code settings}, for the same reason the delimiter is: one {@code ImporterSettings} is shared
   * by the documents, vertices and edges files of a single import, so a name settled for an RDF entity stood in for
   * the next entity's - and drove the property and unique-index auto-creation in {@code AbstractImporter} and
   * {@code CSVImporterFormat} for entities that were never RDF (issues #7891, #6946).
   */
  private final String typeIdProperty;

  /**
   * No delimiter and no key property, so the inherited {@code createCSVParser}/{@code analyze} fall back to the
   * generic {@code delimiter} option and then to a comma, and {@link #load} falls back to
   * {@code settings.typeIdProperty} and then to {@link #DEFAULT_TYPE_ID_PROPERTY}.
   * <p>
   * Nothing in production builds the format this way: {@link com.arcadedb.integration.importer.SourceDiscovery}
   * is the only place one is constructed, and it always hands over the separator it took from between the first
   * statement's terms through {@link #RDFImporterFormat(String, String)}. This form exists for a caller that drives
   * {@code load()} directly with settings already carrying the delimiter - the format's own tests - and for parity
   * with {@link CSVImporterFormat}'s own pair. A production caller reaching for it is a caller that has a detected
   * separator to pass and is dropping it (issue #7315).
   */
  public RDFImporterFormat() {
    this(null, null);
  }

  /**
   * @param delimiter the delimiter this source is parsed with - the user's own when they set one, else the character
   *                  content sniffing found repeating between the {@code <...>} terms, which is the very thing that
   *                  identified the source as RDF. It is carried on the format rather than written into
   *                  {@code settings.options}, which one import shares across its entities (issue #6946), and dropping
   *                  it made the canonical space-delimited N-Triples form unimportable: the inherited fallback is a
   *                  comma, so the whole line arrived as a single column (issue #7315).
   */
  public RDFImporterFormat(final String delimiter) {
    this(delimiter, null);
  }

  /**
   * @param delimiter      see {@link #RDFImporterFormat(String)}.
   * @param typeIdProperty the vertex property the subject and object IRIs are keyed by - the user's own when they set
   *                       one, else {@link #DEFAULT_TYPE_ID_PROPERTY}. Null leaves the choice to {@code settings}
   *                       (issue #7891).
   */
  public RDFImporterFormat(final String delimiter, final String typeIdProperty) {
    super(delimiter);
    this.typeIdProperty = typeIdProperty;
  }

  /**
   * The key property in force for this call: the one this format was built with, else the caller's
   * {@code -typeIdProperty}, else {@link #DEFAULT_TYPE_ID_PROPERTY}. The same shape as
   * {@code CSVImporterFormat.delimiterFor}, and for the same reason.
   */
  private String typeIdPropertyFor(final ImporterSettings settings) {
    if (typeIdProperty != null)
      return typeIdProperty;
    return settings.typeIdProperty != null ? settings.typeIdProperty : DEFAULT_TYPE_ID_PROPERTY;
  }

  @Override
  public void load(final SourceSchema sourceSchema, final AnalyzedEntity.EntityType entityType, final Parser parser, final DatabaseInternal database,
      final ImporterContext context, final ImporterSettings settings) throws ImportException {
    // EACH LINE IS READ AS ONE N-TRIPLES STATEMENT, NOT AS DELIMITED TEXT: A CSV PARSER DROPPED THE EMPTY LITERAL "" (THE
    // TERMINATOR '.' BECAME THE OBJECT), STRIPPED THE QUOTES OF A PLAIN LITERAL ONLY (SO "http://a/o" WAS THE SAME VERTEX AS
    // <http://a/o>) AND DECODED NO ESCAPE (ISSUE #12049)
    // maxPropertySize BOUNDS A TERM AS IT BOUNDED A CELL OF THE DELIMITED-TEXT READING, WITH THE SAME DEFAULT (4,096)
    final NTriplesStatement statement = new NTriplesStatement(termSeparator(settings),
        settings.getIntValue("maxPropertySize", new CsvParserSettings().getMaxCharsPerColumn()));
    final String[] terms = new String[3];

    // THE VERTEX PROPERTY THE IRIs ARE KEYED BY, READ ONCE AND KEPT LOCAL. IT USED TO BE settings.typeIdProperty,
    // WHICH CONTENT SNIFFING HAD OVERWRITTEN WITH "id" THE MOMENT IT RECOGNISED N-TRIPLES - SO AN EXPLICIT
    // -typeIdProperty / WITH typeIdProperty = ... WAS SILENTLY DISCARDED, AND THE OVERWRITE OUTLIVED THE RDF SOURCE
    // IT WAS DECIDED FOR (ISSUE #7891).
    final String typeIdProperty = typeIdPropertyFor(settings);

    // THE OPTION THAT GOVERNS THIS ROUTE, NOT ALWAYS -edgesSkipEntries. AN RDF SOURCE REACHES load() ON ANY OF THE
    // FOUR ROUTES Importer.load() DISPATCHES - -url, -documents, -vertices AND -edges - AND THIS READ
    // settings.edgesSkipEntries WHICHEVER ONE IT HAD ARRIVED ON, SO ON THE -vertices AND -documents ROUTES
    // -verticesSkipEntries WAS SILENTLY INERT WHILE -edgesSkipEntries, THE OPTION A USER THERE HAS NO REASON TO
    // REACH FOR, WAS THE ONE THAT WORKED (ISSUE #7487). THE SOURCE STILL BECOMES EDGES WHATEVER THE ROUTE: THE
    // ENTITY TYPE PICKS THE OPTION, NOT WHAT IS BUILT FROM THE ROWS.
    // defaultHeaderSkipEntries() ANSWERS 0 HERE (SEE THE OVERRIDE BELOW): AN RDF SOURCE HAS NO HEADER ROW, SO NOTHING
    // IS SKIPPED UNLESS THE CALLER ASKED FOR IT (ISSUE #7345).
    // A CALLER THAT DRIVES load() DIRECTLY MAY SUPPLY NO ENTITY TYPE - THE FORMAT'S OWN TESTS DO, AND THE CODE THIS
    // REPLACES COULD NOT TELL, SINCE IT IGNORED THE PARAMETER. EDGE IS WHAT IT BEHAVED AS, AND STAYS SO.
    final AnalyzedEntity.EntityType route = entityType != null ? entityType : AnalyzedEntity.EntityType.EDGE;

    final long skipEntries = skipEntries(route, settings);

    // Rows this loop dropped because skipEntries said to, reported apart from the failures: createdEdges being short
    // of parsedRecords used to mean any of "a header the caller asked to skip", "an unresolved reference" or "a row
    // -onRowError skip dropped", with nothing in the report to tell them apart (issue #7488).
    long skipped = 0;

    // The same policy CSVImporterFormat's row loops read once and gate their per-row try/catch on (issue #8069):
    // whether a row this loop cannot make an edge out of aborts the whole import (the default) or is logged,
    // counted as an error and skipped.
    final boolean skipOnError = settings.isSkipOnRowError();

    // Whether the transaction this call is about to use belongs to the import, as opposed to predating it. NOT
    // the same as "this call pushed it": in the CLI pipeline AbstractImporter.openDatabase() ends with its own
    // begin() deliberately left open for the whole import, so this method finds a transaction already active and
    // REUSES it rather than nesting a new one - and that reused transaction is still this import's own to commit
    // or, on failure, roll back, exactly as one this call pushed itself would be (issue #7272).
    final boolean ownsTransaction = context.importOwnsTransaction(database);

    // Whether a transaction this call owns is still the current one, which keeps the rollback below from popping the
    // caller's instead (issue #7272). Resolved through ImporterTransactions, the protocol every importer row loop shares
    // (issue #11208): cleared before a commit, and restored when the commit is refused without popping the transaction.
    final boolean[] txOpen = { false };
    // The transaction this call resolves, which tells a refused commit from one that popped it
    final TransactionContext[] ownTx = { null };

    // Whether THIS call is the one responsible for resolving (committing or rolling back) the transaction it is
    // about to use - true when the import owns it per the contract above, OR when this call had to push a
    // transaction of its own because none was active despite importOwnsTransaction() answering false (that
    // invariant broken between the check above and here). The second half is what ownsTransaction alone misses:
    // gating txOpen and the commit/rollback decisions below on ownsTransaction alone would leak a transaction
    // this call pushed but nothing then commits or rolls back (the same class of bug
    // Neo4jImporter.parseVertices()/OrientDBImporter.updateDocumentLinks() were fixed for elsewhere in this same
    // change). Read in the finally block below too, so declared here rather than inside the try.
    boolean resolvesTransaction = ownsTransaction;

    // Edges an intermediate commit already made durable. context.createdEdges counts every edge created,
    // the ones still inside the transaction a failure rolls back included.
    long committedEdges = context.createdEdges.get();

    // Whether the loop ran to its own trailing commit. Distinct from txOpen: a commit() that throws pops the
    // transaction in its own finally, so txOpen is already false there, yet the batch it failed to make
    // durable still has to come back off the counter.
    boolean completed = false;

    // Edges created since the last commit, and the only thing the commit boundary below is measured against. It used
    // to be measured against context.parsed, which is neither: that counter also advances for the header rows this
    // loop skips, and it was incremented twice per row, so under the default one-line header skip the value reaching
    // the modulo was 2N+1 for the Nth data row - always odd, which an even -commitEvery (5000 is the default) never
    // matches, so the commit never ran at all. A count of the rows this loop has created since the last boundary is
    // what -commitEvery actually asks for, and is the same shape CSVImporterFormat.loadEdges() uses (issue #7288).
    int txCount = 0;

    // NOT WRAPPED IN A BufferedReader: statement.readLine() TAKES THE SOURCE A CHUNK AT A TIME, SO A BUFFER BETWEEN THEM WOULD ONLY COPY IT
    try (final Reader reader = sourceReader(parser)) {
      ensureVertexType(database, settings.vertexTypeName, typeIdProperty);

      // A transaction not active here despite ownsTransaction being false is exactly the invariant violation
      // resolvesTransaction's declaration above describes - this call must push one of its own and is then the
      // only one able to resolve it, whatever importOwnsTransaction() answered.
      final boolean pushedOwnTransaction = !database.isTransactionActive();
      if (pushedOwnTransaction)
        database.begin();
      resolvesTransaction = ownsTransaction || pushedOwnTransaction;
      txOpen[0] = resolvesTransaction;
      ownTx[0] = ImporterTransactions.currentTransaction(database);

      // THE STATEMENT INDEX: 0-BASED, BLANK AND COMMENT LINES NOT COUNTED, THE SAME NUMBER THE CSV PARSER THIS REPLACES GAVE A
      // ROW (IT SKIPPED BOTH TOO). skipEntries IS MEASURED AGAINST IT, AND AN ERROR NAMES IT AS THAT: THE PHYSICAL LINE IS NOT
      // KNOWN HERE, SINCE Parser HAS ALREADY DROPPED THE SOURCE'S LEADING COMMENT BLOCK
      long line = -1;
      // BOUNDED: A LINE LONGER THAN ANY STATEMENT WITHIN maxPropertySize IS NOT KEPT WHOLE, AND IS REFUSED BELOW AS A ROW ERROR
      while (statement.readLine(reader)) {
        final String text = statement.line();
        // N-TRIPLES ALLOWS BLANK LINES AND COMMENT LINES: NEITHER IS A STATEMENT, AS THE CSV PARSER THIS REPLACES SKIPPED THEM
        if (isBlankOrComment(text))
          continue;
        ++line;
        context.parsed.incrementAndGet();

        // CHECKED BEFORE THE SKIP-ROW 'continue' BELOW, THE SAME WAY CSVImporterFormat's ROW LOOPS ARE: A SKIPPED
        // ROW NEVER REACHES THE POST-PROCESSING CHECK AT THE BOTTOM OF THIS LOOP, SO parsingLimitBytes WOULD
        // OTHERWISE GO ON READING PAST ITS BUDGET FOR AS LONG AS ROWS KEEP BEING SKIPPED.
        if (settings.parsingLimitBytes > 0 && parser.getPosition() > settings.parsingLimitBytes)
          break;

        if (skipEntries > 0 && line < skipEntries) {
          // SKIP IT
          ++skipped;
          continue;
        }

        try {
          // AN RDF STATEMENT IS EXACTLY SUBJECT, PREDICATE, OBJECT: FEWER TERMS THAN THAT IS NOT A ROW THIS
          // FORMAT CAN MAKE AN EDGE OUT OF. CHECKED INSIDE THE PER-ROW try SO -onRowError GOVERNS IT HERE TOO,
          // THE SAME WAY CSVImporterFormat's OWN ARITY GATE DOES FOR ITS ROW LOOPS (ISSUE #8069). ANY RUN OF
          // WHITESPACE OR OF THE SEPARATOR BETWEEN TERMS IS ONE GAP (ISSUE #8159).
          if (statement.lineTooLong())
            throw new ImportException(rowAt(line) + " is " + statement.lineLength() + " characters long, more than a statement of "
                + "terms within maxPropertySize=" + statement.maxLength() + " can be: " + text.substring(0, 80) + "...");
          final int found = statement.parse(text, terms);
          if (found < 3)
            throw new ImportException(rowAt(line) + " has " + found + " term(s), fewer than the 3 an RDF statement "
                + "requires (subject, predicate, object) - use -onRowError skip to skip such rows and continue");

          final String edgeLabel = terms[1];

          // ONE INDEX LOOKUP PER TERM. THE VERTEX OF A LITERAL OBJECT IS RESOLVED FIRST, WITH ITS VALUE WHEN IT IS CREATED, AND
          // HANDED TO THE EDGE AS IT IS: newEdgeByKeys WOULD HAVE LOOKED THE SAME KEY UP A SECOND TIME, ON THE TERMS THAT ARE
          // USUALLY THE MAJORITY OF A FILE'S OBJECTS
          final Vertex literal = statement.objectIsLiteral() ?
              literalVertex(database, settings.vertexTypeName, typeIdProperty, terms[2], statement) :
              null;
          final Vertex subject = vertexByKey(database, settings.vertexTypeName, typeIdProperty, terms[0]);
          final Vertex object = literal != null ? literal : vertexByKey(database, settings.vertexTypeName, typeIdProperty, terms[2]);

          // CREATE AN EDGE
          subject.newEdge(settings.edgeTypeName, object, LABEL_PROPERTY, edgeLabel);

          context.createdEdges.incrementAndGet();

          // Incremented here, inside the guard, so it cannot run away on the caller-owned path, where nothing
          // would ever reset it - but the commit itself is deliberately OUTSIDE this try/catch, below.
          if (resolvesTransaction)
            ++txCount;
        } catch (final RuntimeException e) {
          if (!skipOnError)
            throw e;

          logSkippedRow("RDF statement", line, e);
          context.errors.incrementAndGet();
        }

        // Deliberately outside the per-row catch above, the same way CSVImporterFormat.loadEdges() places its own
        // periodic commit: a commit failure is not a row error. Caught in that catch it would be logged under a
        // "skipping it" message and the begin() below would never run - turning one infrastructure failure into
        // one more for every remaining row, all misreported as bad data. Left to escape, it reaches the finally
        // below instead, which corrects the counter and lets the real cause propagate.
        if (resolvesTransaction && (txCount >= settings.commitEvery || ImporterTransactions.isBatchLarge(ownTx[0]))) {
          // DatabaseContext#popIfNotLastTransaction() does NOT pop the outermost transaction off the stack, only a
          // nested one, so a commit() that fails on THIS transaction (the common case: nothing predates it when
          // resolvesTransaction is true) can leave it still active rather than popped: the shared protocol restores
          // the flag then, so the finally below still rolls it back instead of leaking it
          ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
          committedEdges = context.createdEdges.get();
          database.begin();
          txOpen[0] = true;
          ownTx[0] = ImporterTransactions.currentTransaction(database);
          txCount = 0;
        }

        // SAME CAP AND SAME '>=' AS XMLImporterFormat.load() (ISSUE #7341): context.parsed IS INCREMENTED ONCE PER
        // ROW, SO STOPPING ONCE IT REACHES THE LIMIT IMPORTS EXACTLY -parsingLimitEntries ROWS, NOT ONE MORE (#7482).
        // KEPT AS A POST-PROCESSING CHECK, UNLIKE parsingLimitBytes ABOVE: THE ROW THAT TRIPS THIS CAP IS MEANT TO
        // STILL LAND, THE SAME WAY XML's DOES.
        if (settings.parsingLimitEntries > 0 && context.parsed.get() >= settings.parsingLimitEntries)
          break;
      }

      // Same resolvesTransaction gate as the periodic commit above and as CSVImporterFormat.loadDocuments()'s own
      // trailing commit: a transaction that predates the import stays the caller's to commit or discard, and this
      // one used to commit it as a side effect of the import succeeding. The edges are left staged in it instead
      // (issue #7288).
      // Same protocol as the periodic commit above, and for the same reason
      if (resolvesTransaction)
        ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
      completed = true;

    } catch (final IOException e) {
      throw new ImportException("Error on importing RDF", e);
    } finally {
      reportSkippedEntries(route, context, skipped);

      // In a finally rather than in a catch: a malformed row (a read of the source throwing) or a
      // vertex or edge creation failure escapes uncaught otherwise, leaving the transaction opened above on the stack,
      // and an Error - an OutOfMemoryError is the one a large import can realistically raise - would too.
      if (ImporterTransactions.isOwnTransactionLive(database, txOpen[0], ownTx[0])) {
        txOpen[0] = false;
        try {
          database.rollback();
        } catch (final Exception rollbackFailure) {
          // Swallowed: a throw here would replace the failure the caller can actually act on with one about the
          // cleanup, and would skip the counter correction below.
          LogManager.instance().log(this, Level.SEVERE,
              "Could not roll back after the RDF import failed: the transaction it opened may still be on the stack",
              rollbackFailure);
        }

      }

      // Outside the txOpen branch above, because a commit() that threw has already popped its own transaction
      // and would otherwise leave the batch it failed to write counted as if it had survived. Gated on
      // resolvesTransaction for the same reason the rollback is: the edges accumulated into a caller's own
      // transaction are the caller's to commit or discard, so their fate is not this method's to report on.
      if (!completed && resolvesTransaction) {
        // What the report calls "created" has to be what survived: leaving the counter at the number of edges
        // read would credit the import with the ones the rollback just took away.
        final long readEdges = context.createdEdges.get();
        context.createdEdges.set(committedEdges);

        if (committedEdges > 0)
          LogManager.instance().log(this, Level.WARNING,
              "RDF import failed after %,d edges: the import is PARTIAL - %,d of them an earlier batch commit made "
                  + "durable and they stay on the disk, the other %,d were rolled back", null, readEdges, committedEdges,
              readEdges - committedEdges);
      }
    }
  }

  /**
   * The vertex of the literal object of the statement just parsed, keyed by {@code key} (its canonical N-Triples form): the
   * one already there, else a new one with its decoded value, language tag and datatype.
   */
  private static Vertex literalVertex(final DatabaseInternal database, final String typeName, final String typeIdProperty,
      final String key, final NTriplesStatement statement) {
    final Iterator<Identifiable> found = database.lookupByKey(typeName, typeIdProperty, key);
    if (found.hasNext())
      return found.next().getIdentity().asVertex();
    final MutableVertex vertex = database.newVertex(typeName);
    vertex.set(typeIdProperty, key);
    setUnlessKey(vertex, typeIdProperty, LITERAL_VALUE_PROPERTY, statement.objectLexical());
    setUnlessKey(vertex, typeIdProperty, LITERAL_LANGUAGE_PROPERTY, statement.objectLanguage());
    setUnlessKey(vertex, typeIdProperty, LITERAL_DATATYPE_PROPERTY, statement.objectDatatype());
    return vertex.save();
  }

  /** The vertex keyed by {@code key}: the one already there, else a new one carrying only the key. */
  private static Vertex vertexByKey(final DatabaseInternal database, final String typeName, final String typeIdProperty,
      final String key) {
    final Iterator<Identifiable> found = database.lookupByKey(typeName, typeIdProperty, key);
    if (found.hasNext())
      return found.next().getIdentity().asVertex();
    final MutableVertex vertex = database.newVertex(typeName);
    vertex.set(typeIdProperty, key);
    return vertex.save();
  }

  /** A literal's property, never written over the key property a caller may have named like it. */
  private static void setUnlessKey(final MutableVertex vertex, final String typeIdProperty, final String name, final String value) {
    if (value != null && !name.equals(typeIdProperty))
      vertex.set(name, value);
  }

  /**
   * The vertex type the subjects and objects are keyed into, created with its key property and unique index when the database
   * does not have it yet. Every term is looked up by that index, so an import into a database without the type failed with
   * "Type with name 'Node' was not found" (issue #12049). A type that already exists is left as it is.
   * <p>
   * Created before the import's transaction is resolved, and inside the caller's when the caller holds one: a schema change
   * is not transactional in ArcadeDB, so the type and its index stay when the import fails, is rolled back, or the caller
   * rolls its own transaction back. They are empty then, and the next import uses them as it would have created them.
   */
  private static void ensureVertexType(final DatabaseInternal database, final String typeName, final String typeIdProperty) {
    if (database.getSchema().existsType(typeName))
      return;
    final VertexType type = database.getSchema().buildVertexType().withName(typeName).withIgnoreIfExists(true).create();
    type.getOrCreateProperty(typeIdProperty, Type.STRING);
    type.getOrCreateTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, typeIdProperty);
  }

  /**
   * The separator between the terms: the delimiter the source was detected (or configured) with, whole, so a delimiter of more
   * than one character ({@code ";;"}) separates terms as it separated cells.
   */
  private String termSeparator(final ImporterSettings settings) {
    final String delimiter = delimiterFor(settings);
    return "\\t".equals(delimiter) ? "\t" : delimiter;
  }

  /** How an error names the statement: by its index, said as such, since it is not the physical line of the source. */
  private static String rowAt(final long statementIndex) {
    return "Row at line " + statementIndex + " (0-based, blank and comment lines not counted)";
  }

  private static boolean isBlankOrComment(final String text) {
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c == '#')
        return true;
      if (!Character.isWhitespace(c))
        return false;
    }
    return true;
  }

  /**
   * The type an RDF source maps to, registered WITHOUT reading a statement: every statement of every RDF source has
   * the same three terms, and {@link #load} turns each into one edge of {@code settings.edgeTypeName} carrying the
   * predicate as {@value #LABEL_PROPERTY}. There is nothing in the source to discover.
   * <p>
   * Inheriting {@link CSVImporterFormat#analyze} instead meant the source's FIRST statement was consumed as the
   * column names, which is the same "the first line is a header" convention {@link #defaultHeaderSkipEntries()}
   * corrects on the load side and is just as wrong here, in two ways that {@code -edgesSkipEntries} cannot reach:
   * a one-statement source registered no type at all, so the import died with "Type ... was not found"; and a
   * longer one registered the EDGE type with a property per term of the first statement - {@code <http://a/s1>},
   * {@code <http://a/rel>}, {@code <http://a/o1>} and {@code .} - none of which any edge ever carries
   * (issue #7345, raised in review of #7497).
   * <p>
   * The property is declared with a {@code null} sample deliberately: {@link AnalyzedProperty#endParsing()} infers
   * a numeric type only from a sample it has actually seen, so no sample leaves it the {@code STRING} a predicate
   * IRI is, while an empty-string sample would have made it a {@code LONG}.
   */
  @Override
  public SourceSchema analyze(final AnalyzedEntity.EntityType entityType, final Parser parser,
      final ImporterSettings settings, final AnalyzedSchema analyzedSchema) {
    analyzedSchema.getOrCreateEntity(settings.edgeTypeName, AnalyzedEntity.EntityType.EDGE)
        .getOrCreateProperty(LABEL_PROPERTY, null);
    analyzedSchema.endParsing();

    return new SourceSchema(this, parser.getSource(), analyzedSchema);
  }

  /**
   * Zero: N-Triples, N-Quads and Turtle have no header row at all - every line of the source is a statement.
   * <p>
   * Inheriting {@link CSVImporterFormat}'s default of one meant the first triple of every RDF file was dropped as a
   * header, silently: nothing in the report told "N rows, one was a header" from "N rows, one was malformed", since
   * {@code parsedRecords} counted all N and {@code createdEdges} said N-1. The convention is right for CSV and wrong
   * here for the very reason the format was selected - content sniffing recognised the first line BECAUSE it is a
   * triple (issue #7345).
   */
  @Override
  protected long defaultHeaderSkipEntries() {
    return 0L;
  }

  @Override
  public String getFormat() {
    return "RDF";
  }
}
