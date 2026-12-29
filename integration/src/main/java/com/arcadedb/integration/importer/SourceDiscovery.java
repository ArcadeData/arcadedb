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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.integration.importer.format.CSVImporterFormat;
import com.arcadedb.integration.importer.format.FormatImporter;
import com.arcadedb.integration.importer.format.GloVeImporterFormat;
import com.arcadedb.integration.importer.format.JSONImporterFormat;
import com.arcadedb.integration.importer.format.JsonlImporterFormat;
import com.arcadedb.integration.importer.format.Neo4jImporterFormat;
import com.arcadedb.integration.importer.format.OrientDBImporterFormat;
import com.arcadedb.integration.importer.format.RDFImporterFormat;
import com.arcadedb.integration.importer.format.Word2VecImporterFormat;
import com.arcadedb.integration.importer.format.XMLImporterFormat;
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.SafeHttpFetcher;
import com.arcadedb.utility.UrlRedaction;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class SourceDiscovery {
  private static final String RESOURCE_SEPARATOR = ":::";
  /** The label {@code ImportSecurityValidator} opens every remote connection with, so a read timeout says the same. */
  private static final String IMPORT_CONTEXT      = "IMPORT DATABASE";
  private static final String FILE_PREFIX        = "file://";
  private static final String CLASSPATH_PREFIX   = "classpath://";
  /** What {@link #isHtmlPage} needs to read: {@code <!doctype html} and one more character. */
  private static final int    HTML_PAGE_HEAD_LENGTH = 15;
  private              String  url;
  private final        Boolean allowLocalUrls;
  /**
   * The importing database's settings overlay, or null for a CLI caller. Only the fetch TIMEOUTS are read from it,
   * and only because they are {@code SCOPE.SERVER} settings a {@code ContextConfiguration} never writes through to
   * the enum for (PR #7755 review).
   */
  private              ContextConfiguration configuration;
  /** The directories local sources may be read from, as the caller resolved them, or null to read the process-wide setting. */
  private              String  allowedLocalPaths;
  /** The user the import runs as, or null when none is bound (a CLI or embedded caller). */
  private              SecurityDatabaseUser user;
  private              long    limitBytes         = 10000000;
  private              long    limitEntries       = 0;

  public SourceDiscovery(final String url) {
    this(url, null);
  }

  /**
   * @param allowLocalUrls explicit override for whether a remote fetch may reach a private/loopback/link-local host,
   *                       resolved by a caller that already validated the URL against its own policy (issue #6474).
   *                       {@code null} (the default via {@link #SourceDiscovery(String)}) falls back to {@link
   *                       GlobalConfiguration#SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS}.
   */
  public SourceDiscovery(final String url, final Boolean allowLocalUrls) {
    this.url = url;
    this.allowLocalUrls = allowLocalUrls;
  }

  public SourceSchema getSchema(final ImporterSettings settings,
      final AnalyzedEntity.EntityType entityType,
      final AnalyzedSchema analyzedSchema,
      final ConsoleLogger logger) throws IOException {
    LogManager.instance().log(this, Level.INFO, "Analyzing url: %s...", UrlRedaction.redact(url));

    // THE SOURCE IS OWNED BY THIS SCOPE: EVERY REFUSAL OF THE ANALYSIS BELOW (AN UNKNOWN FILE TYPE, A FORMAT WHOSE MODULE IS
    // MISSING) LEAVES IT AFTER THE SOURCE IS OPEN, AND A close() WRITTEN AS THE LAST STATEMENT LEAKED IT ON EACH OF THEM (#10772)
    try (final Source source = getSource()) {
      // THE SNIFFER WALKS THE COMMENT BLOCK ITSELF - IT COUNTS THE LINES AND REWINDS OVER THEM - SO IT NEEDS THE
      // SOURCE WHOLE. THE analyze() BELOW IS A FORMAT AND WANTS THE OPPOSITE, AND THE reset() BETWEEN THE TWO IS
      // WHERE THE STREAM IS REBUILT, SO ONE PARSER CAN SERVE BOTH (ISSUE #7490)
      final Parser parser = new Parser(source, 0, false);

      final FormatImporter formatImporter = analyzeSourceContent(parser, entityType, settings, logger);
      parser.setSkipLeadingComments(true);
      parser.reset();

      final SourceSchema sourceSchema = formatImporter.analyze(entityType, parser, settings, analyzedSchema);
      LogManager.instance()
          .log(this, Level.INFO, "Recognized format %s (parsingLimitBytes=%s parsingLimitEntries=%d)", formatImporter.getFormat(),
              FileUtils.getSizeAsString(limitBytes), limitEntries);

      if (sourceSchema != null && !sourceSchema.getOptions().isEmpty()) {
        for (final Map.Entry<String, String> o : sourceSchema.getOptions().entrySet())
          LogManager.instance().log(this, Level.INFO, "- %s = %s", o.getKey(), o.getValue());
      }

      return sourceSchema;
    }
  }

  public Source getSource() throws IOException {
    final Source source;
    if (url.startsWith("http://") || url.startsWith("https://")) {
      // NOTE: no separate validate-then-fetch step here. Validating the URL and then handing the raw string to
      // URL.openConnection() checks one thing and connects to another (the connection re-resolves the name and follows
      // redirects unvalidated); getSourceFromURL now validates inside the connection open itself, on every hop.
      source = getSourceFromURL(url);
    } else {
      ImportSecurityValidator.validateLocalURL(url, allowedLocalPaths, user);
      source = getSourceFromFile(url);
    }
    return source;
  }

  /**
   * Hands this discovery what decides which local files it may open: the directories the caller resolved from the configuration
   * it runs with (null reads the process-wide setting) and the user the import runs as (null when none is bound).
   */
  public SourceDiscovery setLocalAccess(final String allowedLocalPaths, final SecurityDatabaseUser user) {
    this.allowedLocalPaths = allowedLocalPaths;
    this.user = user;
    return this;
  }

  /**
   * Hands this discovery the importing database's configuration, so a remote fetch is bounded by the timeout the
   * OPERATOR configured rather than by the enum default. Null-tolerant: a CLI import has no overlay.
   */
  public SourceDiscovery setConfiguration(final ContextConfiguration configuration) {
    this.configuration = configuration;
    return this;
  }

  private Source getSourceFromURL(final String url) throws IOException {
    final int sep = url.lastIndexOf(RESOURCE_SEPARATOR);
    final String urlPath = sep > -1 ? url.substring(0, sep) : url;
    final String resource = sep > -1 ? url.substring(sep + RESOURCE_SEPARATOR.length()) : null;

    // Every connection is opened through ImportSecurityValidator.openRemoteConnection, which re-runs the scheme and
    // address checks on each redirect hop instead of letting HttpURLConnection follow redirects unvalidated. The reset
    // callback below re-opens the source and MUST go through the same path: it previously built a second raw
    // connection with no validation at all, so a redirect (or a rebind) on that second fetch was entirely unchecked
    // even once the first one was validated (GHSA-4w2m-77c8-83mw).
    //
    // blockLocalNetworks resolves allowLocalUrls once, up front, so both the initial fetch and the reset callback's
    // re-fetch below agree with each other (and with whatever caller-resolved policy allowLocalUrls carries - #6474).
    final boolean blockLocalNetworks = allowLocalUrls != null ?
        !allowLocalUrls : GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.getValueAsBoolean();

    final HttpURLConnection connection = ImportSecurityValidator.openRemoteConnection(urlPath, blockLocalNetworks,
        configuration);

    // EVERY READ OF A REMOTE SOURCE IS BOUNDED BY NETWORK_REMOTE_FETCH_READ_TIMEOUT, WHICH openRemoteConnection
    // APPLIES. SafeHttpFetcher.body() IS WHAT MAKES THAT BOUND LEGIBLE WHEN IT FIRES: SINCE #7494 THE SNIFFER BLOCKS
    // IN reader.read() RATHER THAN GUESSING THAT A QUIET SOCKET MEANS END-OF-INPUT, SO A SOURCE THAT STOPS SENDING
    // AND NEVER CLOSES IS EXACTLY THE CASE THAT REACHES A CLIENT - AND IT USED TO REACH IT AS "Error on parsing
    // source ...", NAMING NEITHER THE TIMEOUT NOR THE SETTING (ISSUE #7500)
    return getSourceFromContent(new BufferedInputStream(SafeHttpFetcher.body(connection, IMPORT_CONTEXT)),
        connection.getContentLengthLong(), resource,
        source -> {
          try {
            source.inputStream.close();
            connection.disconnect();

            final HttpURLConnection connection1 = ImportSecurityValidator.openRemoteConnection(urlPath,
                blockLocalNetworks, configuration);
            final InputStream body1 = SafeHttpFetcher.body(connection1, IMPORT_CONTEXT);

            if (source.inputStream instanceof GZIPInputStream)
              source.inputStream = new GZIPInputStream(body1, 2048);
            else if (source.inputStream instanceof ZipInputStream)
              source.inputStream = reopenZipStream(body1, resource);
            else
              source.inputStream = new BufferedInputStream(body1);
          } catch (final Exception e) {
            throw new ImportException("Error on reset remote resource", e);
          }
          return null;
        }, () -> {
          connection.disconnect();
          return null;
        });
  }

  private Source getSourceFromFile(final String path) throws IOException {
    final int sep = path.lastIndexOf(RESOURCE_SEPARATOR);
    String filePath = sep > -1 ? path.substring(0, sep) : path;
    final String resource = sep > -1 ? path.substring(sep + RESOURCE_SEPARATOR.length()) : null;

    if (filePath.startsWith(FILE_PREFIX))
      filePath = filePath.substring(FILE_PREFIX.length());
    else if (filePath.startsWith(CLASSPATH_PREFIX)) {
      filePath = filePath.substring(CLASSPATH_PREFIX.length());
      filePath = getClass().getClassLoader().getResource(filePath).getFile();
    }

    final String resolvedPath = filePath;
    final File file = new File(resolvedPath);

    final InputStream fis = openLocalStream(file, resolvedPath);

    return getSourceFromContent(fis, file.length(), resource, source -> {
      try {
        source.inputStream.close();
        if (source.inputStream instanceof GZIPInputStream)
          source.inputStream = new GZIPInputStream(openLocalStream(file, resolvedPath), 2048);
        else if (source.inputStream instanceof ZipInputStream)
          source.inputStream = reopenZipStream(openLocalStream(file, resolvedPath), resource);
        else
          source.inputStream = openLocalStream(file, resolvedPath);
      } catch (final IOException e) {
        throw new ImportException("Error on reset local resource", e);
      }
      return null;
    }, () -> {
      fis.close();
      return null;
    });
  }

  /**
   * Opens the local source the same way for the initial read and for every {@link Source#reset()}: as a file when one
   * exists at that path, otherwise as a classpath resource. Reset used to unconditionally re-open a
   * {@link FileInputStream}, which cannot work for the classpath fallback.
   */
  private InputStream openLocalStream(final File file, final String filePath) throws IOException {
    if (file.exists())
      return new BufferedInputStream(new FileInputStream(file));

    final InputStream stream = getClass().getClassLoader().getResourceAsStream(filePath);
    if (stream == null)
      throw new FileNotFoundException(filePath);

    return stream;
  }

  /**
   * The delimiter a CSV source is parsed with when content sniffing found {@code detected}: the user's own delimiter when
   * there is one, the guess otherwise. A guess never overrides an explicit choice - that is what overwrote the user's
   * {@code -delimiter} / {@code WITH delimiter = ...} whenever the file extension did not short-circuit detection (issue
   * #6946, the sibling of #6811) - and a discarded guess is logged so the "best separator candidate" line just above it
   * does not read as authoritative.
   */
  static String resolveDelimiter(final String userDelimiter, final char detected) {
    if (userDelimiter == null)
      return String.valueOf(detected);
    if (!userDelimiter.equals(String.valueOf(detected)))
      LogManager.instance().log(SourceDiscovery.class, Level.INFO,
          "Detected separator '%s' discarded: using the delimiter '%s' explicitly set by the user", detected, userDelimiter);
    return userDelimiter;
  }

  /**
   * The vertex property an RDF source keys its subject and object IRIs by: the user's own
   * {@code -typeIdProperty} / {@code WITH typeIdProperty = ...} when there is one, {@code "id"} otherwise.
   * <p>
   * The sibling of {@link #resolveDelimiter} one line up, and it used to be the unguarded half of the pair: the
   * detection arm assigned {@code settings.typeIdProperty = "id"} unconditionally, so recognising N-Triples silently
   * discarded an explicit choice that names a real schema artefact - the property, its index and the
   * lookup of every term all follow it - and did so without the INFO line the discarded delimiter gets
   * (issue #7891).
   */
  static String resolveTypeIdProperty(final String userTypeIdProperty) {
    if (userTypeIdProperty == null)
      return RDFImporterFormat.DEFAULT_TYPE_ID_PROPERTY;
    if (!RDFImporterFormat.DEFAULT_TYPE_ID_PROPERTY.equals(userTypeIdProperty))
      LogManager.instance().log(SourceDiscovery.class, Level.INFO,
          "RDF default key property '%s' discarded: using the typeIdProperty '%s' explicitly set by the user",
          RDFImporterFormat.DEFAULT_TYPE_ID_PROPERTY, userTypeIdProperty);
    return userTypeIdProperty;
  }

  private FormatImporter analyzeSourceContent(final Parser parser, final AnalyzedEntity.EntityType entityType,
      final ImporterSettings settings,
      final ConsoleLogger logger) throws IOException {

    // ONE RULE FOR EVERY FORMAT, BEFORE ANY OF THEM IS PICKED. A SOURCE OF NO BYTES IS NOT A VALID DOCUMENT OF ANY FORMAT, AND
    // HOLDS NO STRUCTURE THAT WOULD MAKE IT AN EMPTY ONE: IT WAS REFUSED OR ANSWERED OK DEPENDING ON THE FILE TYPE (ISSUE #11311).
    // Importer DECIDES WHAT THAT MEANS FOR THE IMPORT. PEEKED, NOT READ: isAvailable() KEEPS THE CHARACTER FOR THE nextChar() BELOW
    if (!parser.isAvailable())
      throw new EmptySourceException(url);

    String knownFileType = null;
    // WHETHER THE FILE TYPE CAME FROM THE NAME OF THE SOURCE RATHER THAN FROM THE USER: ONLY THEN DOES AN ARCADEDB EXPORT HEADER
    // OVERRULE IT (ISSUE #11729)
    boolean fileTypeFromExtension = false;
    String knownDelimiter = null;
    final String sourceUrl;
    // THE GENERIC `fileType` OPTION NAMES THE FORMAT OF THE `url` SOURCE, WHICHEVER ROUTE THAT SOURCE IS IMPORTED BY:
    // THE DATABASE ONE, OR THE VERTEX/EDGE ONE WHEN NO PER-ENTITY FILE IS SET (ISSUE #10754)
    final Object genericFileTypeOption = settings.options.get("fileType");
    final String genericFileType = genericFileTypeOption != null ? genericFileTypeOption.toString() : null;

    switch (entityType) {
    case DOCUMENT:
      sourceUrl = settings.documents;
      fileTypeFromExtension = settings.documentsFileType == null;
      knownFileType = settings.documentsFileType != null ? settings.documentsFileType : getFileTypeByExtension(sourceUrl);
      knownDelimiter = settings.documentsDelimiter;
      break;

    case VERTEX:
      sourceUrl = settings.vertices != null ? settings.vertices : settings.url;
      fileTypeFromExtension = settings.verticesFileType == null && (settings.vertices != null || genericFileType == null);
      knownFileType = settings.verticesFileType != null ? settings.verticesFileType :
          settings.vertices == null && genericFileType != null ? genericFileType : getFileTypeByExtension(sourceUrl);
      knownDelimiter = settings.verticesDelimiter;
      break;

    case EDGE:
      sourceUrl = settings.edges != null ? settings.edges : settings.url;
      fileTypeFromExtension = settings.edgesFileType == null && (settings.edges != null || genericFileType == null);
      knownFileType = settings.edgesFileType != null ? settings.edgesFileType :
          settings.edges == null && genericFileType != null ? genericFileType : getFileTypeByExtension(sourceUrl);
      knownDelimiter = settings.edgesDelimiter;
      break;

    case DATABASE:
      // NO PER-ENTITY SETTINGS: THE GENERIC `delimiter` OPTION IS THE ONE THE USER CAN SET ON THIS FORM
      // (-delimiter / IMPORT DATABASE ... WITH delimiter = ';'), SO READ IT BACK FROM THE OPTIONS AND FALL BACK TO
      // -documentsDelimiter WHEN IT IS ABSENT (ISSUE #6811). THE GENERIC `fileType` OPTION IS THIS FORM'S
      // -documentsFileType: WITHOUT IT A SOURCE THE SNIFFER MISREAD HAD NO WAY OUT (ISSUE #10754)
      sourceUrl = settings.url;
      fileTypeFromExtension = genericFileType == null;
      knownFileType = genericFileType != null ? genericFileType : getFileTypeByExtension(sourceUrl);
      final Object genericDelimiter = settings.options.get("delimiter");
      knownDelimiter = genericDelimiter != null ? genericDelimiter.toString() : settings.documentsDelimiter;
      break;

    default:
      throw new IllegalArgumentException("entityType '" + entityType + "' not supported");
    }

    // THE USER'S DELIMITER FOR THIS ENTITY, RESOLVED ONCE AND KEPT LOCAL: THE PER-ENTITY OVERRIDE FIRST, THEN THE GENERIC
    // `delimiter` OPTION (-delimiter / IMPORT DATABASE ... WITH delimiter = ';'). AN ABSENT PER-ENTITY DELIMITER IS NOT A
    // VALUE (CLOBBERING THE OPTION WITH NULL MADE EVERY NON-COMMA CSV UNIMPORTABLE, ISSUE #6811). IT IS HANDED TO THE
    // FORMAT RATHER THAN WRITTEN INTO settings.options, WHICH ONE IMPORT SHARES ACROSS ITS DOCUMENTS, VERTICES AND EDGES
    // FILES: A DELIMITER SETTLED OR DETECTED FOR ONE OF THEM MUST NOT STAND IN FOR THE NEXT ONE'S (ISSUE #6946)
    final String userDelimiter = knownDelimiter != null ? knownDelimiter : settings.getValue("delimiter", null);

    if (knownFileType != null) {
      final FormatImporter knownFormat = formatOfFileType(knownFileType, userDelimiter);
      if (knownFormat != null) {
        // ONE READ OF THE HEAD OF THE SOURCE SERVES BOTH CHECKS: THE CALLER RESETS THE PARSER BEFORE A FORMAT READS IT, AND A RESET
        // OF A REMOTE SOURCE IS A NEW FETCH
        final String head = readSourceHead(parser);
        // AN ARCADEDB EXPORT NAMED WITH ANOTHER FORMAT'S EXTENSION (backup.csv) IS STILL AN EXPORT: THE NAME SAID WHAT THE FILE WAS
        // MEANT TO BE, THE FIRST LINE SAYS WHAT IT IS. A FILE TYPE THE USER SET IS LEFT AS IT IS (ISSUE #11729)
        if (fileTypeFromExtension && !(knownFormat instanceof JsonlImporterFormat) && head.startsWith("{")
            && JsonlImporterFormat.opensExportHeader(head.substring(1)))
          return new JsonlImporterFormat();
        // A KNOWN FILE TYPE SAYS WHAT THE SOURCE WAS MEANT TO BE AND NOTHING ABOUT WHAT ANSWERED: AN ERROR OR A LOGIN PAGE SERVED
        // WITH A 200 FOR A .csv URL WAS IMPORTED AS ONE HEADER ROW (ISSUE #11311). XML IS THE ONE FORMAT AN HTML PAGE CAN BE, AS XHTML
        if (!(knownFormat instanceof XMLImporterFormat) && isHtmlPage(head))
          throw htmlPageRefusal();
        return knownFormat;
      }
      // A FILE TYPE THE USER NAMED IS NOT A GUESS: AN UNKNOWN ONE (fileType = csvx) WAS LOGGED AND REPLACED BY THE SNIFFING, SO THE
      // IMPORT RAN AS THE USER DID NOT ASK AND ANSWERED OK. ONLY A TYPE TAKEN FROM THE NAME OF THE SOURCE FALLS BACK TO THE SNIFFING
      if (!fileTypeFromExtension)
        throw new ImportException("File type '" + knownFileType + "' is not supported. Supported file types: " + String.join(", ", SUPPORTED_FILE_TYPES));
      LogManager.instance()
          .log(this, Level.WARNING, "File type '%s' is not supported. Trying to understand file type...", knownFileType);
    }

    // THE SOURCE IS KNOWN NOT TO BE EMPTY: A CHARACTER IS THERE TO READ
    parser.nextChar();

    FormatImporter format = analyzeChar(parser, settings, userDelimiter);
    if (format != null)
      return format;

    return analyzeText(parser, settings, logger, userDelimiter, sourceUrl);
  }

  /** The file types {@link #formatOfFileType} knows, in the order of its cases. ImporterSettingValuesTest checks each resolves. */
  static final List<String> SUPPORTED_FILE_TYPES = List.of("csv", "json", "jsonl", "xml", "graphml", "graphson");

  /** The importer of a file type the user named or the extension gave, or null for one that is not supported. */
  static FormatImporter formatOfFileType(final String fileType, final String userDelimiter) {
    return switch (fileType.toLowerCase(Locale.ENGLISH)) {
      case "csv" -> new CSVImporterFormat(userDelimiter);
      case "json" -> new JSONImporterFormat();
      case "jsonl" -> new JsonlImporterFormat();
      case "xml" -> new XMLImporterFormat();
      case "graphml" -> gremlinFormatImporter(fileType, "com.arcadedb.gremlin.integration.importer.format.GraphMLImporterFormat");
      case "graphson" -> gremlinFormatImporter(fileType, "com.arcadedb.gremlin.integration.importer.format.GraphSONImporterFormat");
      default -> null;
    };
  }

  /**
   * The head of a source, from the start of a parser that has read nothing: its first character that is not whitespace and what
   * follows, up to the first <code>}</code> when it opens with <code>{</code> - what tells an ArcadeDB export, see
   * {@link JsonlImporterFormat#opensExportHeader} - and otherwise up to what {@link #isHtmlPage} needs. Empty for a source of
   * whitespace alone. The caller resets the parser before a format reads it.
   */
  private static String readSourceHead(final Parser parser) throws IOException {
    parser.nextChar();
    if (!skipJsonWhitespace(parser))
      return "";

    final StringBuilder head = new StringBuilder(64).append(parser.getCurrentChar());
    final boolean object = parser.getCurrentChar() == '{';
    final int limit = object ? 1024 : HTML_PAGE_HEAD_LENGTH;
    while (head.length() < limit && parser.isAvailable()) {
      final char c = parser.nextChar();
      head.append(c);
      if (object && c == '}')
        break;
    }
    return head.toString();
  }

  private ImportException htmlPageRefusal() {
    return new ImportException("Cannot import the source '" + UrlRedaction.redact(url)
        + "': it is an HTML page, not data. A remote server may have "
        + "answered with an error or a login page");
  }

  /** Whether {@code text} opens as an HTML page: a doctype naming it, or its root element. */
  static boolean isHtmlPage(final CharSequence text) {
    final String head = text.subSequence(0, Math.min(text.length(), HTML_PAGE_HEAD_LENGTH)).toString();
    if (head.regionMatches(true, 0, "<!doctype html", 0, 14))
      return true;
    if (!head.regionMatches(true, 0, "<html", 0, 5))
      return false;
    return head.length() == 5 || head.charAt(5) == '>' || Character.isWhitespace(head.charAt(5));
  }

  /**
   * Whether a first line that carries text between its tags reads as the start of one XML document: a declaration, or one root
   * element holding everything on the line with at least one element closed. It is what tells a minified document from
   * delimited text that merely holds markup: {@code <a>,<b>,<c>} closes nothing, and in {@code <b>x</b>,<i>y</i>} text follows
   * the root, which no XML document does (issue #11311). Tag names are not paired up, so a document this lets through and that
   * turns out to be malformed is refused by the XML load rather than misread as text.
   */
  static boolean isXmlFirstLine(final CharSequence firstLine) {
    final String line = firstLine.toString();
    final int end = endOfContent(line);
    // A DECLARATION, NOT A PROCESSING INSTRUCTION WHOSE TARGET MERELY OPENS THE SAME WAY (<?xml-stylesheet)
    if (line.startsWith("<?xml") && (line.length() == 5 || Character.isWhitespace(line.charAt(5)) || line.charAt(5) == '?'))
      return true;

    int depth = 0;
    boolean closed = false;
    int pos = 0;
    while (pos < end) {
      if (line.charAt(pos) != '<') {
        if (depth == 0 && !Character.isWhitespace(line.charAt(pos)))
          return false;
        ++pos;
        continue;
      }

      final int tagEnd = endOfTag(line, pos, end);
      if (tagEnd < 0 || pos + 1 >= tagEnd - 1)
        // THE LINE ENDS INSIDE A TAG, OR THE TAG IS EMPTY
        return closed && tagEnd < 0;

      final char first = line.charAt(pos + 1);
      if (first == '/') {
        if (depth == 0)
          return false;
        --depth;
        closed = true;
      } else if (first != '?' && first != '!') {
        if (!Character.isLetter(first) && first != '_' && first != ':')
          return false;
        if (closed && depth == 0)
          // A SECOND ROOT
          return false;
        if (line.charAt(tagEnd - 2) == '/')
          closed = true;
        else
          ++depth;
      }
      pos = tagEnd;
    }
    return closed;
  }

  /**
   * The index just past the markup opening at {@code from}, or {@code -1}. A comment, a processing instruction and a CDATA section
   * hold free text and run to their own terminator, so an apostrophe in one opens nothing. Anywhere else a {@code >} inside a quoted
   * value does not end the tag.
   */
  private static int endOfTag(final String line, final int from, final int end) {
    final String terminator = line.startsWith("<!--", from) ? "-->" :
        line.startsWith("<![CDATA[", from) ? "]]>" : line.startsWith("<?", from) ? "?>" : null;
    if (terminator != null) {
      final int found = line.indexOf(terminator, from + 2);
      return found >= 0 && found + terminator.length() <= end ? found + terminator.length() : -1;
    }

    char quote = 0;
    for (int i = from + 1; i < end; ++i) {
      final char c = line.charAt(i);
      if (quote != 0) {
        if (c == quote)
          quote = 0;
      } else if (c == '"' || c == '\'')
        quote = c;
      else if (c == '>')
        return i + 1;
    }
    return -1;
  }

  /**
   * The source's first character that is not whitespace past its leading {@code commentLines} comment lines, or
   * {@code 0} when there is none. Rewinds the source to find it.
   */
  private static char firstSignificantChar(final Parser parser, final int commentLines) throws IOException {
    parser.reset();
    // readLine() STARTS FROM THE FIRST CHARACTER OF A PARSER THAT HAS READ NOTHING AND LEAVES IT ON THE FIRST CHARACTER
    // OF THE NEXT LINE, SO AFTER THE COMMENTS THE CURRENT CHARACTER IS ALREADY THE FIRST ONE OF THE DATA
    for (int i = 0; i < commentLines; ++i)
      skipLine(parser);
    if (parser.isBeforeFirstChar()) {
      if (!parser.isAvailable())
        return 0;
      parser.nextChar();
    }
    return skipJsonWhitespace(parser) ? parser.getCurrentChar() : 0;
  }

  /**
   * Advances the parser past whitespace, starting from its current character. Answers whether it stopped on a
   * character rather than at the end of the source.
   */
  private static boolean skipJsonWhitespace(final Parser parser) throws IOException {
    while (!parser.isEndOfStream() && isJsonWhitespace(parser.getCurrentChar())) {
      if (!parser.isAvailable())
        return false;
      parser.nextChar();
    }
    return !parser.isEndOfStream();
  }

  /**
   * Whether the parser's current character opens a JSON value, or closes an empty array. A letter opens one only as
   * the first of a whole {@code true}, {@code false} or {@code null} followed by a delimiter, so {@code [id]} or
   * {@code [name]} - the column names of a delimited-text header - do not. Consumes the literal it checks.
   */
  private static boolean isJsonValueStart(final Parser parser) throws IOException {
    final char c = parser.getCurrentChar();
    if (c == '{' || c == '[' || c == ']' || c == '"' || c == '-' || (c >= '0' && c <= '9'))
      return true;

    final String literal = c == 't' ? "true" : c == 'f' ? "false" : c == 'n' ? "null" : null;
    if (literal == null)
      return false;
    for (int i = 1; i < literal.length(); ++i)
      if (!parser.isAvailable() || parser.nextChar() != literal.charAt(i))
        return false;
    if (!parser.isAvailable())
      return false;
    final char after = parser.nextChar();
    return after == ',' || after == ']' || isJsonWhitespace(after);
  }

  private static boolean isJsonWhitespace(final char c) {
    return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\uFEFF';
  }

  /**
   * The importer for a file type the optional {@code arcadedb-gremlin} module supplies, resolved by name because
   * {@code arcadedb-integration} deliberately does not depend on it.
   * <p>
   * A failed lookup THROWS. It used to log {@code SEVERE} and fall out of the known-file-type chain into the generic
   * content sniffer below, which is written for an UNKNOWN type - its own message says so - and for a {@code .graphml}
   * source answered "XML". {@code XMLImporterFormat} then imported the GraphML container as ONE ordinary record and
   * {@code Importer.load()} RETURNED NORMALLY with {@code createdVertices=1}: the CLI exited 0 and
   * {@code IMPORT DATABASE} answered 200 while the two nodes and the edge the file described were gone, the only
   * trace being a log line nobody reads after a command that just said it worked (issue #7781). A known file type
   * whose handler is absent is not a candidate for sniffing - it is a refusal, and one that has to name the module
   * that supplies the handler, because "Error on parsing source" sent the operator to look at their file.
   */
  @SuppressWarnings("unchecked")
  private static FormatImporter gremlinFormatImporter(final String fileType, final String className) {
    try {
      final Class<FormatImporter> clazz = (Class<FormatImporter>) Class.forName(className);
      return clazz.getConstructor().newInstance();
    } catch (final ClassNotFoundException | InvocationTargetException | InstantiationException | IllegalAccessException |
                   NoSuchMethodException | ClassCastException e) {
      // ClassCastException too: the cast above is unchecked, so a class that RESOLVES but is not a FormatImporter -
      // a gremlin module whose version does not match this one - would otherwise escape as a raw cast failure naming
      // neither the format nor the module, which is the exact shape of failure this method exists to replace.
      throw new ImportException(
          "Cannot import a '" + fileType + "' source: its importer is provided by the optional arcadedb-gremlin module, "
              + "which is not available on this classpath", e);
    }
  }

  /**
   * The content sniffing that follows {@link #analyzeChar}: comments are skipped, then the first line is read for a
   * separator to decide between the delimited-text formats.
   *
   * @param userDelimiter the delimiter the user supplied for this entity, or null - a detected one yields to it
   */
  private FormatImporter analyzeText(final Parser parser, final ImporterSettings settings, final ConsoleLogger logger,
      final String userDelimiter, final String sourceUrl) throws IOException {
    FormatImporter format = null;

    // SKIP THE LEADING COMMENT LINES, '#' AND '//' ALIKE. THIS USED TO BE TWO LOOPS THAT BETWEEN THEM SKIPPED
    // NOTHING: skipLine() LEFT THE PARSER ON THE '\n' THAT ENDED THE COMMENT, SO BOTH THE LOOP CONDITION AND THE
    // analyzeChar() CALL INSIDE IT SAW '\n' - NEITHER CAN MATCH ONE - AND THE LOOP GAVE UP AFTER A SINGLE PASS,
    // WHILE THE parser.reset() BETWEEN THEM PUT THE ONE LINE IT HAD CONSUMED BACK ANYWAY. A '#'-COMMENTED SOURCE
    // WAS THEREFORE SNIFFED ON ITS COMMENT: THE COMMENT'S OWN SPACES BECAME THE DELIMITER CANDIDATES AND AN
    // N-TRIPLES FILE WAS IMPORTED AS CSV (ISSUE #7347)
    int commentLines = 0;
    while (parser.isAvailable() && isCommentLineStart(parser)) {
      skipLine(parser);
      ++commentLines;
    }

    if (commentLines > 0) {
      // THE FIRST DATA LINE IS REACHABLE BY THE FIRST-CHARACTER DISPATCH ONLY HERE: THE CALL getSchema() MADE RAN ON
      // THE COMMENT'S OWN FIRST CHARACTER AND COULD ONLY RETURN NULL
      format = analyzeChar(parser, settings, userDelimiter);
      if (format != null) {
        logger.logLine(1, "Recognized format %s", format.getFormat());
        return format;
      }
    }

    // A JSON OR XML DOCUMENT THAT OPENS WITH WHITESPACE - A BLANK LINE, AN INDENTATION, A BYTE ORDER MARK - AFTER ITS COMMENTS
    // IF IT HAS ANY. THE FIRST-CHARACTER DISPATCH NEVER RECOGNISED IT (ISSUES #10754, #11311). analyzeChar() LEAVES A PARSER IT
    // RETURNED NULL FOR ON THE SAME CHARACTER WHEN THAT CHARACTER IS WHITESPACE, SO THIS READS ON FROM THERE WITHOUT A
    // REWIND. A BYTE ORDER MARK MAY PRECEDE AN XML DECLARATION AND WHITESPACE ANY ROOT ELEMENT; WHITESPACE BEFORE A DECLARATION
    // IS MALFORMED, AND THE XML LOAD SAYS SO RATHER THAN READING THE LINES AS DELIMITED TEXT
    if (!parser.isBeforeFirstChar() && !parser.isEndOfStream() && isJsonWhitespace(parser.getCurrentChar())
        && skipJsonWhitespace(parser) && (parser.getCurrentChar() == '{' || parser.getCurrentChar() == '['
        || parser.getCurrentChar() == '<')) {
      format = analyzeChar(parser, settings, userDelimiter);
      if (format != null) {
        logger.logLine(1, "Recognized format %s", format.getFormat());
        return format;
      }
    }

    // THE EXTENSION DOES NOT SHORT-CIRCUIT JSON AND XML THE WAY IT DOES csv/jsonl: A .json FILE MAY HOLD A NEO4J OR
    // ORIENTDB EXPORT, WHICH ONLY THE CONTENT TELLS APART. BUT IT STILL RULES OUT DELIMITED TEXT: A .json OR .xml SOURCE
    // THAT REACHED THIS POINT, ITS COMMENTS SKIPPED, IS ONE THE DISPATCH COULD NOT PLACE, AND DECLARING IT CSV IMPORTED
    // ITS WHOLE CONTENT AS ONE HEADER ROW, CREATED NOTHING AND REPORTED SUCCESS (ISSUE #10754)
    final String extension = sourceUrl != null ? getFormatFromExtension(sourceUrl).toLowerCase(Locale.ENGLISH) : "";
    if ("json".equals(extension) || "xml".equals(extension)) {
      // AN XML DOCUMENT THE DISPATCH DID NOT PLACE BECAUSE ITS FIRST LINE CARRIES TEXT BETWEEN ITS TAGS, OR BECAUSE IT
      // OPENS WITH WHITESPACE, IS STILL XML WHEN ITS EXTENSION SAYS SO
      if ("xml".equals(extension) && firstSignificantChar(parser, commentLines) == '<') {
        format = new XMLImporterFormat();
        logger.logLine(1, "Recognized format %s", format.getFormat());
        return format;
      }
      throw new ImportException("Cannot determine the format of the source '" + UrlRedaction.redact(sourceUrl)
          + "': its extension is ." + extension
          + " but its content does not begin like " + extension.toUpperCase(Locale.ENGLISH)
          + ". Set the file type explicitly (-fileType or -documentsFileType) if the content is right");
    }

    // analyzeChar() CONSUMES THE LINE IT SNIFFS - THE CALL ABOVE AND THE ONE getSchema() MADE BOTH DO - AND THE
    // SEPARATOR SCAN BELOW HAS TO SEE THAT SAME LINE. parser.reset() IS THE ONLY WAY BACK AND IT REWINDS TO THE HEAD
    // OF THE SOURCE, COMMENTS INCLUDED, SO THEY ARE STEPPED OVER AGAIN
    parser.reset();
    for (int i = 0; i < commentLines; ++i)
      skipLine(parser);

    try {
      // CHECK FOR CSV-LIKE FILES
      final Map<Character, AtomicInteger> candidateSeparators = new HashMap<>();

      final String line = readLine(parser);
      for (int i = 0; i < line.length(); ++i) {
        final char c = line.charAt(i);

        if (isSeparator(c)) {
          final AtomicInteger sep = candidateSeparators.get(c);
          if (sep == null) {
            candidateSeparators.put(c, new AtomicInteger(1));
          } else
            sep.incrementAndGet();
        }
      }

      if (!candidateSeparators.isEmpty()) {
        final ArrayList<Map.Entry<Character, AtomicInteger>> list = new ArrayList(candidateSeparators.entrySet());
        list.sort((o1, o2) -> {
          if (o1.getValue().get() == o2.getValue().get())
            return 0;
          return o1.getValue().get() < o2.getValue().get() ? 1 : -1;
        });

        final Map.Entry<Character, AtomicInteger> bestSeparator = list.getFirst();

        // A DELIMITER THE USER SUPPLIED SETTLES THE QUESTION THE SNIFFING IS ASKING: THE FILE IS DELIMITED TEXT WITH
        // THAT DELIMITER, SO THE SPACE-SEPARATED VECTOR FORMATS ARE NOT A CANDIDATE HOWEVER MANY SPACES THE FIRST LINE
        // CARRIES INSIDE ITS VALUES (ISSUE #6946)
        if (bestSeparator.getKey() == ' ' && userDelimiter == null) {
          // CHECK IF IS A VECTOR EMBEDDING TEXT FILE
          // THE SECOND LINE IS THE NEXT ONE THAT HAS CONTENT: THE IMPORTER SKIPS BLANK LINES, SO A BLANK ONE RIGHT AFTER THE
          // HEADER (ISSUE #12772) MUST NOT HIDE THE FIRST EMBEDDING FROM THE SNIFFING
          String line2;
          do {
            line2 = parser.isAvailable() ? readLine(parser) : "";
          } while (line2.isBlank() && parser.isAvailable());

          // COUNTED THE WAY THE IMPORTER SPLITS A ROW: A LEADING, DOUBLED OR TRAILING SEPARATOR IS NO FIELD. String.split(" ")
          // KEPT THE EMPTY ONES, SO "2  3" WAS NO WORD2VEC HEADER AND TWO GLOVE ROWS SPACED DIFFERENTLY FELL BACK TO CSV
          final int fields1 = countSpaceSeparatedTokens(line);
          final int fields2 = countSpaceSeparatedTokens(line2);

          if (fields1 == 2 && fields2 > 2)
            format = new Word2VecImporterFormat();
          else if (fields1 == fields2)
            format = new GloVeImporterFormat();
        }

        if (format == null) {
          LogManager.instance()
              .log(this, Level.INFO, "Best separator candidate='%s' (all candidates=%s)", bestSeparator.getKey(), list);
          format = new CSVImporterFormat(resolveDelimiter(userDelimiter, bestSeparator.getKey()));
        }
      }

    } finally {
      if (format != null)
        logger.logLine(1, "Recognized format %s", format.getFormat());
    }

    if (format != null)
      return format;

    // UNKNOWN
    throw new ImportException("Cannot determine the file type. If it is a CSV file, please specify the header via settings");
  }

  /**
   * The number of non-empty space-separated tokens of {@code line}, which is how the text embeddings importer reads a row
   * (issue #12772): a leading, doubled or trailing separator is no token, and neither is the carriage return of a CRLF line
   * ending. Counted in place, no array of substrings is built.
   */
  static int countSpaceSeparatedTokens(final CharSequence line) {
    int tokens = 0;
    boolean insideToken = false;
    for (int i = 0; i < line.length(); ++i) {
      final char c = line.charAt(i);
      if (c == ' ' || c == '\r')
        insideToken = false;
      else if (!insideToken) {
        insideToken = true;
        ++tokens;
      }
    }
    return tokens;
  }

  /**
   * The character separating the terms of an RDF triple line, or {@code 0} when {@code line} is not one
   * (issue #7346).
   * <p>
   * The line is recognised by its SHAPE. The grammar the four private helpers below implement between them,
   * in one place:
   * <pre>
   *   statement := subject SEP predicate SEP object (SEP '.')?
   *   subject   := IRI | blank
   *   predicate := IRI
   *   object    := IRI | blank | literal
   *   IRI       := '&lt;' (any char N-Triples permits in an IRI)+ '&gt;'
   *   blank     := "_:" [A-Za-z0-9_-]+
   *   literal   := '"' (escaped char | any char but '"')* '"' ( '@' langTag | "^^" IRI )?
   *   SEP       := one or more of ONE character from {@link #isTermSeparator}
   * </pre>
   * The whole line has to be consumed by it, so an XML element or a delimited-text row cannot satisfy it.
   * <p>
   * What it replaces was "collect every character outside {@code <...>} and require them all to be equal", whose
   * loop bound of {@code size() - 1} tolerated exactly one trailing character - the {@code .} of a canonical
   * triple. Both reported failures follow from that single tolerated character: a CRLF line ending adds a second
   * one, and a literal object puts every character of its own text outside the brackets. Both fell through to the
   * CSV fallback, which reported a {@code NumberFormatException} about an IRI.
   * <p>
   * The separator is RETURNED rather than assumed, because it is also the source's field delimiter:
   * {@link RDFImporterFormat} inherits {@link com.arcadedb.integration.importer.format.CSVImporterFormat}'s parser
   * construction, whose fallback is a comma (issue #7315). It must be the SAME character in both gaps, which is
   * what the old uniqueness test was really testing, and it is taken from {@link #isTermSeparator}'s set rather
   * than fixed to whitespace: a comma- or semicolon-separated triple file was accepted before this change and
   * still is.
   */
  static char nTriplesSeparator(final CharSequence line) {
    final int end = endOfContent(line);
    if (end == 0)
      return 0;

    final int subjectEnd = endOfSubjectOrObject(line, 0, end, false);
    if (subjectEnd <= 0 || subjectEnd >= end)
      return 0;

    final char separator = line.charAt(subjectEnd);
    if (!isTermSeparator(separator))
      return 0;

    final int predicateEnd = endOfIri(line, skipRunOf(line, subjectEnd, end, separator), end);
    if (predicateEnd < 0 || predicateEnd >= end || line.charAt(predicateEnd) != separator)
      return 0;

    int pos = endOfSubjectOrObject(line, skipRunOf(line, predicateEnd, end, separator), end, true);
    if (pos < 0)
      return 0;

    // The terminating '.' is optional: the detection this replaces accepted a file without one, and three terms
    // are already unambiguous. What is not optional is that nothing else follows it.
    if (pos < end) {
      if (line.charAt(pos) != separator)
        return 0;
      pos = skipRunOf(line, pos, end, separator);
      if (pos >= end || line.charAt(pos) != '.')
        return 0;
      ++pos;
    }

    return pos == end ? separator : 0;
  }

  /**
   * Whether the line opens with a subject term and an IRI predicate, i.e. it is an RDF statement whatever went
   * wrong after them. Used only to phrase the diagnostic that the CSV fallback cannot phrase for itself.
   */
  static boolean looksLikeRdfStatementStart(final CharSequence line) {
    final int end = endOfContent(line);
    final int subjectEnd = endOfSubjectOrObject(line, 0, end, false);
    if (subjectEnd <= 0 || subjectEnd >= end || !isTermSeparator(line.charAt(subjectEnd)))
      return false;
    return endOfIri(line, skipRunOf(line, subjectEnd, end, line.charAt(subjectEnd)), end) > 0;
  }

  /**
   * The characters that may stand between two terms, which are also the ones an RDF file is plausibly delimited
   * by. Deliberately not the full {@link #isSeparator} set: {@code _} opens a blank node and {@code -} belongs
   * inside a language tag, so either would be ambiguous with the term that follows, and {@code .} is the
   * statement terminator.
   */
  private static boolean isTermSeparator(final char c) {
    return c == ' ' || c == '\t' || c == ',' || c == ';' || c == '|';
  }

  /**
   * The length of {@code line} with its trailing whitespace removed - the {@code \r} of a CRLF line ending above
   * all, which the parser leaves on the line because it splits on {@code \n} alone.
   */
  private static int endOfContent(final CharSequence line) {
    int end = line.length();
    while (end > 0 && (line.charAt(end - 1) == ' ' || line.charAt(end - 1) == '\t' || line.charAt(end - 1) == '\r'))
      --end;
    return end;
  }

  /** The first index after the run of {@code separator} starting at {@code from}. */
  private static int skipRunOf(final CharSequence line, final int from, final int end, final char separator) {
    int pos = from;
    while (pos < end && line.charAt(pos) == separator)
      ++pos;
    return pos;
  }

  /**
   * The index just past an {@code <IRI>} starting at {@code pos}, or {@code -1}. The characters refused inside the
   * brackets are the ones N-Triples itself forbids there, which is what keeps an XML tag - {@code <a>} followed by
   * text and {@code </a>} - from passing as a predicate. A backslash is refused too, unless it begins a complete
   * {@code \}{@code u} (4 hexadecimal digits) or {@code \}{@code U} (8) escape, the one escape N-Triples allows in an IRI and
   * the one {@link RDFImporterFormat} decodes: refusing it left a file whose
   * first statement has one to the delimited-text reading (issue #12049).
   */
  private static int endOfIri(final CharSequence line, final int pos, final int end) {
    if (pos >= end || line.charAt(pos) != '<')
      return -1;
    for (int i = pos + 1; i < end; ++i) {
      final char c = line.charAt(i);
      if (c == '>')
        return i > pos + 1 ? i + 1 : -1;
      if (c == '\\') {
        final char kind = i + 1 < end ? line.charAt(i + 1) : 0;
        final int digits = kind == 'u' ? 4 : kind == 'U' ? 8 : 0;
        // THE DIGITS AND THEN THE CLOSING '>' STILL HAVE TO FIT BEFORE THE END OF THE LINE
        if (digits == 0 || i + 1 + digits >= end)
          return -1;
        for (int d = i + 2; d <= i + 1 + digits; ++d)
          if (!isAsciiHexDigit(line.charAt(d)))
            return -1;
        i += 1 + digits;
      } else if (c <= ' ' || c == '<' || c == '"' || c == '{' || c == '}' || c == '|' || c == '^' || c == '`')
        return -1;
    }
    return -1;
  }

  private static boolean isAsciiHexDigit(final char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
  }

  /** The index just past a {@code _:blank} node label starting at {@code pos}, or {@code -1}. */
  private static int endOfBlankNode(final CharSequence line, final int pos, final int end) {
    if (pos + 2 >= end || line.charAt(pos) != '_' || line.charAt(pos + 1) != ':')
      return -1;
    int i = pos + 2;
    while (i < end && (Character.isLetterOrDigit(line.charAt(i)) || line.charAt(i) == '_' || line.charAt(i) == '-'))
      ++i;
    return i > pos + 2 ? i : -1;
  }

  /**
   * The index just past a term starting at {@code pos}, or {@code -1}. An {@code <IRI>} and a {@code _:blank} node
   * are terms in both positions; a quoted literal is one only as an object, which is the single difference between
   * the two roles and the reason they share this method.
   */
  private static int endOfSubjectOrObject(final CharSequence line, final int pos, final int end,
      final boolean literalAllowed) {
    final int iri = endOfIri(line, pos, end);
    if (iri > 0)
      return iri;
    final int blank = endOfBlankNode(line, pos, end);
    if (blank > 0)
      return blank;
    return literalAllowed ? endOfLiteral(line, pos, end) : -1;
  }

  /**
   * The index just past a {@code "quoted literal"} and its optional {@code @lang} or {@code ^^<datatype>} suffix,
   * or {@code -1}. A backslash escapes the next character, so an embedded {@code \"} does not close the literal.
   */
  private static int endOfLiteral(final CharSequence line, final int pos, final int end) {
    if (pos >= end || line.charAt(pos) != '"')
      return -1;

    int i = pos + 1;
    while (i < end) {
      final char c = line.charAt(i);
      if (c == '\\') {
        i += 2;
        continue;
      }
      if (c == '"')
        break;
      ++i;
    }
    if (i >= end)
      return -1;

    int after = i + 1;
    if (after < end && line.charAt(after) == '@') {
      int tag = after + 1;
      while (tag < end && (Character.isLetterOrDigit(line.charAt(tag)) || line.charAt(tag) == '-'))
        ++tag;
      return tag > after + 1 ? tag : -1;
    }
    if (after + 1 < end && line.charAt(after) == '^' && line.charAt(after + 1) == '^')
      return endOfIri(line, after + 2, end);
    return after;
  }

  private boolean isSeparator(final char c) {
    // ';' IS THE OTHER MAINSTREAM CSV DELIMITER (LOCALES WHERE ',' IS THE DECIMAL SEPARATOR). WITHOUT IT, A
    // SEMICOLON-SEPARATED FILE WHOSE EXTENSION ISN'T ".csv" PRODUCED NO CANDIDATE AT ALL AND THE IMPORT DIED WITH
    // "Cannot determine the file type" (ISSUE #6811)
    return c == ' ' || c == '\t' || c == ',' || c == ';' || c == '|' || c == '-' || c == '_';
  }

  private String getFileTypeByExtension(final String fileName) {
    return switch (getFormatFromExtension(fileName)) {
      case "csv" -> "csv";
      case "graphml" -> "graphml";
      case "graphson" -> "graphson";
      case "jsonl" -> "jsonl";
      default -> null;
    };
  }

  /**
   * What counts as a leading comment line, in ONE place: a {@code #}, or the first {@code /} of a {@code //}.
   * <p>
   * Content sniffing and the row loops have to agree about it exactly, or a line the sniffer skipped arrives as
   * data - a bogus edge for RDF, a bogus header for CSV - and the two work on different abstractions (the
   * character-oriented {@link Parser} here, a {@code PushbackReader} in
   * {@link com.arcadedb.integration.importer.format.CSVImporterFormat#sourceReader}), so the LOOPS cannot be
   * shared even though the rule must be (issue #7347).
   *
   * @param second the character after {@code first}, or {@code 0} when there is none. Only consulted when
   *               {@code first} is a {@code /}, so a caller with one character in hand can pass {@code 0}.
   */
  public static boolean isCommentLineStart(final char first, final char second) {
    return first == '#' || (first == '/' && second == '/');
  }

  /**
   * Whether the parser's CURRENT character opens a comment line. The second character is PEEKED rather than read,
   * and only when it can matter, so a data line that merely begins with a single {@code /} keeps its first
   * character and is sniffed whole (issue #7347).
   */
  private static boolean isCommentLineStart(final Parser parser) throws IOException {
    if (parser.isBeforeFirstChar())
      // NOTHING HAS BEEN READ, SO THERE IS NO CURRENT CHARACTER TO JUDGE. THE PLACEHOLDER getCurrentChar() ANSWERS
      // IS 0, WHICH OPENS NEITHER COMMENT FORM, SO THIS IS THE SAME ANSWER SPELLED HONESTLY RATHER THAN A CHANGE -
      // AND IT KEEPS THE "0 MEANS NOTHING YET" READING OUT OF A SECOND PLACE (ISSUE #7501)
      return false;

    final char first = parser.getCurrentChar();
    return isCommentLineStart(first, first == '/' ? parser.peekChar() : 0);
  }

  private static void skipLine(final Parser parser) throws IOException {
    readLine(parser);
  }

  /**
   * Reads from the parser's CURRENT character INCLUSIVE to the end of the line, WITHOUT the line terminator, and
   * leaves the parser on the first character of the NEXT line.
   * <p>
   * That trailing step is the whole of issue #7347: what this replaces stopped on the {@code '\n'} that ended the
   * line, so every caller that went on to look at {@code getCurrentChar()} - the comment loops in
   * {@link #analyzeText} and the {@link #analyzeChar} dispatch they call - was looking at a newline rather than at
   * the first character of the line they had just uncovered.
   * <p>
   * A parser that has read nothing yet ({@link Parser#isBeforeFirstChar()}) starts from the first character of the
   * source. That question is asked of the PARSER and not of {@code getCurrentChar()}, which answers {@code 0} both
   * for "nothing read yet" and for a NUL the source really carries: testing the character value dropped a genuine
   * leading NUL and worked on a line one character shorter than the source (issue #7501).
   * <p>
   * Package-private and static for direct unit testing: this is where the sentinel collision lived, and the line it
   * returns reaches the separator scan and {@link #analyzeChar} rather than any caller outside this class.
   */
  static String readLine(final Parser parser) throws IOException {
    final char first = parser.getCurrentChar();
    if (first == '\n') {
      // AN EMPTY LINE: THE PARSER IS ALREADY ON ITS TERMINATOR
      if (parser.isAvailable())
        parser.nextChar();
      return "";
    }

    final StringBuilder line = new StringBuilder(128);
    // THE isEndOfStream() HALF IS DEFENCE, NOT A LIVE CASE: EVERY nextChar() IN THIS CLASS IS GUARDED BY AN
    // isAvailable(), SO first IS A REAL CHARACTER WHENEVER THE PARSER HAS READ ANYTHING. IT IS KEPT BECAUSE THE
    // COST OF A FUTURE CALLER LOSING THAT GUARD IS Parser.END_OF_STREAM SILENTLY BECOMING THE FIRST CHARACTER OF A
    // SNIFFED LINE
    if (!parser.isBeforeFirstChar() && !parser.isEndOfStream())
      line.append(first);

    boolean terminated = false;
    while (parser.isAvailable()) {
      if (parser.nextChar() == '\n') {
        terminated = true;
        break;
      }
      line.append(parser.getCurrentChar());
    }

    // A LINE THE SOURCE ENDED WITHOUT TERMINATING LEAVES THE PARSER WHERE IT IS: THERE IS NO NEXT LINE TO STEP ONTO,
    // AND isAvailable() IS ALREADY FALSE FOR EVERY CALLER THAT ASKS
    if (terminated && parser.isAvailable())
      parser.nextChar();

    return line.toString();
  }

  /**
   * The first-character dispatch: {@code <} opens either an RDF triple line or XML, {@code _} can only open an
   * N-Triples blank-node subject, <code>{</code> opens JSON.
   *
   * @param userDelimiter the delimiter the user supplied for this entity, or null - a detected one yields to it, the
   *                      same way {@link #analyzeText} treats its own guess
   */
  private FormatImporter analyzeChar(final Parser parser, final ImporterSettings settings, final String userDelimiter)
      throws IOException {
    char currentChar = parser.getCurrentChar();
    if (currentChar == '<' || currentChar == '_') {
      // READ THE FIRST LINE, COUNTING THE CHARACTERS THAT FALL OUTSIDE <...> - WHICH IS ALL THE XML ARM BELOW
      // NEEDS. THE LINE ITSELF IS KEPT TOO, BECAUSE THE RDF ARM DECIDES ON THE SHAPE OF THE WHOLE STATEMENT AND
      // NOT ON THE CHARACTERS BETWEEN ITS TERMS.
      // THE OPEN/CLOSE TAG COUNTERS THAT USED TO BE KEPT HERE WERE READ BY ONE CONDITION ONLY - THE RDF ARM'S
      // `beginTag == endTag` - AND THE SHAPE TEST THAT REPLACED IT DOES NOT NEED THEM: A LINE WITH UNBALANCED
      // BRACKETS FAILS `endOfIri` ANYWAY, AND STRICTLY, SINCE THE COUNTS BALANCE FOR AN XML ELEMENT TOO
      boolean insideTag = currentChar == '<';
      long outsideTags = 0;
      final StringBuilder line = new StringBuilder(128).append(currentChar);
      while (parser.isAvailable() && parser.nextChar() != '\n') {
        final char c = parser.getCurrentChar();
        line.append(c);

        if (insideTag) {
          if (c == '>')
            insideTag = false;
        } else {
          if (c == '<')
            insideTag = true;
          else
            ++outsideTags;
        }
      }

      // RDF. RECOGNISED BY THE SHAPE OF THE STATEMENT - subject predicate object [.] - AND NO LONGER BY "EVERY
      // CHARACTER OUTSIDE THE ANGLE BRACKETS IS THE SAME ONE", WHICH TOLERATED EXACTLY ONE TRAILING CHARACTER AND SO
      // REJECTED TWO CANONICAL FORMS: A CRLF LINE ENDING (THE '\r' IS A SECOND ONE) AND ANY LITERAL OBJECT (EVERY
      // CHARACTER OF IT IS OUTSIDE THE BRACKETS). BOTH FELL THROUGH TO THE CSV FALLBACK AND DIED ON A
      // NumberFormatException ABOUT AN IRI (ISSUE #7346). THE SHAPE TEST IS STRICTER THAN THE UNIQUENESS ONE, NOT
      // LOOSER: IT REQUIRES TWO IRI-SHAPED TERMS WHERE THE OLD ONE REQUIRED ONLY MATCHING '<' AND '>' COUNTS.
      // THE SEPARATOR IS TAKEN FROM BETWEEN THE SUBJECT AND THE PREDICATE AND HANDED TO THE FORMAT, WHICH INHERITS
      // CSVImporterFormat'S PARSER CONSTRUCTION AND WOULD OTHERWISE FALL BACK TO A COMMA (ISSUE #7315). PER-FORMAT
      // AND NOT THROUGH settings.options, WHICH ONE IMPORT SHARES ACROSS ITS DOCUMENTS, VERTICES AND EDGES FILES -
      // WRITING IT THERE IS WHAT LEAKED IT INTO THE NEXT CSV ENTITY (ISSUE #6946).
      // THE KEY PROPERTY TRAVELS THE SAME WAY AND FOR BOTH OF THE SAME REASONS: settings.typeIdProperty = "id" USED
      // TO BE ASSIGNED HERE UNCONDITIONALLY, WHICH DISCARDED AN EXPLICIT -typeIdProperty AND THEN OUTLIVED THE RDF
      // SOURCE IT HAD BEEN DECIDED FOR, DRIVING THE PROPERTY AND UNIQUE-INDEX AUTO-CREATION OF THE NEXT ENTITY
      // (ISSUE #7891)
      final char separator = nTriplesSeparator(line);
      if (separator != 0)
        return new RDFImporterFormat(resolveDelimiter(userDelimiter, separator),
            resolveTypeIdProperty(settings.typeIdProperty));

      // A LINE THAT OPENS WITH TWO IRI TERMS AND IS STILL NOT A TRIPLE IS AN RDF FILE THIS METHOD CANNOT PLACE.
      // SAYING SO HERE IS THE ONLY PLACE IT CAN BE SAID: THE CSV FALLBACK BELOW REPORTS A NumberFormatException
      // ABOUT AN IRI, WHICH NAMES NEITHER RDF NOR THE -delimiter WORKAROUND (ISSUE #7346)
      if (looksLikeRdfStatementStart(line))
        LogManager.instance().log(this, Level.WARNING,
            "The source's first line begins with two RDF terms but is not a well-formed N-Triples statement, so it is "
                + "analyzed as delimited text and a term may be reported as an unparseable number. Check the line for a "
                + "malformed object or terminator, or set the field delimiter explicitly with -delimiter: %s",
            line.length() > 200 ? line.substring(0, 200) + "..." : line.toString());

      if (currentChar == '<') {
        // AN .xml EXTENSION ASKS FOR THE DOCUMENT AS XML, WHICH AN XHTML PAGE IS
        if (isHtmlPage(line) && !"xml".equalsIgnoreCase(getFormatFromExtension(url)))
          throw htmlPageRefusal();

        // THE COUNT ALONE SENT A MINIFIED DOCUMENT TO THE CSV SNIFFING, WHICH IMPORTED IT AS ONE HEADER ROW (ISSUE #11311)
        if (outsideTags <= 1 || isXmlFirstLine(line))
          return new XMLImporterFormat();
      }

    } else if (currentChar == '{') {

      final StringBuilder buffer = new StringBuilder();

      for (int i = 0; i < 1024 && parser.isAvailable(); ++i) {
        currentChar = parser.nextChar();
        if (currentChar == '}')
          break;

        buffer.append(currentChar);
      }

      if (buffer.toString().startsWith("\"info\":{\"name\":\""))
        return new OrientDBImporterFormat();
      else if (buffer.toString().startsWith("\"type\":\"node\",\"id\":\""))
        return new Neo4jImporterFormat();
      else if (JsonlImporterFormat.opensExportHeader(buffer))
        // AN ARCADEDB EXPORT, WHATEVER ITS NAME. ONLY THE .jsonl EXTENSION USED TO ROUTE IT HERE, SO AN EXPORT WRITTEN AS
        // backup.tgz WAS READ AS JSON: ITS HEADER LINE BECAME ONE DOCUMENT AND EVERY RECORD AFTER IT WAS DROPPED (ISSUE #11729)
        return new JsonlImporterFormat();

      return new JSONImporterFormat();

    } else if (currentChar == '[') {
      // A JSON DOCUMENT WHOSE TOP LEVEL IS AN ARRAY. IT WAS NOT RECOGNISED AT ALL: THE TEXT SNIFFING FOUND THE COMMAS
      // BETWEEN ITS VALUES AND DECLARED IT CSV, SO THE WHOLE ARRAY BECAME ONE HEADER ROW AND THE IMPORT CREATED NOTHING
      // AND REPORTED SUCCESS (ISSUE #10754). THE NEXT SIGNIFICANT CHARACTER DECIDES, AS THE START OF A JSON VALUE: AN
      // OBJECT, AN ARRAY, A STRING, A NUMBER, ONE OF THE LITERALS true/false/null, OR THE END OF AN EMPTY ARRAY. AN ARRAY
      // OF SCALARS IS JSON TOO, AND REACHES THE JSON IMPORTER TO BE REFUSED THERE BY POSITION RATHER THAN BE READ AS
      // DELIMITED TEXT. A DELIMITED-TEXT HEADER THAT MERELY OPENS WITH '[' - "[id],[name]" - IS LEFT TO THE SNIFFING
      // THAT FOLLOWS. THE WHITESPACE BETWEEN IS SKIPPED WHATEVER ITS LENGTH, AS A JSON PARSER WOULD
      if (parser.isAvailable()) {
        parser.nextChar();
        if (skipJsonWhitespace(parser) && isJsonValueStart(parser))
          return new JSONImporterFormat();
      }
    }

    return null;
  }

  protected void parseParameters(final String[] args) {
    for (int i = 0; i < args.length - 1; i += 2)
      parseParameter(args[i], args[i + 1]);

    if (url == null)
      throw new IllegalArgumentException("Missing URL");
  }

  protected void parseParameter(final String name, final String value) {
    if ("url".equals(name))
      url = value;
    else if ("analyzeLimitBytes".equals(name))
      limitBytes = FileUtils.getSizeAsNumber(value);
    else if ("analyzeLimitEntries".equals(name))
      limitEntries = Long.parseLong(value);
    else
      throw new IllegalArgumentException("Invalid setting '" + name + "'");
  }

  private Source getSourceFromContent(final InputStream in, final long totalSize, final String resource,
      final com.arcadedb.utility.Callable<Void, Source> resetCallback, final Callable<Void> closeCallback) throws IOException {
    try {
      in.mark(0);

      final ZipInputStream zip = new ZipInputStream(in);
      final ZipEntry entry = zip.getNextEntry();
      if (entry != null) {
        // ZIPPED FILE
        if (resource != null)
          // SEARCH FOR THE RIGHT ENTRY
          seekZipEntry(zip, entry, resource);
        else
          // THE FIRST ENTRY THAT IS A FILE: A DIRECTORY ENTRY HAS NO CONTENT, AND THE ARCHIVE OF A FOLDER (zip -r) STARTS WITH ONE
          skipDirectoryEntries(zip, entry);

        return new Source(url, zip, totalSize, true, resetCallback, closeCallback);
      }

      in.reset();
      in.mark(in.available());

      try {
        final GZIPInputStream gzip = new GZIPInputStream(in, 8192);
        return new Source(url, gzip, totalSize, true, resetCallback, closeCallback);
      } catch (final IOException e) {
        // NOT GZIP
      }

      in.reset();

      // ANALYZE THE INPUT AS TEXT
      return new Source(url, in, totalSize, false, resetCallback, closeCallback);

    } catch (final IOException | RuntimeException e) {
      // NO Source REACHES THE CALLER, SO NO SCOPE OWNS WHAT WAS OPENED FOR IT: A ZIP WITHOUT THE REQUESTED ENTRY LEFT THE FILE
      // OPEN, OR THE REMOTE CONNECTION CONNECTED (ISSUE #10772)
      try {
        in.close();
      } catch (final IOException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      try {
        closeCallback.call();
      } catch (final Exception callbackFailure) {
        e.addSuppressed(callbackFailure);
      }
      throw e;
    }
  }

  /**
   * Positions a freshly opened {@link ZipInputStream} exactly the way {@link #getSourceFromContent} positioned the
   * original one: on the entry named {@code resource}, or on the first entry that is not a directory when no resource
   * was requested. The reset callbacks used to call {@code getNextEntry()} on the <b>old</b>, already closed stream
   * instead, so the new one was left with no current entry - and a {@link ZipInputStream} with no current entry reads
   * as an empty file rather than failing, which turned every ZIP import into a silent "0 records imported, completed"
   * (issue #6810).
   */
  private static void positionZipStream(final ZipInputStream zip, final String resource) throws IOException {
    final ZipEntry entry = zip.getNextEntry();
    if (resource != null)
      seekZipEntry(zip, entry, resource);
    else
      skipDirectoryEntries(zip, entry);
  }

  /**
   * Opens {@code in} as the ZIP stream a reset replaces the consumed one with, positioned by {@link #positionZipStream}.
   * The positioning reads the archive, so it can fail (the archive changed since the first read, the requested entry is
   * gone, the remote body broke off): the stream is closed before the failure leaves, because the caller has not stored
   * it anywhere yet and nothing else would ever close it.
   */
  private static ZipInputStream reopenZipStream(final InputStream in, final String resource) throws IOException {
    final ZipInputStream zip = new ZipInputStream(in);
    try {
      positionZipStream(zip, resource);
    } catch (final IOException | RuntimeException e) {
      try {
        zip.close();
      } catch (final IOException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
    return zip;
  }

  /**
   * Advances {@code zip} from {@code entry} to the first entry that is not a directory. A {@link ZipInputStream} positioned on a
   * directory entry reads as an empty file, so the import of an archive that starts with one (every {@code zip -r folder}) was refused
   * as "empty" although it holds the file.
   */
  private static void skipDirectoryEntries(final ZipInputStream zip, ZipEntry entry) throws IOException {
    while (entry != null && entry.isDirectory()) {
      zip.closeEntry();
      entry = zip.getNextEntry();
    }
  }

  /**
   * Advances {@code zip} from {@code entry} until the entry named {@code resource} is the current one.
   */
  private static void seekZipEntry(final ZipInputStream zip, ZipEntry entry, final String resource) throws IOException {
    while (entry != null) {
      if (resource.equals(entry.getName()))
        return;

      zip.closeEntry();
      entry = zip.getNextEntry();
    }

    throw new IllegalArgumentException("Resource '" + resource + "' not found");
  }

  private String getFormatFromExtension(String fileName) {
    // EITHER SEPARATOR CONVENTION: THE NAME COMES FROM A CALLER-SUPPLIED -url / -documents / -vertices / -edges
    // VALUE, WHICH ON WINDOWS IS AS LIKELY TO USE '/' AS '\' (ISSUE #7588)
    fileName = FileUtils.getFileNameFromPath(fileName);

    if (fileName.endsWith(".tgz"))
      fileName = fileName.substring(0, fileName.length() - ".tgz".length());
    else if (fileName.endsWith(".gz"))
      fileName = fileName.substring(0, fileName.length() - ".gz".length());
    else if (fileName.endsWith(".zip"))
      fileName = fileName.substring(0, fileName.length() - ".zip".length());

    if (fileName.lastIndexOf('.') > -1)
      fileName = fileName.substring(fileName.lastIndexOf('.') + 1);

    return fileName;
  }
}
