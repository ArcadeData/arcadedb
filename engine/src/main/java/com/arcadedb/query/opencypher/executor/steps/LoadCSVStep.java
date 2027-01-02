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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.LocalOnlyScope;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.opencypher.LoadCSVRowContext;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.security.LocalSourceAccess;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.IPAddressBlocklist;
import com.arcadedb.utility.SafeHttpFetcher;

import java.io.FileInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipInputStream;

/**
 * Execution step for LOAD CSV clause.
 * Reads CSV data from a file or URL and binds each row to a variable.
 * <p>
 * Without WITH HEADERS: each row is a List&lt;String&gt; (access via row[0], row[1], etc.)
 * With WITH HEADERS: each row is a Map&lt;String, Object&gt; (access via row.name or row['name'])
 */
public class LoadCSVStep extends AbstractExecutionStep {
  // Characters of source text after which a batch is handed on, however few rows it holds
  private static final int BATCH_TEXT_LENGTH = 4 * 1024 * 1024;

  private final LoadCSVClause loadCSVClause;
  private final ExpressionEvaluator evaluator;

  public LoadCSVStep(final LoadCSVClause loadCSVClause, final CommandContext context,
      final CypherFunctionFactory functionFactory) {
    super(context);
    this.loadCSVClause = loadCSVClause;
    this.evaluator = new ExpressionEvaluator(functionFactory);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final boolean hasPrevious = prev != null;

    return new ResultSet() {
      private ResultSet prevResults = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      private CsvLineReader currentReader = null;
      private String[] headers = null;
      private Result currentInputRow = null;
      private String currentUrl = null;
      private int currentLineNumber = 0;
      private final WorkGuard guard = WorkGuard.forCommandDeadline(context);
      private final int maxRecordLength = context.getDatabase().getConfiguration()
          .getValueAsInteger(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH);

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (finished)
          return false;
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (prevResults == null) {
          if (hasPrevious) {
            prevResults = prev.syncPull(context, nRecords);
          } else {
            prevResults = new ResultSet() {
              private boolean consumed = false;

              @Override
              public boolean hasNext() {
                return !consumed;
              }

              @Override
              public Result next() {
                if (consumed)
                  throw new NoSuchElementException();
                consumed = true;
                return new ResultInternal();
              }

              @Override
              public void close() {
              }
            };
          }
        }

        long batchTextLength = 0;
        while (buffer.size() < n && batchTextLength < BATCH_TEXT_LENGTH) {
          // Try to read next CSV line from current reader
          if (currentReader != null) {
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              guard.check();
              final String line = readRecord();
              if (line != null) {
                currentLineNumber++;
                if (context.isProfiling())
                  rowCount++;
                final List<String> fields = parseCSVLine(line, loadCSVClause.getFieldTerminator());
                final Object rowValue;
                if (loadCSVClause.isWithHeaders()) {
                  final Map<String, Object> map = new LinkedHashMap<>();
                  for (int i = 0; i < headers.length; i++)
                    map.put(headers[i], i < fields.size() ? fields.get(i) : null);
                  rowValue = map;
                } else {
                  rowValue = fields;
                }
                final ResultInternal result = createOutputRow(currentInputRow, rowValue);
                LoadCSVRowContext.stamp(result, currentUrl, currentLineNumber);
                buffer.add(result);
                // A row with headers holds one entry per header, however short its record is
                batchTextLength += line.length() + (headers != null ? headers.length : 0);
                continue;
              }
              // End of file — close reader and move to next input row
              closeReader();
            } catch (final IOException e) {
              closeReader();
              throw new ExternalResourceException("Error reading CSV file: " + currentUrl, e);
            } catch (final RuntimeException e) {
              // The command deadline and a termination end here too: release the source with the statement
              closeReader();
              throw e;
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }

          // Need a new input row
          if (!prevResults.hasNext()) {
            finished = true;
            break;
          }

          currentInputRow = prevResults.next();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            guard.check();
            final Expression urlExpr = loadCSVClause.getUrlExpression();
            final Object urlValue = evaluator.evaluate(urlExpr, currentInputRow, context);
            // the caller's value, not a server fault: a client error (HTTP 400, issue #12795)
            if (urlValue == null)
              throw new InvalidArgumentException(
                  "LOAD CSV FROM needs a URL, and `" + InvalidArgumentException.quote(urlExpr.getText()) + "` evaluated to null");
            currentUrl = urlValue.toString();
            currentLineNumber = 0;
            currentReader = openReader(currentUrl, context);

            if (loadCSVClause.isWithHeaders()) {
              final String headerLine = readRecord();
              if (headerLine != null) {
                currentLineNumber++;
                final List<String> headerFields = parseCSVLine(headerLine, loadCSVClause.getFieldTerminator());
                headers = headerFields.toArray(new String[0]);
                // A header is the key of a map: one with nothing in it stays the empty name it was
                for (int i = 0; i < headers.length; i++)
                  if (headers[i] == null)
                    headers[i] = "";
              } else {
                // Empty file
                closeReader();
              }
            }
          } catch (final IOException e) {
            closeReader();
            throw new ExternalResourceException("Error opening CSV file: " + currentUrl, e);
          } catch (final RuntimeException e) {
            closeReader();
            throw e;
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      @Override
      public void close() {
        closeReader();
        LoadCSVStep.this.close();
      }

      private String readRecord() throws IOException {
        return readCSVLine(currentReader, loadCSVClause.getFieldTerminator(), maxRecordLength, guard, currentUrl,
            currentLineNumber + 1);
      }

      private void closeReader() {
        if (currentReader != null) {
          try {
            currentReader.close();
          } catch (final IOException ignored) {
          }
          currentReader = null;
        }
      }
    };
  }

  private ResultInternal createOutputRow(final Result inputRow, final Object rowValue) {
    final ResultInternal result = new ResultInternal();
    for (final String prop : inputRow.getPropertyNames())
      result.setProperty(prop, inputRow.getProperty(prop));
    result.setProperty(loadCSVClause.getVariable(), rowValue);
    return result;
  }

  /**
   * Opens a raw InputStream for the given URL string, applying security checks.
   * Supports file:/// URLs, http(s):// URLs, and bare file paths.
   */
  static InputStream openRawInputStream(final String url, final CommandContext context) throws IOException {
    LocalOnlyScope.check("LOAD CSV");
    if (url.startsWith("http://") || url.startsWith("https://"))
      return openRemoteInputStream(url, context);

    // Reading a local file hands the caller the contents of anything the server process can open, with the server's
    // privileges - it escapes the database's data authority onto the host filesystem. That is an administrative
    // capability, so it requires the same privilege as the other local-file-reading statement, IMPORT DATABASE
    // (ImportDatabaseStatement). Without this gate any user who could run a read query could exfiltrate /etc/passwd,
    // key material or application secrets straight through the query response (GHSA-hfp5-6gcp-8c75).
    //
    // In embedded mode (no security configured) this check is a no-op, so applications that legitimately load local
    // CSV files through the embedded API are unaffected. On a server it is layered with the two settings below and
    // with production mode, which already force-disables file access at startup (ArcadeDBServer).
    context.getDatabase().checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SECURITY);

    // File-based URL — check security settings
    final boolean allowFileUrls = context.getDatabase().getConfiguration()
        .getValueAsBoolean(GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS);
    if (!allowFileUrls)
      throw new SecurityException("LOAD CSV file:/// URLs are disabled. Set arcadedb.opencypher.loadCsv.allowFileUrls=true to enable.");

    String filePath;
    if (url.startsWith("file:///"))
      filePath = URI.create(url).getPath();
    else
      filePath = url;

    filePath = resolveAndValidatePath(filePath, context);

    // The same rule as IMPORT DATABASE (LocalSourceAccess): the directories listed in importAllowedLocalPaths confine every user,
    // and with none listed a user that is not the server administrator has no local file. Checked on the path as it will be
    // opened, and before anything is opened, so the answer does not depend on the file being there. The list is a server setting,
    // so it is read from the configuration the command runs with (the server's own, for a command a server runs) and not from
    // the database's: a database the server opens inherits none of the server's configuration, and ALTER DATABASE sets none
    LocalSourceAccess.check("LOAD CSV", filePath,
        context.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS),
        LocalSourceAccess.currentUser(context.getDatabase()));
    return checkingBeforeRead(new FileInputStream(filePath), WorkGuard.forCommandDeadline(context));
  }

  /** A local file is read on the calling thread: checking the guard before each read is what stops it. */
  private static InputStream checkingBeforeRead(final InputStream in, final WorkGuard guard) {
    if (!guard.canAbort())
      return in;

    return new FilterInputStream(in) {
      @Override
      public int read() throws IOException {
        guard.check();
        return super.read();
      }

      @Override
      public int read(final byte[] b, final int off, final int len) throws IOException {
        guard.check();
        return super.read(b, off, len);
      }
    };
  }

  /**
   * Opens a raw InputStream for a remote http(s) URL with Server-Side Request Forgery (SSRF) protection.
   * <p>
   * The target host is resolved to its IP address(es) and every resolved address is checked against the configured
   * block-list ({@link GlobalConfiguration#OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES}); if any address falls inside a
   * blocked range (loopback, private, link-local/cloud-metadata, ...) the request is refused. Redirects are followed
   * manually so that every hop is re-validated the same way, and only http/https schemes are allowed on each hop
   * (a redirect to file://, ftp://, jar://, ... is rejected). Remote access can be disabled entirely with
   * {@link GlobalConfiguration#OPENCYPHER_LOAD_CSV_ALLOW_REMOTE_URLS}.
   * <p>
   * The scheme/address/redirect handling itself lives in {@link SafeHttpFetcher}, shared with the other server-side
   * fetcher of a caller-supplied URL ({@code IMPORT DATABASE}), so the two cannot drift apart - the reason the import
   * path still had an unguarded redirect after this one had been fixed (GHSA-4w2m-77c8-83mw). See that class for the
   * residual DNS-rebinding caveat.
   */
  static InputStream openRemoteInputStream(final String url, final CommandContext context) throws IOException {
    if (!context.getDatabase().getConfiguration().getValueAsBoolean(GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_REMOTE_URLS))
      throw new SecurityException(
          "LOAD CSV remote URLs are disabled. Set arcadedb.opencypher.loadCsv.allowRemoteUrls=true to enable.");

    final IPAddressBlocklist blocklist = IPAddressBlocklist.parse(
        context.getDatabase().getConfiguration().getValueAsString(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES));

    // An empty block-list is the configured opt-out from the address check; scheme and redirect handling still apply.
    // openBody() and not getInputStream(): a source that stops sending mid-stream is bounded by the configured read
    // timeout, with an error naming the setting (#7500), and the fetch ends with the statement's deadline or termination.
    // THE DATABASE'S OWN CONFIGURATION, NOT THE GlobalConfiguration ENUM: BOTH TIMEOUTS ARE SCOPE.SERVER AND A
    // ContextConfiguration NEVER WRITES THROUGH TO THE ENUM, SO A SERVER-CONFIGURED VALUE IS INVISIBLE TO A FETCH
    // THAT READS THE ENUM ALONE (PR #7755 REVIEW) - THE SAME OVERLAY THE BLOCK-LIST ABOVE IS READ FROM
    return SafeHttpFetcher.openBody(url, blocklist.isEmpty() ? null : blocklist::isBlocked, "LOAD CSV",
        context.getDatabase().getConfiguration(), WorkGuard.forCommandDeadline(context));
  }

  /**
   * Resolves a file path against the configured import directory and validates
   * that the resolved path does not escape outside the import directory.
   */
  static String resolveAndValidatePath(final String path, final CommandContext context) throws IOException {
    final String importDir = context.getDatabase().getConfiguration()
        .getValueAsString(GlobalConfiguration.OPENCYPHER_LOAD_CSV_IMPORT_DIRECTORY);

    if (importDir == null || importDir.isEmpty())
      return path; // No restriction

    final Path importDirPath = Path.of(importDir).toAbsolutePath().normalize();
    final Path resolvedPath = importDirPath.resolve(path).normalize().toAbsolutePath();

    if (!resolvedPath.startsWith(importDirPath))
      throw new SecurityException(
          "LOAD CSV path traversal blocked: resolved path '" + resolvedPath + "' is outside import directory '" + importDirPath + "'");

    return resolvedPath.toString();
  }

  /**
   * Opens a line reader for the given URL string, with security checks and compression support.
   * Supports file:/// URLs, http(s):// URLs, and bare file paths.
   * Transparently decompresses .gz and .zip files.
   */
  static CsvLineReader openReader(final String url, final CommandContext context) throws IOException {
    return decompressingReader(url, openRawInputStream(url, context));
  }

  /**
   * Wraps an already-open stream in the decompressor the URL's extension calls for and hands back a reader over
   * it. Split from {@link #openReader} so the failure paths - a corrupt archive header, an archive with no entry
   * - can be driven from a test with a stream whose closing is observable, without a live file or HTTP source.
   * <p>
   * Owns {@code raw} from here on: on every throw it closes what it has built, so a malformed archive costs no
   * file descriptor (issue #7122).
   */
  static CsvLineReader decompressingReader(final String url, final InputStream raw) throws IOException {
    // The decompressing wrappers read (and can reject) the archive header in their own constructor, and the
    // empty-ZIP check below reads the first entry, so this block throws on a malformed archive with the outer
    // stream already open. Nothing further up closes it - the caller only closes the reader it never
    // received - so each such LOAD CSV leaked one file descriptor / socket (issue #7122).
    InputStream is = raw;
    try {
      if (url.endsWith(".gz"))
        is = new GZIPInputStream(raw);
      else if (url.endsWith(".zip")) {
        final ZipInputStream zis = new ZipInputStream(raw);
        is = zis;
        // An archive carrying no entry is an unreadable CSV source, reported as the IOException the caller
        // already handles: thrown as anything else it would bypass the "Error opening CSV file: <url>" arm and
        // surface without the url every other open failure names.
        if (zis.getNextEntry() == null)
          throw new IOException("ZIP file is empty: " + url);
      }

      final CsvLineReader reader = new CsvLineReader(new InputStreamReader(is, StandardCharsets.UTF_8));
      // A byte order mark (Excel, Notepad) is not data: left in, it becomes part of the first header, and it hides the
      // quote that opens the first field (issue #14186)
      reader.skipByteOrderMark();
      return reader;
    } catch (final IOException | RuntimeException e) {
      // Closes the outermost stream built so far, which closes the ones it wraps.
      try {
        is.close();
      } catch (final IOException suppressed) {
        e.addSuppressed(suppressed);
      }
      throw e;
    }
  }

  /**
   * Reads a single CSV record from the reader. A record is one line, unless a quoted field is still open at its end: the
   * following lines then belong to it, up to the one that closes the field. A source that ends inside a quoted field is
   * refused: what follows the quote is not the text of one field (issue #14186). A blank line between two records is no
   * record and is skipped; one inside a quoted field belongs to the field. Every line is scanned once, and the guard is
   * checked after each further line (the caller checks it before the first one). No more of a record than its longest
   * accepted length is ever read into memory.
   *
   * @param maxLength    longest record in characters, on one line or spanning several, zero or less for no limit
   * @param url          the source, named in the error of a record longer than that or never closed
   * @param recordNumber 1-based number of the record being read, named in the same errors
   *
   * @return the record, {@code null} at the end of the source
   */
  static String readCSVLine(final CsvLineReader reader, final String delimiter, final int maxLength, final WorkGuard guard,
      final String url, final int recordNumber) throws IOException {
    final int limit = maxLength > 0 ? maxLength : Integer.MAX_VALUE;
    String firstLine = reader.readLine(limit);
    while (firstLine != null && firstLine.isEmpty()) {
      guard.check();
      firstLine = reader.readLine(limit);
    }
    if (firstLine == null)
      return null;
    if (firstLine.length() > limit)
      throw new ExternalResourceException(
          "Error reading CSV file: " + url + ": record " + recordNumber + " is longer than " + maxLength + " characters. Raise '"
              + GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey() + "' to read it");

    if (!isQuotedFieldOpen(firstLine, delimiter, false))
      return firstLine;

    final StringBuilder record = new StringBuilder(firstLine);
    boolean closed = false;
    String line;
    // What is left of the limit for the next line, after the line break that joins it to the record
    while ((line = reader.readLine(Math.max(0, limit - record.length() - 1))) != null) {
      guard.check();
      if ((long) record.length() + 1 + line.length() > limit)
        throw new ExternalResourceException(
            "Error reading CSV file: " + url + ": record " + recordNumber + " spans lines and is longer than " + maxLength
                + " characters. Check for a quoted field that is not closed, or raise '"
                + GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey() + "'");
      record.append('\n').append(line);
      if (!isQuotedFieldOpen(line, delimiter, true)) {
        closed = true;
        break;
      }
    }
    if (!closed)
      throw new ExternalResourceException(
          "Error reading CSV file: " + url + ": record " + recordNumber + " opens a quoted field that is never closed");
    return record.toString();
  }

  /**
   * Whether a quoted field is still open at the end of {@code line}, read with the rules of {@link #parseCSVLine}: a quote
   * opens a quoted field only where a field starts, and inside one {@code ""} and {@code \"} stand for a quote.
   *
   * @param quoted whether the line starts inside a field opened by an earlier one
   */
  private static boolean isQuotedFieldOpen(final String line, final String delimiter, boolean quoted) {
    final int len = line.length();
    final int delimLen = delimiter.length();
    int i = 0;
    while (i < len) {
      final char c = line.charAt(i);
      if (quoted) {
        if (c == '"') {
          if (i + 1 < len && line.charAt(i + 1) == '"')
            i += 2;
          else {
            quoted = false;
            i++;
            if (line.startsWith(delimiter, i))
              i += delimLen;
          }
        } else if (c == '\\' && i + 1 < len && line.charAt(i + 1) == '"')
          i += 2;
        else
          i++;
      } else if (c == '"') {
        quoted = true;
        i++;
      } else {
        // An unquoted field runs to the next terminator, any quote in it included
        final int next = delimLen > 0 ? line.indexOf(delimiter, i) : -1;
        if (next < 0)
          return false;
        i = next + delimLen;
      }
    }
    return quoted;
  }

  /**
   * Parses a CSV line into fields following RFC 4180 (handles quoted fields with embedded
   * delimiters, newlines, and escaped quotes). Also supports backslash escaping (\").
   * <p>
   * A field with nothing in it is {@code null}, as Neo4j reads it; only a quoted empty field ({@code ""}) is the empty
   * string (issue #14186).
   * <p>
   * {@link #isQuotedFieldOpen} applies the same quoting rules to find where a record ends: change the two together.
   */
  static List<String> parseCSVLine(final String line, final String delimiter) {
    final List<String> fields = new ArrayList<>();
    final int len = line.length();
    final int delimLen = delimiter.length();
    int i = 0;

    while (i <= len) {
      if (i == len) {
        // Trailing delimiter: one more field, with nothing in it
        // (a record shorter than the terminator, such as "" under '|||', cannot end with it)
        if (fields.isEmpty() || (i >= delimLen && line.startsWith(delimiter, i - delimLen)))
          fields.add(null);
        break;
      }

      if (line.charAt(i) == '"') {
        // Quoted field
        final StringBuilder sb = new StringBuilder();
        i++; // Skip opening quote
        while (i < len) {
          if (line.charAt(i) == '"') {
            if (i + 1 < len && line.charAt(i + 1) == '"') {
              sb.append('"');
              i += 2;
            } else {
              i++; // Skip closing quote
              break;
            }
          } else if (line.charAt(i) == '\\' && i + 1 < len && line.charAt(i + 1) == '"') {
            // Backslash escape: \" → "
            sb.append('"');
            i += 2;
          } else {
            sb.append(line.charAt(i));
            i++;
          }
        }
        fields.add(sb.toString());
        // Skip delimiter after quoted field
        if (i < len && line.startsWith(delimiter, i))
          i += delimLen;
      } else {
        // Unquoted field
        final int delimIndex = line.indexOf(delimiter, i);
        if (delimIndex == -1) {
          fields.add(line.substring(i));
          break;
        } else {
          fields.add(delimIndex == i ? null : line.substring(i, delimIndex));
          i = delimIndex + delimLen;
        }
      }
    }

    return fields;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = "  ".repeat(Math.max(0, depth * indent));
    builder.append(ind);
    builder.append("+ LOAD CSV ");
    if (loadCSVClause.isWithHeaders())
      builder.append("WITH HEADERS ");
    builder.append("FROM ");
    builder.append(loadCSVClause.getUrlExpression().getText());
    builder.append(" AS ");
    builder.append(loadCSVClause.getVariable());

    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }

    return builder.toString();
  }
}
