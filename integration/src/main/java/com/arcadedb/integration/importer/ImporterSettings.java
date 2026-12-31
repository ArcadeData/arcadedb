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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.StringUtils;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.logging.Level;

public class ImporterSettings {
  /**
   * Every setting an import reads, which is what {@link #parseParameter} accepts. It used to accept anything, into a free-form
   * map nothing read back, so {@code WITH edge = 'x.csv'} (a typo of {@code edges}) answered OK with the edges missing
   * (issue #11311). {@code ImporterSettingsReadsCensusTest} (census module) holds it to the reads in the compiled classes.
   */
  public static final Set<String> SETTINGS = Set.of(//
      "database", "url", "fileType", "forceDatabaseCreate", "wal", "commitEvery", "parallel", "probeOnly", "onRowError", "mapping",//
      "typeIdProperty", "typeIdUnique", "typeIdType", "trimText", "delimiter", "maxProperties", "maxPropertySize", "maxValueSampling",//
      "analysisLimitBytes", "analysisLimitEntries", "analyzingLimitEntries", "parsingLimitBytes", "parsingLimitEntries",//
      "objectNestLevel",//
      "documents", "documentsFileType", "documentsDelimiter", "documentsHeader", "documentsSkipEntries",//
      "documentPropertiesInclude", "documentType",//
      "vertices", "verticesFileType", "verticesDelimiter", "verticesHeader", "verticesSkipEntries", "expectedVertices",//
      "vertexType", "vertexPropertiesInclude",//
      "edges", "edgesFileType", "edgesDelimiter", "edgesHeader", "edgesSkipEntries", "expectedEdges", "maxRAMIncomingEdges",//
      "edgeType", "edgePropertiesInclude", "edgeFromField", "edgeToField", "edgeBidirectional",//
      "distanceFunction", "m", "beamWidth", "vectorType", "vectorProperty", "normalizeVectors", "idProperty",//
      GlobalConfiguration.TYPE_DEFAULT_BUCKETS.getKey());

  /** Spellings no edit distance leads back from, which scripts are known to carry. Both were silently ignored before #11311. */
  private static final Map<String, String> RENAMED_SETTINGS = Map.of("efConstruction", "beamWidth", "typeIdPropertyIsUnique",
      "typeIdUnique");

  public String  database     = "./databases/imported";
  public String  url          = null;
  public boolean wal          = false;
  public int     verboseLevel = 2;
  public boolean probeOnly    = false;

  public String documents;
  public String documentsFileType;
  public String documentsDelimiter;
  public String documentsHeader;
  public Long   documentsSkipEntries      = null;
  public String documentTypeName          = "Document";
  public String documentPropertiesInclude = "*";
  public String vertices;
  public String verticesFileType;
  public String verticesDelimiter;
  public String verticesHeader;
  public Long   verticesSkipEntries       = null;
  public String vertexTypeName            = "Node";
  public String vertexPropertiesInclude   = "*";
  public long   expectedVertices          = 0l;

  public String  edges;
  public String  edgesFileType;
  public String  edgesDelimiter;
  public String  edgesHeader;
  public Long    edgesSkipEntries       = null;
  public String  edgeTypeName           = "Relationship";
  public String  edgePropertiesInclude  = "*";
  public long    expectedEdges          = 0l;
  public long    maxRAMIncomingEdges    = 256 * 1024 * 1024; // 256MB
  public String  edgeFromField          = null;
  public String  edgeToField            = null;
  public boolean edgeBidirectional      = true;
  public String  typeIdProperty         = null;
  public boolean typeIdPropertyIsUnique = false;
  public String  typeIdType             = "String";
  public int     parallel               = 1;
  public boolean forceDatabaseCreate    = false;
  public boolean trimText               = true;
  public long    analysisLimitBytes     = 100000;
  public long    analysisLimitEntries   = 10000;
  public long    parsingLimitBytes;
  public long    parsingLimitEntries;
  public int     commitEvery            = 5000;
  public String  mapping                = null;
  /**
   * Governs document/vertex rows only (see {@link #isSkipOnRowError()}); CSV edges always skip-and-log
   * unconditionally because an unresolved from/to vertex reference is an expected outcome during graph import, not a
   * data error. JSON edges are unaffected by that CSV-specific rule: they're created via the same per-record path as
   * JSON documents/vertices, so this setting still governs them the same way it governs those.
   */
  public String  onRowError             = "abort";

  /**
   * Explicit override for whether the importer's remote fetches may reach a private/loopback/link-local host,
   * resolved by a caller that already validated the URL against its own policy (see {@link
   * com.arcadedb.integration.importer.Importer#setAllowLocalUrls}). {@code null} (the default) falls back to {@link
   * com.arcadedb.GlobalConfiguration#SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS}. Deliberately absent from {@link
   * #parseParameter}: unlike every other setting here, this one must never be settable from SQL {@code WITH ...}
   * syntax, or any client able to run {@code IMPORT DATABASE} could self-authorize past the SSRF guard regardless of
   * server configuration (issue #6474).
   */
  public Boolean allowLocalUrls;

  /**
   * The directories local sources may be read from, as the caller resolved them from the configuration it runs with (see {@link
   * com.arcadedb.integration.importer.Importer#setAllowedLocalPaths}). {@code null} (the default) falls back to {@link
   * com.arcadedb.GlobalConfiguration#SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS}. Like {@link #allowLocalUrls}, deliberately
   * absent from {@link #parseParameter}: it must never be settable from SQL {@code WITH ...} syntax.
   */
  public String allowedLocalPaths;

  public final Map<String, Object> options = new HashMap<>();

  public ImporterSettings() {
    parallel = Runtime.getRuntime().availableProcessors() / 2 - 1;
    if (parallel < 1)
      parallel = 1;
  }

  /**
   * Tells whether a single malformed/out-of-range row or property should be skipped and logged instead of aborting the
   * whole import job. Opt-in via {@code -onRowError skip}; defaults to {@code abort} for backward compatibility.
   * <p>
   * For CSV vertex imports, which normally persist records asynchronously via {@code database.async()} in batches,
   * enabling this switches to a synchronous save per vertex instead (the same way document imports already work): a
   * batched async commit rolling back on a persist-time failure (mandatory property, unique index, ...) would otherwise
   * take down every other vertex queued in the same uncommitted batch, not just the failing one.
   * <p>
   * Both CSV document and vertex imports also commit each row in its own transaction while this is enabled, rather
   * than the {@code commitEvery}-sized batches (synchronous commits for documents, async batches for vertices) used in
   * the default {@code abort} mode: a failure that only surfaces at index time (e.g. a duplicate key) already has a
   * bucket write by then, and only rolling back that one row's own transaction can undo it without also discarding
   * an unrelated, already-committed row. In short, "skip" trades import throughput - effectively a batch size of 1
   * for the whole run, not just for the failing row - for the guarantee that a bad row can never take a good one
   * down with it, nor leave a partially-written "ghost" record behind. For vertices specifically, the cost is
   * larger than just batching down to 1: dropping {@code database.async()} entirely also gives up its worker-thread
   * parallelism, so a vertex import under this setting is fully synchronous and single-threaded regardless of
   * {@code -commitEvery}/{@code -parallel}, which are silently inapplicable there while this is enabled.
   * <p>
   * Because of that per-row transaction ownership, "skip" requires exclusive control of the transaction and cannot
   * be used while one is already active on the target {@code Database} - e.g. inside an embedding caller's own
   * transaction, or a server HTTP command executed with the default atomic/{@code autoCommit} behavior, which wraps
   * the whole command in one transaction. Both CSV and JSON reject this combination eagerly (see
   * {@link #newExclusiveTransactionRequiredException()}) rather than silently committing/discarding whatever the
   * caller had pending.
   */
  /**
   * One case this does NOT rescue, because it is not a row failure: a source the analysis derived no property at all
   * from, every row it read having been refused for its column count. {@code CSVImporterFormat}'s
   * {@code checkAnalysisFoundUsableRows()} refuses that outright whatever this setting says - under {@code skip} the
   * alternative is an import that completes having produced nothing. Worth knowing alongside
   * {@code -analysisLimitEntries}/{@code -analysisLimitBytes}, which bound the ANALYSIS and not the load: a sampled
   * head that is entirely ragged refuses the whole source even when the rest of it is well formed, and the refusal
   * says so (issue #7782).
   */
  public boolean isSkipOnRowError() {
    return "skip".equalsIgnoreCase(onRowError);
  }

  /**
   * Shared exception for the constraint documented on {@link #isSkipOnRowError()}: {@code -onRowError skip} commits
   * or rolls back per row, so it must own the transaction outright. Used by both {@code CSVImporterFormat} and
   * {@code JSONImporterFormat} so the message can't drift between them.
   */
  public static IllegalStateException newExclusiveTransactionRequiredException() {
    return new IllegalStateException(
        "-onRowError skip requires exclusive control of the transaction and cannot be used while a transaction is "
            + "already active (e.g. inside a caller-managed transaction, or a server HTTP command executed with the "
            + "default atomic/autoCommit behavior - retry with autoCommit=false or from a session)");
  }

  /**
   * The property names a {@code *PropertiesInclude} setting keeps, or null when it keeps them all ({@code *}, the default, or a
   * blank value). The names are trimmed, so {@code "a, b"} keeps {@code a} and {@code b}. Resolved once per import, before the
   * record loop, and applied to each record with {@link #retainIncluded(Map, Set)}: the delimited-text importers apply the list to
   * their columns, the JSON and XML importers to the properties of a record, so the same setting means the same on every format.
   */
  public static Set<String> includedProperties(final String include) {
    if (include == null || include.isBlank() || "*".equals(include.trim()))
      return null;

    final Set<String> names = new HashSet<>();
    for (final String name : include.split(",")) {
      final String trimmed = name.trim();
      if (!trimmed.isEmpty())
        names.add(trimmed);
    }
    return names;
  }

  /**
   * Drops, in place, the entries of {@code properties} whose name is not in {@code included}; a null {@code included} (see
   * {@link #includedProperties(String)}) keeps them all. In place because the map is the record being read, which the caller owns
   * and saves right after: a filtered copy per record would only feed the garbage collector.
   */
  public static void retainIncluded(final Map<String, Object> properties, final Set<String> included) {
    if (included != null)
      properties.keySet().retainAll(included);
  }

  public <T> T getValue(final String name, final T defaultValue) {
    final Object v = options.get(name);
    return v != null ? (T) v : defaultValue;
  }

  /**
   * A setting that names a property, read with the default it falls back to when absent. Every such setting is read
   * through here so none can be read without a default: one that was ({@code vectorProperty}) reached the schema as a
   * null map key. A value that is present but blank is refused with a message naming the setting: taken as a name it
   * fails later, far from the setting, as a malformed SQL statement (issue #10767).
   */
  public String getPropertyNameValue(final String name, final String defaultValue) {
    final Object v = options.get(name);
    if (v == null)
      return defaultValue;
    final String value = v.toString().trim();
    if (value.isEmpty())
      throw new IllegalArgumentException("Invalid empty value for -" + name + ": it must name a property");
    return value;
  }

  public int getIntValue(final String name, final int defaultValue) {
    final Object v = options.get(name);
    if (v != null) {
      if (v instanceof Number number)
        return number.intValue();
      else
        return Integer.parseInt(v.toString());
    }
    return defaultValue;
  }

  public long getLongValue(final String name, final long defaultValue) {
    final Object v = options.get(name);
    if (v != null) {
      if (v instanceof Number number)
        return number.longValue();
      else
        return Long.parseLong(v.toString());
    }
    return defaultValue;
  }

  protected void parseParameters(final String[] args) {
    if (args != null)
      for (int i = 0; i < args.length; i += 2) {
        if (args[i].isEmpty() || args[i].charAt(0) != '-')
          throw new IllegalArgumentException("Arguments must begin with '-', found '" + args[i] + "'");
        // A LAST OPTION WITHOUT A VALUE, OR A VALUE THAT IS ITSELF AN OPTION ('-documents -database x'), IS REFUSED RATHER THAN
        // DROPPED OR TAKEN AS THE VALUE (issue #15125). A VALUE THAT MERELY BEGINS WITH '-' IS STILL A VALUE
        if (i + 1 >= args.length || isOption(args[i + 1]))
          throw new IllegalArgumentException("Missing value for " + args[i]);
        parseParameter(args[i].substring(1), args[i + 1]);
      }
  }

  /** Whether {@code arg} is a command-line option {@link #parseParameters} recognizes. */
  private static boolean isOption(final String arg) {
    return arg.length() > 1 && arg.charAt(0) == '-' && SETTINGS.contains(arg.substring(1));
  }

  /**
   * Boolean.parseBoolean() reads "yes", "1" or a typo as false without a word, e.g. {@code -wal yes} would run the import
   * with the WAL off. Only the two spellings are a boolean (issue #8935).
   */
  private static boolean parseStrictBoolean(final String name, final String value) {
    try {
      return StringUtils.parseStrictBoolean(value);
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid value '" + value + "' for -" + name + ". Supported values are 'true' and 'false'");
    }
  }

  /** The refusal of a setting that is not in {@link #SETTINGS}, naming the closest one when the name reads like a typo of it. */
  private static String unknownSettingMessage(final String name) {
    final String renamed = RENAMED_SETTINGS.get(name);
    if (renamed != null)
      return "Unknown importer setting '" + name + "'. Did you mean '" + renamed + "'?";

    final String closest = StringUtils.closestMatch(name, SETTINGS);
    if (closest != null)
      return "Unknown importer setting '" + name + "'. Did you mean '" + closest + "'?";
    return "Unknown importer setting '" + name + "'. Supported settings: " + new TreeSet<>(SETTINGS);
  }

  /** A whole number within {@code [min, max]}, refused naming the setting, the value and the range. */
  private static long parseNumber(final String name, final String value, final long min, final long max) {
    final long parsed;
    try {
      parsed = Long.parseLong(value.trim());
    } catch (final NumberFormatException e) {
      throw new IllegalArgumentException("Invalid value '" + value + "' for -" + name + ": it must be a whole number");
    }
    if (parsed < min || parsed > max)
      throw new IllegalArgumentException(
          "Invalid value '" + value + "' for -" + name + ": it must be " + (min > Long.MIN_VALUE / 2 ? "at least " + min : "a whole number")
              + (max < Long.MAX_VALUE / 2 ? " and at most " + max : ""));
    return parsed;
  }

  /** A size ({@code 100KB}, {@code 2MB} or a plain number of bytes), refused naming the setting and the value. */
  private static long parseSize(final String name, final String value) {
    final long parsed;
    try {
      parsed = FileUtils.getSizeAsNumber(value.trim());
    } catch (final RuntimeException e) {
      throw new IllegalArgumentException("Invalid value '" + value + "' for -" + name + ": it must be a size such as 100000, 64KB or 2MB");
    }
    // the sign is read before the conversion to whole bytes drops it: -0.5B is 0 bytes there, and 0 is no limit
    if (parsed < 0 || isNegative(value))
      throw new IllegalArgumentException("Invalid value '" + value + "' for -" + name + ": it cannot be negative");
    return parsed;
  }

  /** Whether a size is below zero as written: a minus sign and a digit that is not zero, so "-0" stays the zero it is. */
  private static boolean isNegative(final String size) {
    final String trimmed = size.trim();
    if (!trimmed.startsWith("-"))
      return false;
    for (int i = 1; i < trimmed.length(); i++) {
      final char c = trimmed.charAt(i);
      if (c >= '1' && c <= '9')
        return true;
      if (!Character.isDigit(c) && c != '.')
        return false;
    }
    return false;
  }

  public void parseParameter(final String name, String value) {
    if (!SETTINGS.contains(name))
      throw new IllegalArgumentException(unknownSettingMessage(name));

    value = FileUtils.getStringContent(value);

    // WHAT THE OPTIONS KEEP: THE TEXT AS WRITTEN, BUT THE CHECKED NUMBER FOR THE SETTINGS THAT ARE ONLY READ LATER, BY NAME (getIntValue)
    String optionValue = value;

    switch (name) {
    case "database" -> database = value;
    case "url" -> url = value;
    case "forceDatabaseCreate" -> forceDatabaseCreate = parseStrictBoolean(name, value);
    case "wal" -> wal = parseStrictBoolean(name, value);
    case "commitEvery" -> commitEvery = (int) parseNumber(name, value, Integer.MIN_VALUE, Integer.MAX_VALUE);
    // IT IS THE NUMBER OF BUCKETS OF EVERY TYPE THE IMPORT CREATES AND THE SIZE OF THE ASYNC POOL: 0 OR LESS CREATED A TYPE WITH NO
    // BUCKET AND THEN FAILED ON THE FIRST RECORD, "Cannot retrieve a bucket for type"
    case "parallel" -> {
      parallel = (int) parseNumber(name, value, 1, Integer.MAX_VALUE);
      if (parallel > DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS) {
        LogManager.instance().log(this, Level.WARNING, "Value %d of -parallel is above its maximum: using %d", null, parallel,
            DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS);
        parallel = DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS;
        optionValue = Integer.toString(parallel);
      }
    }
    // THESE HAVE NO FIELD: THEY ARE READ LATER BY NAME (getIntValue), SO A VALUE THAT IS NOT A NUMBER ONLY FAILED THERE, AS AN UNNAMED
    // NumberFormatException OR A NegativeArraySizeException FROM THE PARSER, OR WAS NEVER READ AT ALL. What is read later is the number
    // that was checked here, not the text it was written as (" 10 " is 10)
    case "maxProperties", "maxValueSampling", "objectNestLevel", "m", "beamWidth" ->
        optionValue = Long.toString(parseNumber(name, value, 0, Integer.MAX_VALUE));
    // -1 IS THE PARSER'S OWN "NO LIMIT" (setMaxCharsPerColumn), WHICH IMPORTS A VALUE OF ANY LENGTH: IT STAYS ACCEPTED
    case "maxPropertySize" -> optionValue = Long.toString(parseNumber(name, value, -1, Integer.MAX_VALUE));
    case "analyzingLimitEntries" -> optionValue = Long.toString(parseNumber(name, value, 0, Long.MAX_VALUE));
    case "typeIdProperty" -> typeIdProperty = value;
    case "typeIdUnique" -> typeIdPropertyIsUnique = parseStrictBoolean(name, value);
    case "typeIdType" -> typeIdType = value;
    case "trimText" -> trimText = parseStrictBoolean(name, value);
    case "analysisLimitBytes" -> analysisLimitBytes = parseSize(name, value);
    case "analysisLimitEntries" -> analysisLimitEntries = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "parsingLimitBytes" -> parsingLimitBytes = parseSize(name, value);
    case "parsingLimitEntries" -> parsingLimitEntries = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "mapping" -> mapping = value;
    case "probeOnly" -> probeOnly = parseStrictBoolean(name, value);
    case "onRowError" -> {
      if (!"abort".equalsIgnoreCase(value) && !"skip".equalsIgnoreCase(value))
        throw new IllegalArgumentException("Invalid value '" + value + "' for -onRowError. Supported values are 'abort' and 'skip'");
      onRowError = value;
    }
    // DOCUMENT SETTINGS
    case "documents" -> documents = value;
    case "documentsFileType" -> documentsFileType = value;
    case "documentsDelimiter" -> documentsDelimiter = value;
    case "documentsHeader" -> documentsHeader = value;
    case "documentsSkipEntries" -> documentsSkipEntries = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "documentPropertiesInclude" -> documentPropertiesInclude = value;
    case "documentType" -> documentTypeName = value;
    // VERTICES SETTINGS
    case "vertices" -> vertices = value;
    case "verticesFileType" -> verticesFileType = value;
    case "verticesDelimiter" -> verticesDelimiter = value;
    case "verticesHeader" -> verticesHeader = value;
    case "verticesSkipEntries" -> verticesSkipEntries = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "expectedVertices" -> expectedVertices = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "vertexType" -> vertexTypeName = value;
    case "vertexPropertiesInclude" -> vertexPropertiesInclude = value;
    // EDGES SETTINGS
    case "edges" -> edges = value;
    case "edgesFileType" -> edgesFileType = value;
    case "edgesDelimiter" -> edgesDelimiter = value;
    case "edgesHeader" -> edgesHeader = value;
    case "edgesSkipEntries" -> edgesSkipEntries = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "expectedEdges" -> expectedEdges = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "maxRAMIncomingEdges" -> maxRAMIncomingEdges = parseNumber(name, value, 0, Long.MAX_VALUE);
    case "edgeType" -> edgeTypeName = value;
    case "edgePropertiesInclude" -> edgePropertiesInclude = value;
    case "edgeFromField" -> edgeFromField = value;
    case "edgeToField" -> edgeToField = value;
    case "edgeBidirectional" -> edgeBidirectional = parseStrictBoolean(name, value);
    }

    // SAVE THE SETTING IN THE OPTIONS
    options.put(name, optionValue);
  }
}
