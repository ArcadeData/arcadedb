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
package com.arcadedb.query.search;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The passages a hybrid search's hits let an answer cite, numbered so a citation can be checked ({@link CitationChecker}).
 * <p>
 * A hit's record id says where the hit lives. It does not say which text a claim rests on, which document that text belongs to, or
 * which revision of it, and a model asked to "cite the record" can cite one that never held the claim. With {@code evidence} the
 * caller names, once, where those things are kept on its own graph, and the response lists exactly the passages it returned:
 * <pre>
 * "evidence": {
 *   "text": "text",                                  // the property of a hit that holds the passage
 *   "section": "section",                            // optional: where in the source the passage is
 *   "source": { "edgeType": "FROM_DOCUMENT",         // optional: the one edge to the source; without it the
 *               "direction": "out",                  //   properties below are read off the hit itself
 *               "title": "title",                    // the source's name
 *               "revision": "revision" },            // optional: the source's revision
 *   "maxChars": 8000, "maxPassageChars": 2000        // optional bounds
 * }
 * </pre>
 * A hit is numbered only when it has a passage and exactly one source the caller may read. A hit with none, or with several, gets no
 * number: a citation that names no source, or the wrong one, is worse than none. Passages of one source and revision with the same
 * text are one piece of evidence, however many hits carried them. Numbers run from 1 in rank order and only the passages returned
 * are numbered, within a bound on the total text; a response with no numbered passage says {@code abstain}.
 * <p>
 * The numbers are a way to check what an answer cites, not a judgement of whether the passage supports the claim.
 */
public final class SearchEvidence {
  public static final int DEFAULT_MAX_CHARS         = 8_000;
  public static final int MAX_CHARS                 = 50_000;
  public static final int DEFAULT_MAX_PASSAGE_CHARS = 2_000;
  public static final int MAX_PASSAGE_CHARS         = 10_000;

  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static final String  SEPARATOR  = " · ";

  /** What the request says about where the evidence is kept. */
  public record Mapping(String text, String section, String edgeType, Vertex.DIRECTION direction, String title, String revision,
                        int maxChars, int maxPassageChars) {
  }

  private record Source(String key, RID rid, String title, String revision) {
  }

  private SearchEvidence() {
  }

  /** Whether the request asks for evidence. */
  public static boolean isRequested(final JSONObject args) {
    return args.opt("evidence") != null;
  }

  /**
   * Checks the shape of {@code evidence}, which needs no schema.
   *
   * @throws IllegalArgumentException when {@code evidence} is malformed or outside a bound
   */
  public static void validateArguments(final JSONObject args) {
    final Object raw = args.opt("evidence");
    if (raw != null)
      parse(raw);
  }

  /**
   * Reads the mapping and checks it against the schema: the edge type of the source must exist and be readable. Run before the legs,
   * so a mapping that cannot work is refused before a search is spent on it.
   *
   * @throws SchemaException when the source's edge type does not exist or may not be read
   */
  public static Mapping prepare(final Database database, final JSONObject args) {
    final Mapping mapping = parse(args.opt("evidence"));
    if (mapping.edgeType() != null
        && (!(database.getSchema().getTypeOrNull(mapping.edgeType()) instanceof final EdgeType edgeType) || !SecurityHelper.isReadable(
        database, edgeType)))
      // a type the caller may not read is answered as one that does not exist (issue #11197)
      throw new SchemaException("Edge type '" + mapping.edgeType() + "' does not exist");
    return mapping;
  }

  /**
   * Numbers the passages of {@code response}'s hits: puts {@code evidence}, {@code evidenceTruncated} and, when nothing could be
   * cited, {@code abstain} on the response, and the number of its passage on each hit that has one.
   */
  public static void attach(final Database database, final Mapping mapping, final JSONObject response) {
    final JSONArray results = response.getJSONArray("results");
    final JSONArray evidence = new JSONArray();
    final Map<String, JSONObject> byKey = new HashMap<>();
    final Map<Integer, Boolean> sourceReadable = new HashMap<>();
    long chars = 0;
    boolean truncated = false;

    for (int i = 0; i < results.length(); i++) {
      final JSONObject hit = results.getJSONObject(i);
      final RID rid = database.newRID(hit.getString("rid"));
      final Document chunk = lookup(database, rid);
      if (chunk == null)
        continue;
      final String text = textOf(chunk.get(mapping.text()));
      if (text == null)
        continue;
      final Source source = sourceOf(database, mapping, chunk, sourceReadable);
      if (source == null)
        continue;

      final String normalized = WHITESPACE.matcher(text.strip()).replaceAll(" ");
      final String key = source.key() + '\u0000' + source.revision() + '\u0000' + normalized;
      final JSONObject known = byKey.get(key);
      if (known != null) {
        // the same passage of the same revision: one piece of evidence, however many hits carried it
        known.getJSONArray("rids").put(rid.toString());
        hit.put("evidence", known.getInt("n"));
        continue;
      }
      // once a passage did not fit, no later passage is numbered, even a shorter one that would: the numbers would stop following
      // the ranking and the response would hold a gap its reader cannot explain
      if (truncated)
        continue;

      final boolean cut = text.length() > mapping.maxPassageChars();
      final String passage = cut ? text.substring(0, mapping.maxPassageChars()) : text;
      if (chars + passage.length() > mapping.maxChars()) {
        truncated = true;
        continue;
      }
      chars += passage.length();

      final int number = evidence.length() + 1;
      final JSONObject entry = new JSONObject()
          .put("n", number)
          .put("rid", rid.toString())
          .put("rids", new JSONArray().put(rid.toString()))
          .put("text", passage);
      if (cut)
        entry.put("textTruncated", true);
      final String section = mapping.section() == null ? null : textOf(chunk.get(mapping.section()));
      if (section != null)
        entry.put("section", section);
      final JSONObject sourceJson = new JSONObject().put("title", source.title());
      if (source.rid() != null)
        sourceJson.put("rid", source.rid().toString());
      if (source.revision() != null)
        sourceJson.put("revision", source.revision());
      entry.put("source", sourceJson);
      entry.put("citation", citation(number, WHITESPACE.matcher(passage.strip()).replaceAll(" "), source, section, rid));

      evidence.put(entry);
      byKey.put(key, entry);
      hit.put("evidence", number);
    }

    response.put("evidence", evidence).put("evidenceTruncated", truncated);
    if (evidence.length() == 0)
      response.put("abstain", true);
  }

  private static String citation(final int number, final String text, final Source source, final String section, final RID rid) {
    final StringBuilder line = new StringBuilder("[").append(number).append("] ").append(text).append(SEPARATOR).append(source.title());
    if (source.revision() != null)
      line.append(SEPARATOR).append("revision ").append(source.revision());
    if (section != null)
      line.append(SEPARATOR).append(section);
    return line.append(SEPARATOR).append("chunk ").append(rid).toString();
  }

  /** The one source of a hit the caller may read, or null when it has none, several, or an unreadable one. */
  private static Source sourceOf(final Database database, final Mapping mapping, final Document chunk,
      final Map<Integer, Boolean> readableBuckets) {
    if (mapping.edgeType() == null) {
      final String title = textOf(chunk.get(mapping.title()));
      if (title == null)
        return null;
      final String revision = mapping.revision() == null ? null : textOf(chunk.get(mapping.revision()));
      return new Source("chunk\u0000" + title, null, title, revision);
    }

    if (!(chunk instanceof final Vertex vertex))
      return null;
    final Set<RID> sources = new LinkedHashSet<>(2);
    for (final RID source : vertex.getConnectedVertexRIDs(mapping.direction(), mapping.edgeType())) {
      sources.add(source);
      if (sources.size() > 1)
        return null;
    }
    if (sources.isEmpty())
      return null;

    final RID rid = sources.iterator().next();
    final boolean readable = readableBuckets.computeIfAbsent(rid.getBucketId(), bucket -> {
      final DocumentType type = database.getSchema().getTypeByBucketId(bucket);
      return type != null && SecurityHelper.isReadable(database, type);
    });
    if (!readable)
      return null;
    final Document document = lookup(database, rid);
    if (document == null)
      return null;
    final String title = textOf(document.get(mapping.title()));
    if (title == null)
      return null;
    final String revision = mapping.revision() == null ? null : textOf(document.get(mapping.revision()));
    return new Source(rid.toString(), rid, title, revision);
  }

  /** The text of a property value, null when it is absent or blank. */
  private static String textOf(final Object value) {
    if (value == null)
      return null;
    final String text = value.toString();
    return text.isBlank() ? null : text;
  }

  private static Document lookup(final Database database, final RID rid) {
    try {
      final Record record = database.lookupByRID(rid, true);
      return record instanceof final Document document ? document : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  // ---- parsing: every read of the request is type-checked, so a member of another JSON shape is an argument fault ----

  private static Mapping parse(final Object raw) {
    if (!(raw instanceof final JSONObject evidence))
      throw new IllegalArgumentException("'evidence' must be an object with 'text' and 'source'");

    final String text = requireName(evidence.opt("text"), "evidence.text");
    final Object rawSection = evidence.opt("section");
    final String section = rawSection == null ? null : requireName(rawSection, "evidence.section");

    if (!(evidence.opt("source") instanceof final JSONObject source))
      throw new IllegalArgumentException("'evidence.source' must be an object with at least a 'title' property name");
    final String title = requireName(source.opt("title"), "evidence.source.title");
    final Object rawRevision = source.opt("revision");
    final String revision = rawRevision == null ? null : requireName(rawRevision, "evidence.source.revision");
    final Object rawEdgeType = source.opt("edgeType");
    final String edgeType = rawEdgeType == null ? null : requireName(rawEdgeType, "evidence.source.edgeType");

    final Object rawDirection = source.opt("direction");
    String direction = HybridSearch.DIRECTION_OUT;
    if (rawDirection != null) {
      if (!(rawDirection instanceof final String name) || !HybridSearch.EXPAND_DIRECTIONS.contains(name.toLowerCase(Locale.ROOT)))
        throw new IllegalArgumentException("'evidence.source.direction' must be one of " + String.join(", ", HybridSearch.EXPAND_DIRECTIONS));
      direction = name.toLowerCase(Locale.ROOT);
    }

    return new Mapping(text, section, edgeType, Vertex.DIRECTION.valueOf(direction.toUpperCase(Locale.ROOT)), title, revision,
        bound(evidence.opt("maxChars"), "evidence.maxChars", DEFAULT_MAX_CHARS, MAX_CHARS),
        bound(evidence.opt("maxPassageChars"), "evidence.maxPassageChars", DEFAULT_MAX_PASSAGE_CHARS, MAX_PASSAGE_CHARS));
  }

  private static String requireName(final Object raw, final String field) {
    if (!(raw instanceof final String name) || name.isBlank())
      throw new IllegalArgumentException("'" + field + "' must be a non-blank name");
    return name;
  }

  private static int bound(final Object raw, final String field, final int fallback, final int max) {
    if (raw == null)
      return fallback;
    if (!(raw instanceof final Number number) || number.doubleValue() != Math.rint(number.doubleValue()) || number.doubleValue() < 1
        || number.doubleValue() > max)
      throw new IllegalArgumentException("'" + field + "' must be an integer between 1 and " + max);
    return number.intValue();
  }
}
