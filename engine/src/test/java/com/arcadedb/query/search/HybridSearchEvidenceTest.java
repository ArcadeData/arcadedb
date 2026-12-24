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

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The opt-in {@code evidence} of a hybrid search: the passages an answer may cite, numbered, each with the source and revision it came
 * from. A hit with no provenance is never numbered, because a citation that points at nothing is worse than none.
 */
class HybridSearchEvidenceTest extends TestHelper {
  private RID p7Section4;
  private RID p7Section5;
  private RID p7Section4Copy;
  private RID p6Section4;
  private RID orphan;
  private RID shortPassage;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE Policy");
    database.command("sql", "CREATE PROPERTY Policy.title STRING");
    database.command("sql", "CREATE PROPERTY Policy.revision INTEGER");
    database.command("sql", "CREATE VERTEX TYPE Chunk");
    database.command("sql", "CREATE PROPERTY Chunk.text STRING");
    database.command("sql", "CREATE PROPERTY Chunk.section STRING");
    database.command("sql", "CREATE PROPERTY Chunk.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Chunk (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'COSINE'}");
    database.command("sql", "CREATE EDGE TYPE FROM_DOCUMENT");

    database.transaction(() -> {
      final MutableVertex p7 = database.newVertex("Policy").set("title", "Policy P7").set("revision", 2).save();
      final MutableVertex p6 = database.newVertex("Policy").set("title", "Policy P7").set("revision", 1).save();

      p7Section4 = chunk("Returns accepted within 30 days.", "§4", 1f, 0.01f, p7);
      p7Section5 = chunk("Refunds are issued within 5 days.", "§5", 1f, 0.2f, p7);
      // the same passage of the same revision, stored twice
      p7Section4Copy = chunk("Returns   accepted within 30 days.", "§4", 1f, 0.3f, p7);
      // the same words of an older revision say something else about the world, so they are another piece of evidence
      p6Section4 = chunk("Returns accepted within 30 days.", "§4", 1f, 0.4f, p6);
      // no document behind it
      orphan = chunk("An orphan passage.", "§1", 1f, 0.5f, null);
      // ranks last, and would fit any budget the longer passages before it overflow
      shortPassage = chunk("Ok.", "§9", 1f, 0.6f, p7);
    });
  }

  @AfterEach
  void unbind() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }

  @Test
  void aSearchThatDoesNotAskForEvidenceCarriesNone() {
    final JSONObject response = HybridSearch.search(database, args());

    assertThat(response.has("evidence")).isFalse();
    assertThat(response.has("abstain")).isFalse();
    assertThat(response.getJSONArray("results").getJSONObject(0).has("evidence")).isFalse();
  }

  @Test
  void aHitBecomesANumberedPassageWithItsSourceRevisionAndSection() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 1).put("evidence", evidence()));

    final JSONArray evidence = response.getJSONArray("evidence");
    assertThat(evidence.length()).isEqualTo(1);
    final JSONObject first = evidence.getJSONObject(0);
    assertThat(first.getInt("n")).isEqualTo(1);
    assertThat(first.getString("rid")).isEqualTo(p7Section4.toString());
    assertThat(first.getString("text")).isEqualTo("Returns accepted within 30 days.");
    assertThat(first.getString("section")).isEqualTo("§4");
    assertThat(first.getJSONObject("source").getString("title")).isEqualTo("Policy P7");
    assertThat(first.getJSONObject("source").getString("revision")).isEqualTo("2");
    assertThat(first.getString("citation"))
        .isEqualTo("[1] Returns accepted within 30 days. · Policy P7 · revision 2 · §4 · chunk " + p7Section4);
    assertThat(response.getJSONArray("results").getJSONObject(0).getInt("evidence")).isEqualTo(1);
    assertThat(response.has("abstain")).isFalse();
  }

  @Test
  void thePassagesAreNumberedInRankOrderAndEveryNumberedHitNamesItsPassage() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence()));

    final Set<Integer> numbers = new HashSet<>();
    final JSONArray evidence = response.getJSONArray("evidence");
    for (int i = 0; i < evidence.length(); i++) {
      assertThat(evidence.getJSONObject(i).getInt("n")).isEqualTo(i + 1);
      numbers.add(i + 1);
    }
    final JSONArray results = response.getJSONArray("results");
    for (int i = 0; i < results.length(); i++) {
      final JSONObject hit = results.getJSONObject(i);
      if (hit.has("evidence"))
        assertThat(numbers).contains(hit.getInt("evidence"));
    }
  }

  @Test
  void thePassageOfOneRevisionStoredTwiceIsOnePieceOfEvidence() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence()));

    final JSONArray evidence = response.getJSONArray("evidence");
    int sections4OfRevision2 = 0;
    for (int i = 0; i < evidence.length(); i++) {
      final JSONObject passage = evidence.getJSONObject(i);
      if ("2".equals(passage.getJSONObject("source").getString("revision")) && "§4".equals(passage.getString("section"))) {
        sections4OfRevision2++;
        assertThat(passage.getJSONArray("rids").toList()).containsExactlyInAnyOrder(p7Section4.toString(), p7Section4Copy.toString());
      }
    }
    assertThat(sections4OfRevision2).isEqualTo(1);
    // both stored copies carry the number of that one passage
    assertThat(numberOf(response, p7Section4)).isEqualTo(numberOf(response, p7Section4Copy));
  }

  @Test
  void theSameWordsOfAnotherRevisionAreAnotherPieceOfEvidence() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence()));

    assertThat(numberOf(response, p6Section4)).isNotEqualTo(numberOf(response, p7Section4));
  }

  @Test
  void aHitWithNoSourceIsNeverNumbered() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence()));

    final JSONArray results = response.getJSONArray("results");
    boolean seen = false;
    for (int i = 0; i < results.length(); i++)
      if (results.getJSONObject(i).getString("rid").equals(orphan.toString())) {
        seen = true;
        assertThat(results.getJSONObject(i).has("evidence")).isFalse();
      }
    assertThat(seen).as("the orphan is retrieved, it just has no citation").isTrue();
    final JSONArray evidence = response.getJSONArray("evidence");
    for (int i = 0; i < evidence.length(); i++)
      assertThat(evidence.getJSONObject(i).getString("text")).isNotEqualTo("An orphan passage.");
  }

  @Test
  void aHitWithTwoSourcesIsNotNumberedEitherBecauseNoSingleSourceIsTrue() {
    database.transaction(() -> {
      final MutableVertex other = database.newVertex("Policy").set("title", "Policy P9").set("revision", 1).save();
      database.lookupByRID(p7Section5, true).asVertex().modify().newEdge("FROM_DOCUMENT", other);
    });

    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence()));

    assertThat(numberOf(response, p7Section5)).isNull();
    assertThat(numberOf(response, p7Section4)).isNotNull();
  }

  @Test
  void noUsableEvidenceMeansTheAssistantAbstains() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 1).put("filter", "text = 'An orphan passage.'")
        .put("evidence", evidence()));

    assertThat(response.getJSONArray("results").length()).isEqualTo(1);
    assertThat(response.getJSONArray("evidence").length()).isZero();
    assertThat(response.getBoolean("abstain")).isTrue();
  }

  @Test
  void aSourceTheCallerMayNotReadGivesNoCitation() {
    assertThat(numberOf(HybridSearch.search(database, args().put("evidence", evidence())), p7Section4)).isNotNull();

    bindUserDenying("Policy");

    final JSONObject response = HybridSearch.search(database, args().put("evidence", evidence()));
    assertThat(numberOf(response, p7Section4)).isNull();
    assertThat(response.getJSONArray("evidence").length()).isZero();
    assertThat(response.getBoolean("abstain")).isTrue();
  }

  @Test
  void theTotalTextIsBoundedAndWhatDoesNotFitIsNotNumbered() {
    // the first passage is 32 characters, the budget allows one of them
    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence().put("maxChars", 40)));

    assertThat(response.getJSONArray("evidence").length()).isEqualTo(1);
    assertThat(response.getBoolean("evidenceTruncated")).isTrue();
    assertThat(numberOf(response, p7Section4)).isEqualTo(1);
    assertThat(numberOf(response, p7Section5)).isNull();
  }

  /** Numbering follows the ranking: once a passage did not fit, a shorter one after it is not numbered either. */
  @Test
  void aShortPassageAfterOneThatDidNotFitIsNotNumbered() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("evidence", evidence().put("maxChars", 40)));

    assertThat(numberOf(response, p7Section5)).as("33 characters after 32 do not fit in 40").isNull();
    assertThat(numberOf(response, shortPassage)).as("3 characters would fit, but the ranking stopped").isNull();
    assertThat(response.getBoolean("evidenceTruncated")).isTrue();
  }

  @Test
  void aPassageLongerThanItsBoundIsCutAndSaysSo() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 1).put("evidence", evidence().put("maxPassageChars", 10)));

    final JSONObject passage = response.getJSONArray("evidence").getJSONObject(0);
    assertThat(passage.getString("text")).hasSizeLessThanOrEqualTo(10);
    assertThat(passage.getBoolean("textTruncated")).isTrue();
  }

  @Test
  void anUntruncatedResponseDoesNotClaimToBeTruncated() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 1).put("evidence", evidence()));

    assertThat(response.getBoolean("evidenceTruncated")).isFalse();
    assertThat(response.getJSONArray("evidence").getJSONObject(0).has("textTruncated")).isFalse();
  }

  @Test
  void aMalformedEvidenceRequestIsRefusedAsAnArgumentFault() {
    final List<Object> bad = List.of(
        "text",
        new JSONObject().put("source", new JSONObject().put("title", "title")),
        new JSONObject().put("text", "text"),
        new JSONObject().put("text", "text").put("source", "title"),
        new JSONObject().put("text", "text").put("source", new JSONObject().put("edgeType", "FROM_DOCUMENT")),
        new JSONObject().put("text", "").put("source", new JSONObject().put("title", "title")),
        evidence().put("maxChars", 0),
        evidence().put("maxChars", SearchEvidence.MAX_CHARS + 1),
        evidence().put("maxPassageChars", SearchEvidence.MAX_PASSAGE_CHARS + 1),
        evidence().put("maxChars", "lots"),
        new JSONObject().put("text", "text").put("source", new JSONObject().put("title", "title").put("direction", "sideways")));
    for (final Object evidence : bad)
      assertThatThrownBy(() -> HybridSearch.validateArguments(args().put("evidence", evidence))).as(String.valueOf(evidence))
          .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void anEdgeTypeThatDoesNotExistIsRefusedNotAnAbstention() {
    final JSONObject evidence = new JSONObject().put("text", "text").put("section", "section")
        .put("source", new JSONObject().put("edgeType", "FROM_DOCUMENT_TYPO").put("title", "title"));

    assertThatThrownBy(() -> HybridSearch.search(database, args().put("evidence", evidence)))
        .isInstanceOf(RuntimeException.class).hasMessageContaining("FROM_DOCUMENT_TYPO");
  }

  @Test
  void aSourceKeptOnTheChunkItselfNeedsNoEdge() {
    database.command("sql", "CREATE PROPERTY Chunk.doc STRING");
    database.transaction(() -> database.lookupByRID(orphan, true).asVertex().modify().set("doc", "Memo 3").save());

    final JSONObject response = HybridSearch.search(database, args().put("k", 10).put("filter", "doc = 'Memo 3'")
        .put("evidence", new JSONObject().put("text", "text").put("source", new JSONObject().put("title", "doc"))));

    final JSONObject passage = response.getJSONArray("evidence").getJSONObject(0);
    assertThat(passage.getJSONObject("source").getString("title")).isEqualTo("Memo 3");
    assertThat(passage.getJSONObject("source").has("revision")).isFalse();
    assertThat(passage.getString("citation")).isEqualTo("[1] An orphan passage. · Memo 3 · chunk " + orphan);
  }

  private static JSONObject evidence() {
    return new JSONObject().put("text", "text").put("section", "section").put("source", new JSONObject()
        .put("edgeType", "FROM_DOCUMENT").put("direction", "out").put("title", "title").put("revision", "revision"));
  }

  private static JSONObject args() {
    return new JSONObject()
        .put("vectorIndexName", "Chunk[v]")
        .put("queryVector", new JSONArray().put(1f).put(0f))
        .put("k", 10);
  }

  /** The number the response gave the passage of this chunk, or null when the hit has none. */
  private Integer numberOf(final JSONObject response, final RID chunk) {
    final JSONArray results = response.getJSONArray("results");
    for (int i = 0; i < results.length(); i++) {
      final JSONObject hit = results.getJSONObject(i);
      if (hit.getString("rid").equals(chunk.toString()))
        return hit.has("evidence") ? hit.getInt("evidence") : null;
    }
    throw new AssertionError("the chunk " + chunk + " is not among the hits: " + response);
  }

  private RID chunk(final String text, final String section, final float x, final float y, final MutableVertex policy) {
    final MutableVertex chunk = database.newVertex("Chunk").set("text", text).set("section", section).set("v", new float[] { x, y })
        .save();
    if (policy != null)
      chunk.newEdge("FROM_DOCUMENT", policy);
    return chunk.getIdentity();
  }

  private void bindUserDenying(final String deniedType) {
    final Set<Integer> deniedBucketIds = new HashSet<>(database.getSchema().getType(deniedType).getBucketIds(false));
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "scoped";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !deniedBucketIds.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return !deniedType.equals(typeName);
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    });
  }
}
