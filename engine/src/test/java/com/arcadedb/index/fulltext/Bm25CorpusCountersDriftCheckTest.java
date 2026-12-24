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
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONObject;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.core.KeywordTokenizer;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.util.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * BM25 corpus counters of a FULL_TEXT index (document count and sum of the document lengths): what arms the rescan of the drift
 * check when the document count cannot show the damage. The signature of the analyzer and of the length rule the sum was measured
 * with, a clamp below zero, and the armed state, which is persisted with the pair (issues #10397, #10606, #10735). Each section
 * below keeps the description of the issue it covers.
 */
class Bm25CorpusCountersDriftCheckTest extends TestHelper {
  private static final int    SMALL_DOCS       = 10;
  private static final String INDEX            = "Doc[content]";
  private static final String KEYWORD_ANALYZER = "org.apache.lucene.analysis.core.KeywordAnalyzer";

  private FullTextIndexMetadata metadata() {
    return LSMTreeFullTextIndex.metadataOf(database.getSchema().getIndexByName(INDEX));
  }

  private Map<String, Object> describe() {
    return LSMTreeFullTextIndex.describeCorpusCounters(database.getSchema().getIndexByName(INDEX));
  }

  private void search() {
    database.query("sql", "SELECT FROM Doc WHERE SEARCH_INDEX('" + INDEX + "', 'alpha') = true").close();
  }

  private Path schemaFile() {
    return new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME).toPath();
  }

  /** Edits the definition of the index while the database is closed, as an operator editing {@code schema.json} would. */
  private void editIndexDefinition(final Consumer<JSONObject> edit) throws IOException {
    database.close();
    final JSONObject schema = new JSONObject(Files.readString(schemaFile()));
    final JSONObject indexes = schema.getJSONObject("types").getJSONObject("Doc").getJSONObject("indexes");
    for (final String name : indexes.keySet())
      edit.accept(indexes.getJSONObject(name));
    Files.writeString(schemaFile(), schema.toString());
    reopenDatabase();
  }

  // ===== Issue #10397 =====
  // Issue #10397: the drift check of the BM25 corpus counters compared the document count only, so it could not see a corpus
  // whose record count was right and whose total length was wrong. The sum of the lengths cannot be compared with the live data
  // without analyzing it, so the check compares what the sum depends on: the counters are persisted with the analyzer (and the
  // rule that counts tokens) they were measured with, and a different one arms the rescan.

  private void createFillAndCheckPair() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> {
      for (int i = 0; i < SMALL_DOCS; i++)
        database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma'");
    });
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
  }

  @Test
  @DisplayName("#10397 an analyzer changed between sessions rescans even when the count is unchanged")
  void anAnalyzerChangedBetweenSessionsRescansEvenWhenTheCountIsUnchanged() throws IOException {
    createFillAndCheckPair();

    editIndexDefinition(index -> index.put("index_analyzer", KEYWORD_ANALYZER));
    // THE RECORD COUNT STILL AGREES WITH THE PERSISTED ONE: ONLY THE LENGTHS ARE WRONG NOW
    assertThat(metadata().getTotalDocs()).isEqualTo(SMALL_DOCS);
    assertThat(metadata().getSumDocLength()).isEqualTo(SMALL_DOCS * 3L);

    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
    // A KeywordAnalyzer MAKES ONE TOKEN OF A WHOLE VALUE
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, (long) SMALL_DOCS);
  }

  @Test
  @DisplayName("#10397 an unchanged analyzer scans nothing")
  void anUnchangedAnalyzerScansNothing() {
    createFillAndCheckPair();

    for (int session = 0; session < 3; session++) {
      reopenDatabase();
      search();

      assertThat(metadata().getScans()).as("session %d", session).isZero();
      assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
    }
  }

  @Test
  @DisplayName("#10397 counters persisted before the signature existed are trusted and adopted")
  void countersPersistedBeforeTheSignatureExistedAreTrustedAndAdopted() throws IOException {
    createFillAndCheckPair();
    database.getSchema().getEmbedded().saveConfiguration();

    editIndexDefinition(index -> index.remove("ft_lengthSignature"));
    search();

    assertThat(metadata().getScans()).isZero();
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
    // ADOPTED: THE NEXT SAVE RECORDS WHAT THEY ARE MEASURED WITH FROM NOW ON
    ((DatabaseInternal) database).getSchema().getEmbedded().saveConfiguration();
    assertThat(indexDefinition().has("ft_lengthSignature")).isTrue();
  }

  /**
   * A schema save between the change and the first search must not record the new analyzer next to the old counters: after a
   * restart the check would then find them consistent, and nothing would ever repair them.
   */
  @Test
  @DisplayName("#10397 a schema save before the first search does not forget the change")
  void aSchemaSaveBeforeTheFirstSearchDoesNotForgetTheChange() throws IOException {
    createFillAndCheckPair();

    editIndexDefinition(index -> index.put("index_analyzer", KEYWORD_ANALYZER));
    ((DatabaseInternal) database).getSchema().getEmbedded().saveConfiguration();
    reopenDatabase();
    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, (long) SMALL_DOCS);
  }

  @Test
  @DisplayName("#10397 a rescan records the analyzer it measured with")
  void aRescanRecordsTheAnalyzerItMeasuredWith() throws IOException {
    createFillAndCheckPair();
    editIndexDefinition(index -> index.put("index_analyzer", KEYWORD_ANALYZER));
    search();
    assertThat(metadata().getScans()).isEqualTo(1L);

    reopenDatabase();
    search();

    assertThat(metadata().getScans()).as("the repair is paid once").isZero();
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, (long) SMALL_DOCS);
  }

  @Test
  @DisplayName("#10397 an explicit recompute records the current analyzer")
  void anExplicitRecomputeRecordsTheCurrentAnalyzer() throws IOException {
    createFillAndCheckPair();
    editIndexDefinition(index -> index.put("index_analyzer", KEYWORD_ANALYZER));

    database.command("sql", "REBUILD INDEX `" + INDEX + "` WITH statsOnly = true").close();
    reopenDatabase();
    search();

    assertThat(metadata().getScans()).isZero();
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, (long) SMALL_DOCS);
  }

  @Test
  @DisplayName("#10397 the description of the counters says whether they are measured with the current analyzer")
  void theDescriptionOfTheCountersSaysWhetherTheyAreMeasuredWithTheCurrentAnalyzer() throws IOException {
    createFillAndCheckPair();
    assertThat(describe().get("measuredWithCurrentAnalyzer")).isEqualTo(true);

    editIndexDefinition(index -> index.put("index_analyzer", KEYWORD_ANALYZER));
    assertThat(describe().get("measuredWithCurrentAnalyzer")).isEqualTo(false);

    search();
    assertThat(describe().get("measuredWithCurrentAnalyzer")).isEqualTo(true);
  }

  /**
   * Pins what the rule that counts the tokens of a document gives for a fixture, and that the signature the counters are saved
   * with is the one derived from the analyzer and the rule themselves ({@link FullTextLengthSignature}, issue #10606). There is no
   * version to bump when the rule changes: the signature follows, and the counters persisted by the old rule are rescanned.
   */
  @Test
  @DisplayName("#10397 the rule that counts the tokens is pinned to its derived signature")
  void theRuleThatCountsTheTokensIsPinnedToItsDerivedSignature() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE PROPERTY Doc.tag STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma'");
      database.command("sql", "INSERT INTO Doc SET content = 'one'");
      database.command("sql", "INSERT INTO Doc SET content = 'the quick brown fox', tag = 'x'");
      database.command("sql", "INSERT INTO Doc SET tag = 'no content'");
    });

    assertThat(metadata().getCountersPair()).as("documents and tokens: a null value is a document of no token").containsExactly(4L, 8L);
    try (final StandardAnalyzer analyzer = new StandardAnalyzer()) {
      assertThat(metadata().getLengthSignature()).as("derived from what the analyzer and the rule do, not from a number")
          .isEqualTo(FullTextIndexMetadata.DEFAULT_ANALYZER + "#" + FullTextLengthSignature.of(analyzer));
    }
  }

  private JSONObject indexDefinition() throws IOException {
    final JSONObject schema = new JSONObject(Files.readString(schemaFile()));
    final JSONObject indexes = schema.getJSONObject("types").getJSONObject("Doc").getJSONObject("indexes");
    return indexes.getJSONObject(indexes.keySet().iterator().next());
  }

  // ===== Issue #10606 =====
  // Issue #10606: the persisted BM25 pair (document count, sum of the document lengths) was guarded by the count and by a
  // signature, {@code analyzer class name + '#' + LENGTH_MEASURE_VERSION}, standing in for the sum, which nothing compares. Three
  // routes broke the inference and left every score wrong with the count right and nothing arming a rescan:
  // <ol>
  //   <li>the version was a constant somebody had to remember to bump;</li>
  //   <li>the class NAME stood for the analyzer, so an analyzer whose tokenization changed under the same name (a Lucene upgrade) was
  //   invisible;</li>
  //   <li>the sum was clamped at zero with the count and the signature intact, so an arithmetic error became a permanently wrong
  //   average length.</li>
  // </ol>
  // The signature is now derived from what it describes (the lengths the real analyzer and the real rule produce over a fixed
  // corpus, plus the Lucene version), a clamp is counted and arms a rescan, and the one regime in which the sum can be read without a
  // scan (an empty corpus holds no token) is checked.

  /**
   * An analyzer whose behaviour is switched from outside while its class name stays the same: what a library upgrade does to
   * {@code StandardAnalyzer} between two runs of the same application.
   */
  public static final class MovingAnalyzer extends Analyzer {
    static volatile boolean wholeValueIsOneToken = false;

    public MovingAnalyzer() {
    }

    @Override
    protected TokenStreamComponents createComponents(final String fieldName) {
      return new TokenStreamComponents(wholeValueIsOneToken ? new KeywordTokenizer() : new WhitespaceTokenizer());
    }
  }

  @AfterEach
  void restoreTheMovingAnalyzer() {
    MovingAnalyzer.wholeValueIsOneToken = false;
  }

  // ---- route 2: the analyzer is told by what it does, not by its name

  @Test
  @DisplayName("#10606 an analyzer that changes under the same name changes the signature")
  void anAnalyzerThatChangesUnderTheSameNameChangesTheSignature() {
    // ONE INSTANCE PER STATE: A LUCENE ANALYZER KEEPS THE COMPONENTS IT BUILT FIRST, AS AN APPLICATION RESTARTED ON ANOTHER LIBRARY DOES
    final String before;
    try (final MovingAnalyzer analyzer = new MovingAnalyzer()) {
      before = FullTextLengthSignature.of(analyzer);
    }

    MovingAnalyzer.wholeValueIsOneToken = true;
    try (final MovingAnalyzer analyzer = new MovingAnalyzer()) {
      assertThat(FullTextLengthSignature.of(analyzer)).isNotEqualTo(before);
    }
  }

  @Test
  @DisplayName("#10606 the signature of an unchanged analyzer is stable")
  void theSignatureOfAnUnchangedAnalyzerIsStable() {
    try (final StandardAnalyzer first = new StandardAnalyzer(); final StandardAnalyzer second = new StandardAnalyzer()) {
      assertThat(FullTextLengthSignature.of(first)).isEqualTo(FullTextLengthSignature.of(second)).isEqualTo(FullTextLengthSignature.of(first));
    }
  }

  @Test
  @DisplayName("#10606 a lucene upgrade is part of the signature")
  void aLuceneUpgradeIsPartOfTheSignature() {
    try (final StandardAnalyzer analyzer = new StandardAnalyzer()) {
      assertThat(FullTextLengthSignature.of(analyzer)).contains(Version.LATEST.toString());
    }
  }

  // ---- route 1: the length rule is told by what it counts, not by a number somebody bumps

  @Test
  @DisplayName("#10606 a change of the length rule changes the signature")
  void aChangeOfTheLengthRuleChangesTheSignature() {
    try (final StandardAnalyzer analyzer = new StandardAnalyzer()) {
      final String current = FullTextLengthSignature.of(analyzer);

      // a rule that counts the null token of a null value as a token: the numbers of a four-document fixture need not move
      final String countsNulls = FullTextLengthSignature.of(analyzer, List::size);
      // a rule that counts one token less per value
      final String countsOneLess = FullTextLengthSignature.of(analyzer, tokens -> Math.max(0, tokens.size() - 1));

      assertThat(countsNulls).isNotEqualTo(current);
      assertThat(countsOneLess).isNotEqualTo(current).isNotEqualTo(countsNulls);
    }
  }

  @Test
  @DisplayName("#10606 the metadata binds the rule of its index into the signature")
  void theMetadataBindsTheRuleOfItsIndexIntoTheSignature() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    final String unbound = metadata.getLengthSignature();

    metadata.bindLengthRule("lucene-x:abc");

    assertThat(metadata.getLengthSignature()).isNotEqualTo(unbound).isEqualTo(metadata.getIndexAnalyzerClass() + "#lucene-x:abc");
  }

  // ---- route 3: a clamp is not a floor

  @Test
  @DisplayName("#10606 a removal below zero is counted and arms the rescan")
  void aRemovalBelowZeroIsCountedAndArmsTheRescan() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(1, 3);
    assertThat(metadata.getClamps()).isZero();

    metadata.removeDocument(3L);
    assertThat(metadata.getClamps()).as("an exact removal clamps nothing").isZero();
    assertThat(metadata.consumeRescanRequired()).isFalse();

    metadata.removeDocument(3L);

    assertThat(metadata.getClamps()).isPositive();
    assertThat(metadata.consumeRescanRequired()).isTrue();
    assertThat(metadata.getCountersPair()).containsExactly(0L, 0L);
  }

  @Test
  @DisplayName("#10606 a sum driven below zero with the count intact is counted")
  void aSumDrivenBelowZeroWithTheCountIntactIsCounted() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(5, 2);

    // one document of 9 tokens leaves while the sum holds 2: the count is fine, the sum cannot be
    metadata.removeDocument(9L);

    assertThat(metadata.getClamps()).isPositive();
    assertThat(metadata.consumeRescanRequired()).isTrue();
  }

  @Test
  @DisplayName("#10606 a commit delta below zero is counted")
  void aCommitDeltaBelowZeroIsCounted() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(5, 10);

    metadata.applyCorpusDelta(-1, -30);

    assertThat(metadata.getClamps()).isPositive();
    assertThat(metadata.consumeRescanRequired()).isTrue();
  }

  @Test
  @DisplayName("#10606 a scan published over counters that drove it below zero is not exact")
  void aScanPublishedOverCountersThatDroveItBelowZeroIsNotExact() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(5, 10);
    final long mutationsAtStart = metadata.getMutations();

    // the scan found an empty corpus, and the counters sit at the values it started from, so the delta takes them below zero
    // exactly where the scan result is zero: the clamp makes the published pair EQUAL to the scan result by accident
    final boolean exact = metadata.publishScannedCounters(0, 0, 10, 40, mutationsAtStart);

    assertThat(metadata.getClamps()).isPositive();
    assertThat(exact).isFalse();
    assertThat(metadata.consumeRescanRequired()).isTrue();
  }

  @Test
  @DisplayName("#10606 the counters describe their clamps")
  void theCountersDescribeTheirClamps() {
    createAndFillSmall();
    metadata().removeDocument(1L);
    for (int i = 0; i < SMALL_DOCS + 1; i++)
      metadata().removeDocument(1L);

    assertThat(LSMTreeFullTextIndex.describeCorpusCounters(database.getSchema().getIndexByName(INDEX)).get("clamps")).isNotEqualTo(0L);
  }

  // ---- the pair: the sum is read where it can be

  @Test
  @DisplayName("#10606 an empty corpus holds no tokens whatever the sum says")
  void anEmptyCorpusHoldsNoTokensWhateverTheSumSays() throws IOException {
    createAndFillSmall();
    database.transaction(() -> database.command("sql", "DELETE FROM Doc"));
    assertThat(metadata().getCountersPair()).containsExactly(0L, 0L);

    // the persisted pair is torn the way a crash or a clamp tears it: the count is right (no documents), the sum is not
    editIndexDefinition(index -> index.put("ft_sumDocLength", 5L));
    assertThat(metadata().getCountersPair()).containsExactly(0L, 5L);

    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
    assertThat(metadata().getCountersPair()).containsExactly(0L, 0L);
  }

  @Test
  @DisplayName("#10606 an analyzer behaviour changed under the same class name rescans even when the count is unchanged")
  void anAnalyzerBehaviourChangedUnderTheSameClassNameRescansEvenWhenTheCountIsUnchanged() {
    createAndFillSmall(MovingAnalyzer.class.getName());
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);

    // THE SAME CLASS NAME, ANOTHER TOKENIZATION: THE NEXT SESSION MEASURES A WHOLE VALUE AS ONE TOKEN
    database.close();
    MovingAnalyzer.wholeValueIsOneToken = true;
    reopenDatabase();
    assertThat(metadata().getSumDocLength()).as("the persisted pair is the old one").isEqualTo(SMALL_DOCS * 3L);

    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, (long) SMALL_DOCS);
  }

  @Test
  @DisplayName("#10606 an unchanged analyzer scans nothing in the next sessions")
  void anUnchangedAnalyzerScansNothingInTheNextSessions() {
    createAndFillSmall(MovingAnalyzer.class.getName());

    for (int session = 0; session < 3; session++) {
      reopenDatabase();
      search();

      assertThat(metadata().getScans()).as("session %d", session).isZero();
      assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
    }
  }

  private void createAndFillSmall() {
    createAndFillSmall(null);
  }

  private void createAndFillSmall(final String analyzerClass) {
    final String metadata = analyzerClass == null ? "{\"similarity\": \"BM25\"}" : "{\"similarity\": \"BM25\", \"analyzer\": \"" + analyzerClass + "\"}";
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Doc.content STRING");
      database.command("sql", "CREATE INDEX ON Doc (content) FULL_TEXT METADATA " + metadata);
    });
    database.transaction(() -> {
      for (int i = 0; i < SMALL_DOCS; i++)
        database.command("sql", "INSERT INTO Doc SET content = 'alpha beta gamma'");
    });
  }

  // ===== Issue #10735 =====
  // Issue #10735: a clamp is the engine's own proof that the persisted BM25 pair is wrong, and it armed the rescan in memory only.
  // The pair was saved with {@code ft_countersValid: true} and without the armed state, so a restart between the clamp and the next
  // search dropped the proof and kept the damage: the reloaded pair passed every check of the drift check (the count is right, the
  // analyzer did not change, the corpus is not empty) and the average document length stayed wrong for good. The armed state is now
  // part of the persisted unit, it is written whenever it is armed, and it is cleared only by a scan that repaired the pair.

  /** The reporter's steps: a sum driven below zero with the count intact, a restart, a search. */
  @Test
  @DisplayName("#10735 a clamp survives arestart and the first search repairs the pair")
  void aClampSurvivesARestartAndTheFirstSearchRepairsThePair() {
    createAndFillSmall();
    metadata().applyCorpusDelta(0, -1000);
    assertThat(metadata().getCountersPair()).as("the premise: the clamp tore the pair").containsExactly((long) SMALL_DOCS, 0L);

    restart();
    assertThat(metadata().getCountersPair()).as("the torn pair was persisted").containsExactly((long) SMALL_DOCS, 0L);
    assertThat(describe().get("rescanRequired")).as("and so was the proof that it is torn").isEqualTo(true);

    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
    assertThat(metadata().avgDocLength()).isEqualTo(3.0);
    assertThat(describe().get("rescanRequired")).isEqualTo(false);

    // REPAIRED, AND THE REPAIR IS WHAT THE NEXT SESSION FINDS: NO SCAN AGAIN
    restart();
    search();
    assertThat(metadata().getScans()).isZero();
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
  }

  /** The per-document removal path clamps too, lock-free: its proof must reach the disk the same way. */
  @Test
  @DisplayName("#10735 a removal clamp survives arestart")
  void aRemovalClampSurvivesARestart() {
    createAndFillSmall();
    // one document of 1000 tokens leaves a corpus that holds 30: the count stays sane, the sum cannot
    metadata().removeDocument(1000L);
    metadata().addDocument(0L);
    assertThat(metadata().getClamps()).isPositive();

    restart();
    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
    assertThat(metadata().getCountersPair()).containsExactly((long) SMALL_DOCS, SMALL_DOCS * 3L);
  }

  /**
   * A rescan armed without moving a counter (crash recovery arms every BM25 index, a replicated delta that could not be applied
   * arms its own) used to leave the counters clean, so a close before the first search wrote nothing and the next session never
   * rescanned. Arming is a change of what the persisted unit says.
   */
  @Test
  @DisplayName("#10735 a rescan armed without any counter change survives aclean close")
  void aRescanArmedWithoutAnyCounterChangeSurvivesACleanClose() {
    createAndFillSmall();
    restart();
    assertThat(metadata().isCountersDirty()).as("the premise: nothing left to save").isFalse();

    metadata().requireRescan();
    assertThat(metadata().isCountersDirty()).isTrue();

    restart();
    search();

    assertThat(metadata().getScans()).isEqualTo(1L);
  }

  /**
   * A save that serialized the counters BEFORE the rescan was armed must not be taken for one that recorded it: the generation it
   * marks saved is older than the arming, so the counters stay dirty and the next save (the close) writes the armed state.
   */
  @Test
  @DisplayName("#10735 an arming that lands after aserialization keeps the counters dirty")
  void anArmingThatLandsAfterASerializationKeepsTheCountersDirty() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(5, 15);

    final long generation = metadata.getCountersGeneration();
    final JSONObject saved = metadata.writeToJSON(new JSONObject());
    metadata.applyCorpusDelta(0, -100);
    metadata.markCountersSaved(generation);

    assertThat(saved.has("ft_rescanRequired")).isFalse();
    assertThat(metadata.isCountersDirty()).isTrue();
    assertThat(metadata.writeToJSON(new JSONObject()).getBoolean("ft_rescanRequired", false)).isTrue();
  }

  /** The armed state is read back by a full load, and adopted with the pair by a node that takes a leader's recompute. */
  @Test
  @DisplayName("#10735 the armed state travels with the pair")
  void theArmedStateTravelsWithThePair() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(5, 15);
    assertThat(metadata.writeToJSON(new JSONObject()).has("ft_rescanRequired")).as("a sound pair carries no flag").isFalse();

    metadata.requireRescan();
    final JSONObject definition = metadata.writeToJSON(new JSONObject());
    assertThat(definition.getBoolean("ft_rescanRequired", false)).isTrue();

    final FullTextIndexMetadata restored = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    restored.fromJSON(definition);
    assertThat(restored.isRescanRequired()).isTrue();

    final FullTextIndexMetadata follower = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    follower.setCounters(5, 15);
    assertThat(follower.adoptPersistedCounters(definition.put("ft_countersEpoch", 1L))).isTrue();
    assertThat(follower.isRescanRequired()).as("a pair known to be wrong is adopted with what is known against it").isTrue();
  }

  /** A scan that could not be proven exact leaves the flag armed, and that too reaches the disk. */
  @Test
  @DisplayName("#10735 only an exact scan disarms the flag")
  void onlyAnExactScanDisarmsTheFlag() {
    final FullTextIndexMetadata metadata = new FullTextIndexMetadata("Doc", new String[] { "content" }, 0);
    metadata.setCounters(5, 15);
    metadata.requireRescan();

    assertThat(metadata.publishScannedCounters(5, 15, 5, 15, metadata.getMutations() - 1)).isFalse();
    assertThat(metadata.isRescanRequired()).isTrue();
    assertThat(metadata.writeToJSON(new JSONObject()).getBoolean("ft_rescanRequired", false)).isTrue();

    assertThat(metadata.publishScannedCounters(5, 15, 5, 15, metadata.getMutations())).isTrue();
    assertThat(metadata.isRescanRequired()).isFalse();
    assertThat(metadata.writeToJSON(new JSONObject()).has("ft_rescanRequired")).isFalse();
  }

  /**
   * Until the rescan runs, the torn pair averages 0.0. The scorer normalizes by the neutral 1.0 then, and every path reports and
   * uses that same value: the bucket-level path (and EXPLAIN) used to report the 0.0, the type-wide one floored every average below
   * one token per document to 1.0, real ones included.
   */
  @Test
  @DisplayName("#10735 every path normalizes by the same average")
  void everyPathNormalizesByTheSameAverage() {
    createAndFillSmall();
    metadata().applyCorpusDelta(0, -1000);
    assertThat(metadata().avgDocLength()).as("the premise: the torn pair averages nothing").isZero();

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(INDEX);
    final LSMTreeFullTextIndex bucketIndex = (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];
    assertThat(bucketIndex.getTypeWideAverageDocumentLength()).isEqualTo(1.0);

    assertThat(BM25Scorer.lengthNormalizer(0.0)).isEqualTo(1.0);
    assertThat(BM25Scorer.lengthNormalizer(Double.NaN)).isEqualTo(1.0);
    assertThat(BM25Scorer.lengthNormalizer(0.5)).as("a real average below one token is a real average").isEqualTo(0.5);
    assertThat(BM25Scorer.termScore(1.0, 1, 1, 0.0, 1.2, 0.75)).isEqualTo(BM25Scorer.termScore(1.0, 1, 1, 1.0, 1.2, 0.75));
  }

  private void restart() {
    database.close();
    reopenDatabase();
  }
}
