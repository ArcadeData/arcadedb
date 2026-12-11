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
 */
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #14749 and #14750. {@code maxDocFreqPercent} is documented as a fraction of the documents (0.5 = 50%) but was
 * compared with a percentage, so 0.5 dropped every term found in more than 0.5% of the documents (#14749). The options were not
 * range-checked: a negative {@code maxQueryTerms} failed with "Illegal Capacity", and 0 or an out-of-range fraction silently
 * answered nothing (#14750).
 */
class Issue14749MoreLikeThisOptionsTest extends TestHelper {
  private RID source;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE D BUCKETS 1");
      database.command("sql", "CREATE PROPERTY D.t STRING");
      database.command("sql", "CREATE INDEX ON D (t) FULL_TEXT");
      source = database.newDocument("D").set("id", 0).set("t", "alpha").save().getIdentity();
      // alpha is in 2 of the 100 documents: 0.02 of them
      database.newDocument("D").set("id", 1).set("t", "alpha").save();
      for (int i = 2; i < 100; i++)
        database.newDocument("D").set("id", i).set("t", "filler").save();
    });
  }

  @Test
  void maxDocFreqPercentIsAFractionOfTheDocuments() {
    assertThat(similar("{minTermFreq: 1, minDocFreq: 1}")).containsExactly(1);
    for (final String fraction : List.of("0.02", "0.5", "0.9", "1.0"))
      assertThat(similar("{minTermFreq: 1, minDocFreq: 1, maxDocFreqPercent: " + fraction + "}")).as(fraction).containsExactly(1);
    assertThat(new MoreLikeThisQueryBuilder(new MoreLikeThisConfig().setMinTermFreq(1).setMinDocFreq(1).setMaxDocFreqPercent(0.02f))
        .selectTopTerms(Map.of("alpha", 1), Map.of("alpha", 2), 100)).as("a term at exactly the bound is kept").containsExactly("alpha");
    // 0.02 of the documents is more than 0.01 of them
    assertThat(similar("{minTermFreq: 1, minDocFreq: 1, maxDocFreqPercent: 0.01}")).isEmpty();
  }

  @Test
  void theQueryBuilderComparesTheFractionOfTheDocuments() {
    final MoreLikeThisQueryBuilder builder = new MoreLikeThisQueryBuilder(
        new MoreLikeThisConfig().setMinTermFreq(1).setMinDocFreq(1).setMaxDocFreqPercent(0.5f));

    assertThat(builder.selectTopTerms(Map.of("rare", 1, "common", 1), Map.of("rare", 50, "common", 51), 100)).containsExactly("rare");
  }

  @Test
  void theDefaultSetsNoDocumentFrequencyLimit() {
    assertThat(new MoreLikeThisConfig().getMaxDocFreqPercent()).isNull();
  }

  @Test
  void anOptionOutOfRangeIsRefusedNamingIt() {
    refused("maxQueryTerms", -5, "'maxQueryTerms' must be 1 or greater");
    refused("maxQueryTerms", 0, "'maxQueryTerms' must be 1 or greater");
    refused("maxSourceDocs", -1, "'maxSourceDocs' must be 1 or greater");
    refused("maxSourceDocs", 0, "'maxSourceDocs' must be 1 or greater");
    refused("minTermFreq", -3, "'minTermFreq' must be 0 or greater");
    refused("minDocFreq", -3, "'minDocFreq' must be 0 or greater");
    refused("minWordLen", -2, "'minWordLen' must be 0 or greater");
    refused("maxWordLen", -1, "'maxWordLen' must be 0 or greater");
    refused("maxDocFreqPercent", -1, "'maxDocFreqPercent' must be a fraction");
    refused("maxDocFreqPercent", 0, "'maxDocFreqPercent' must be a fraction");
    refused("maxDocFreqPercent", 7, "'maxDocFreqPercent' must be a fraction");
    refused("maxDocFreqPercent", 1.5, "'maxDocFreqPercent' must be a fraction");

    assertThatThrownBy(() -> new MoreLikeThisConfig().setMaxDocFreqPercent(Float.NaN)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'maxDocFreqPercent' must be a fraction");
  }

  @Test
  void theBoundsOfEachRangeAreAccepted() {
    final MoreLikeThisConfig config = MoreLikeThisConfig.fromOptions(new FunctionOptions("test",
        Map.of("minTermFreq", 0, "minDocFreq", 0, "minWordLen", 0, "maxWordLen", 0, "maxQueryTerms", 1, "maxSourceDocs", 1,
            "maxDocFreqPercent", 1.0), MoreLikeThisConfig.OPTION_KEYS));

    assertThat(config.getMaxQueryTerms()).isEqualTo(1);
    assertThat(config.getMaxSourceDocs()).isEqualTo(1);
    assertThat(config.getMaxDocFreqPercent()).isEqualTo(1.0f);
    assertThat(new MoreLikeThisConfig().setMaxDocFreqPercent(null).getMaxDocFreqPercent()).isNull();
    assertThat(similar("{minTermFreq: 0, minDocFreq: 0, maxQueryTerms: 1, maxDocFreqPercent: 1.0}")).containsExactly(1);
  }

  @Test
  void aWordLengthRangeNoTermCanFitIsRefused() {
    final String message = "'minWordLen' (6) must not be greater than 'maxWordLen' (3)";
    assertThatThrownBy(() -> MoreLikeThisConfig.fromOptions(
        new FunctionOptions("test", Map.of("minWordLen", 6, "maxWordLen", 3), MoreLikeThisConfig.OPTION_KEYS)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
    assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject().put("minWordLen", 6).put("maxWordLen", 3)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
    assertThatThrownBy(() -> similar("{minTermFreq: 1, minDocFreq: 1, minWordLen: 6, maxWordLen: 3}")).hasStackTraceContaining(message);

    // maxWordLen 0 means no maximum, and a range of one length is a valid range
    assertThat(MoreLikeThisConfig.fromJSON(new JSONObject().put("minWordLen", 6).put("maxWordLen", 0)).getMinWordLen()).isEqualTo(6);
    assertThat(similar("{minTermFreq: 1, minDocFreq: 1, minWordLen: 5, maxWordLen: 5}")).containsExactly(1);
    // the setters can still be chained in any order: the pair is checked once every option is applied
    assertThat(new MoreLikeThisConfig().setMaxWordLen(3).setMinWordLen(6).setMaxWordLen(8).getMinWordLen()).isEqualTo(6);
  }

  @Test
  void aNullMaxDocFreqPercentMeansNoLimit() {
    final Map<String, Object> options = new HashMap<>();
    options.put("maxDocFreqPercent", null);
    assertThat(MoreLikeThisConfig.fromOptions(new FunctionOptions("test", options, MoreLikeThisConfig.OPTION_KEYS))
        .getMaxDocFreqPercent()).isNull();
    assertThat(MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": null}")).getMaxDocFreqPercent()).isNull();
    assertThat(similar("{minTermFreq: 1, minDocFreq: 1, maxDocFreqPercent: null}")).containsExactly(1);
  }

  @Test
  void theJsonFormReadsMaxDocFreqPercentLikeTheMapForm() {
    // a string holding a number is read as the number, as the map form and the other JSON options do, never silently ignored
    assertThat(MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": \"0.5\"}")).getMaxDocFreqPercent()).isEqualTo(0.5f);
    assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": \"7\"}")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'maxDocFreqPercent' must be a fraction");
    assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": \"half\"}")))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'maxDocFreqPercent'");
    // an array is no number, even with one element
    assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": [0.5]}")))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'maxDocFreqPercent'");
    assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxQueryTerms\": [5]}")))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'maxQueryTerms'");
  }

  @Test
  void theJsonFormRefusesAnIntegerOptionThatIsNotAWholeInt() {
    // narrowed with intValue(), -0.5 read as 0 and -4294967295 as 1, both passing the range check
    for (final String json : List.of("{\"minTermFreq\": -0.5}", "{\"maxQueryTerms\": -4294967295}", "{\"maxQueryTerms\": 2.5}"))
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject(json))).as(json).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("must be an integer");

    final MoreLikeThisConfig config = MoreLikeThisConfig.fromJSON(new JSONObject("{\"minTermFreq\": 0, \"maxQueryTerms\": 1, \"other\": 7}"));
    assertThat(config.getMinTermFreq()).isEqualTo(0);
    assertThat(config.getMaxQueryTerms()).isEqualTo(1);
  }

  private void refused(final String option, final Number value, final String message) {
    assertThatThrownBy(() -> MoreLikeThisConfig.fromOptions(
        new FunctionOptions("test", Map.of(option, value), MoreLikeThisConfig.OPTION_KEYS))).as(option + " " + value)
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
    assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject().put(option, value))).as(option + " " + value)
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
    // the SQL function answers the same refusal, not a raw "Illegal Capacity" or an empty result
    final String options = option.startsWith("min") && option.endsWith("Freq") ?
        "{" + option + ": " + value + "}" :
        "{minTermFreq: 1, minDocFreq: 1, " + option + ": " + value + "}";
    assertThatThrownBy(() -> similar(options)).as(option + " " + value)
        .hasStackTraceContaining(message);
  }

  private List<Integer> similar(final String options) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT id FROM D WHERE SEARCH_INDEX_MORE('D[t]', [" + source + "], " + options + ") = true ORDER BY id")) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }
}
