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
package com.arcadedb.query.literal;

import com.arcadedb.log.LogManager;
import com.arcadedb.utility.SegmentedLRUCache;
import org.antlr.v4.runtime.Token;

import java.lang.ref.SoftReference;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * A statement cache that lets queries differing only in their literal values share one parsed statement and one plan (issue
 * #8307). Text-to-query generators, GraphRAG tools and query builders write their values into the text, so without this every
 * value is a new cache key, parsed and planned from scratch.
 * <p>
 * A lookup first tries the text as it is, so a parameterized or repeated statement costs exactly what it did before. A text
 * whose literals were extracted is remembered too, with its generated key and values, so repeating it costs one map lookup
 * and a copy of its values rather than a lex (issue #9714). On a miss the text is lexed (with the language's own lexer, so a
 * literal is exactly what the grammar calls one) and the literals the language's POLICY allows are replaced with generated
 * parameters: the resulting text is the cache key, and the replaced values are returned to be bound like any parameter the
 * caller supplied.
 * <p>
 * The policy is decided once per SHAPE (see {@link LiteralScan}) on the parse tree of the first text of that shape, by
 * {@link #parseAndClassify}: a literal is extracted only where a parameter means exactly what the literal meant, which each
 * language spells out position by position (a projection the column name is taken from, SKIP and LIMIT, a DDL statement, and so
 * on stay literal). The safe answer is always "keep it": a kept literal stays in the key, which then behaves exactly like the
 * text-keyed cache this replaces.
 *
 * @param <S> the parsed statement type
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public abstract class LiteralParameterizer<S> {
  /** Prefix of every generated parameter name. A text that already mentions it is never parameterized. */
  public static final String PARAMETER_PREFIX = "__lit_";

  /** Policy bit: the literal becomes a parameter. */
  public static final byte STRIP      = 1;
  /** Policy bit: the minus token in front of the literal is part of it, and moves into the parameter value. */
  public static final byte WITH_MINUS = 2;
  /** Policy bit with a meaning of the language's own, read by {@link #literalValue}. */
  public static final byte LANGUAGE   = 4;

  private static final byte[] KEEP_ALL     = new byte[0];
  /**
   * Beyond this many literals a text is keyed as written: the shape records literal positions in one character each. Such a
   * text is the data of a bulk write written in, and only an exact resend would share its entry, so it is not cached either, on
   * any path (see {@link #parseAsWritten}): its parse tree holds a node chain per literal, 17 to 34 times the text, for as long
   * as the entry lives (issue #12350). The parsers apply the same limit to the plan caches: a statement parsed from such a text is
   * never planned into one either, its plan being keyed by a text that holds every literal (issue #12605).
   */
  public static final  int    MAX_LITERALS = 4096;
  /**
   * A text longer than this many characters is parsed for its execution and not cached, in the statement cache or in a plan
   * cache: what an entry holds grows with its text.
   */
  public static final  int    MAX_CACHED_TEXT_LENGTH = 64 * 1024;
  /**
   * What a cached statement and its plan hold in the heap for each character of the text, measured on the statements that hold the
   * most (a long list of columns).
   */
  private static final int    HEAP_BYTES_PER_CACHED_CHARACTER = 551;
  /**
   * The most characters of text the entries of one statement cache, or of one plan cache, add up to, whatever their number: an
   * estimate of a sixteenth of the maximum heap. Counted by the length of the keys, so nothing walks what an entry holds.
   */
  public static final  long   MAX_CACHED_TEXT_TOTAL  = maxCachedTextTotal(Runtime.getRuntime().maxMemory());

  private final SegmentedLRUCache<String, Lookup<S>> statements;
  private final SegmentedLRUCache<String, byte[]>    policies;
  /**
   * The lookup of the last text too big to cache (see {@link #MAX_LITERALS} and {@link #MAX_CACHED_TEXT_LENGTH}), so a caller
   * that analyzes a statement before it executes it - classifying it as DDL or as read-only, which the statement cache makes free
   * for every other text - does not parse a bulk text twice. One entry, held softly: it is replaced by the next bulk text and
   * gives way to the heap before anything else does, so it never grows into the retention it exists to avoid.
   */
  private volatile SoftReference<Lookup<S>>          lastBulk;
  /**
   * Texts whose literals were extracted, by the text as written: the generated key and the extracted values (issue #9714). Kept
   * apart from {@link #statements}, so the one-off texts of a workload that writes its values in never push out the statements
   * it keeps re-running. No statement is held here: a hit resolves it in {@link #statements} by its key, which stays the one
   * owner of every statement, and a key no longer there sends the text down the lexing path. The values held here are never
   * handed out: each hit gets its own copy of the map. The copy is shallow, which is enough because a value is always an
   * immutable scalar: {@link #literalValue} answers what the parser gives one literal token (a number or a string), never a
   * collection.
   * <p>
   * Guarded by the monitor of {@link #statements}, not by one of its own: a hit reads both, and one lock acquisition costs less
   * than two on the path every repeated query takes (issue #9818).
   */
  private final SegmentedLRUCache<String, ExtractedText> parameterizedTexts;

  /**
   * The generated key of a text and the literal values extracted from it, as parallel arrays by generated parameter name (a hit
   * fills a map of its own from them, which costs no entry iterator). Never compared or printed: the arrays make the record's
   * {@code equals}, {@code hashCode} and {@code toString} reference-based.
   */
  private record ExtractedText(String cacheKey, String[] names, Object[] values) {
    private static ExtractedText of(final String cacheKey, final Map<String, Object> parameters) {
      final String[] names = new String[parameters.size()];
      final Object[] values = new Object[names.length];
      int i = 0;
      for (final Map.Entry<String, Object> entry : parameters.entrySet()) {
        names[i] = entry.getKey();
        values[i++] = entry.getValue();
      }
      return new ExtractedText(cacheKey, names, values);
    }

    private Map<String, Object> newParameters() {
      final Map<String, Object> parameters = HashMap.newHashMap(names.length);
      for (int i = 0; i < names.length; i++)
        parameters.put(names[i], values[i]);
      return parameters;
    }
  }

  /**
   * A statement found or parsed for a query text.
   *
   * @param statement  the parsed statement, shared by every text with the same key
   * @param cacheKey   the key the statement is cached under: the text itself, or the text with the extracted literals replaced
   *                   by parameters. A plan cache must use this key, not the text
   * @param parameters the extracted literal values by generated parameter name, or null when nothing was extracted
   */
  public record Lookup<S>(S statement, String cacheKey, Map<String, Object> parameters) {

    /**
     * Merges the extracted literal values into the caller's parameters. Returns {@code callerParameters} itself when nothing
     * was extracted, so the common path allocates nothing, and the extracted map itself when the caller has none: that map is
     * built for this lookup alone (a cached {@code Lookup} never carries one), so the execution owns it.
     */
    public Map<String, Object> mergeParameters(final Map<String, Object> callerParameters) {
      if (parameters == null)
        return callerParameters;
      if (callerParameters == null || callerParameters.isEmpty())
        return parameters;
      final Map<String, Object> merged = new HashMap<>(callerParameters.size() + parameters.size() + 2);
      merged.putAll(callerParameters);
      merged.putAll(parameters);
      return merged;
    }
  }

  protected LiteralParameterizer(final int size) {
    this.statements = new SegmentedLRUCache<>(size, MAX_CACHED_TEXT_TOTAL, String::length);
    this.policies = new SegmentedLRUCache<>(size, MAX_CACHED_TEXT_TOTAL, String::length);
    this.parameterizedTexts = new SegmentedLRUCache<>(size, MAX_CACHED_TEXT_TOTAL, String::length);
  }

  static long maxCachedTextTotal(final long maxHeap) {
    // Heap is unbounded (no -Xmx): what a 2 GB heap gives
    return (maxHeap == Long.MAX_VALUE ? 2L * 1024 * 1024 * 1024 : maxHeap) / 16 / HEAP_BYTES_PER_CACHED_CHARACTER;
  }

  /**
   * Returns the statement for a text exactly as written, parsing and caching it on a miss. No literal is extracted.
   */
  public Lookup<S> lookupAsWritten(final String text) {
    Lookup<S> cached;
    synchronized (statements) {
      cached = statements.get(text);
    }
    if (cached != null)
      return cached;
    final Lookup<S> bulk = recentBulk(text);
    if (bulk != null)
      return bulk;
    checkLength(text);
    return parseAsWritten(text);
  }

  /**
   * Returns the statement for a text, extracting its literals into parameters when {@code parameterize} is true and the
   * language's policy allows it.
   * <p>
   * The exact-text lookup that comes first also finds a statement cached under a generated key, when a caller sends that key
   * as its own text (a query that writes {@code $__lit_i0} itself). That is the same statement its own parse would build, and
   * the lookup carries no extracted value: like any parameter the text references, {@code __lit_i0} is the caller's to bind.
   */
  public Lookup<S> lookup(final String text, final boolean parameterize) {
    // EVERY HIT TAKES THE ONE LOCK ONCE (ISSUE #9818): THE TEXT AS WRITTEN, THEN THE TEXT REMEMBERED AS EXTRACTED AND THE
    // STATEMENT UNDER ITS KEY. A remembered text was eligible when it was remembered, so the scan for the generated-name prefix
    // is paid only by a text never seen before.
    Lookup<S> cached;
    ExtractedText extracted = null;
    synchronized (statements) {
      cached = statements.get(text);
      if (cached != null)
        return cached;

      if (parameterize) {
        extracted = parameterizedTexts.get(text);
        if (extracted != null)
          cached = statements.get(extracted.cacheKey());
      }
    }
    if (cached != null)
      // the map is filled outside the lock: the remembered values are never modified after they were remembered
      return new Lookup<>(cached.statement(), extracted.cacheKey(), extracted.newParameters());

    final Lookup<S> bulk = recentBulk(text);
    if (bulk != null)
      return bulk;

    // before the literals are looked at: whether a text is accepted does not depend on a shorter one of its shape being cached
    checkLength(text);

    if (text.length() > MAX_CACHED_TEXT_LENGTH)
      // nothing is made of its literals either: every cache below would keep the text
      return parseBulk(text, null);

    if (!parameterize || !LiteralScan.isEligible(text))
      return parseAsWritten(text);

    // from here on the scan has counted the literals: no path below counts them again
    final LiteralScan scan = scan(text);
    if (scan == null)
      return parseAndCache(text, null);
    if (scan.isBulk())
      return parseBulk(text, scan);
    if (scan.size() == 0)
      return parseAndCache(text, scan);

    final String shape = scan.getShape();
    byte[] policy;
    synchronized (policies) {
      policy = policies.get(shape);
    }

    if (policy == null) {
      // FIRST TEXT OF THIS SHAPE: PARSE IT AS WRITTEN (ITS ERRORS ARE THE ONES THE CALLER MUST SEE) AND DECIDE ON ITS TREE
      final Classified<S> classified = parseAndClassify(text, scan);
      policy = classified.policy();
      keepIdenticalLiteralsTogether(scan, policy);
      if (!stripsAny(policy))
        policy = KEEP_ALL;
      synchronized (policies) {
        // Two threads can meet a new shape at once and both classify it, to the same policy. One that arrives after the shape
        // was demoted to KEEP_ALL (its parameterized text failed to parse) must not undo the demotion, or every later text
        // would try that parse again.
        final byte[] existing = policies.get(shape);
        if (existing == null)
          policies.put(shape, policy);
        else
          policy = existing;
      }
      if (policy == KEEP_ALL)
        return cache(text, classified.statement());
      // The statement as written answers this text, and is not cached: a shape seen once (every text of a workload that never
      // repeats one) costs one parse and the classification walk, never a second parse for a parameterized statement nobody
      // reuses. The second text of the shape builds it.
      return new Lookup<>(classified.statement(), text, null);
    } else if (policy == KEEP_ALL)
      return parseAndCache(text, scan);

    final Map<String, Object> values = new HashMap<>();
    final String key = buildKey(scan, policy, values);
    if (key == null || key.length() > MAX_CACHED_TEXT_LENGTH)
      // A VALUE THE LANGUAGE CANNOT REPRESENT (AN OVERFLOW): THE TEXT AS WRITTEN RAISES THE PARSER'S OWN ERROR.
      // OR THE PARAMETER NAMES TOOK THE KEY PAST THE LENGTH A CACHE KEEPS: THE TEXT AS WRITTEN IS WITHIN IT
      return parseAndCache(text, scan);

    synchronized (statements) {
      cached = statements.get(key);
    }
    if (cached == null) {
      final S template;
      try {
        template = parse(key);
      } catch (final RuntimeException e) {
        // THE GRAMMAR REFUSES A PARAMETER WHERE THE POLICY PUT ONE: NEVER EXTRACT FROM THIS SHAPE AGAIN
        LogManager.instance().log(this, Level.FINE, "Literals of the query are not extracted, its parameterized text does not parse: %s",
            e, key);
        synchronized (policies) {
          policies.put(shape, KEEP_ALL);
        }
        return parseAndCache(text, scan);
      }
      cached = cache(key, template);
    }
    final ExtractedText remembered = ExtractedText.of(key, values);
    synchronized (statements) {
      parameterizedTexts.put(text, remembered);
    }
    return new Lookup<>(cached.statement(), key, values);
  }

  /**
   * Whether a lexed text holds more literals than a shape records ({@link #MAX_LITERALS}), counted over the default-channel
   * tokens with the predicate the language's {@link #scan} uses, so the statement and the plan caches agree on which texts are
   * bulk. A parser asks it of the tokens it already read, so nothing is lexed again, and a text with no more tokens than the
   * limit is not walked (issue #12605).
   *
   * @param tokens    every token of the text, as the parser's buffered stream holds them
   * @param isLiteral the literal tokens the language's scan records
   */
  public static boolean holdsMoreLiteralsThanAShape(final List<? extends Token> tokens, final Predicate<Token> isLiteral) {
    if (tokens.size() <= MAX_LITERALS)
      return false;
    int literals = 0;
    for (final Token token : tokens)
      if (token.getChannel() == Token.DEFAULT_CHANNEL && isLiteral.test(token) && ++literals > MAX_LITERALS)
        return true;
    return false;
  }

  public boolean contains(final String text) {
    synchronized (statements) {
      return statements.containsKey(text);
    }
  }

  public int size() {
    synchronized (statements) {
      return statements.size();
    }
  }

  public void clear() {
    // both under the one lock, so no lookup can find a remembered text whose statement was just cleared, or the reverse
    synchronized (statements) {
      statements.clear();
      parameterizedTexts.clear();
    }
    synchronized (policies) {
      policies.clear();
    }
    lastBulk = null;
  }

  /** Empties the cache, as {@link #clear()}, and bounds it to {@code size} statements from now on (issue #10155). */
  public void resize(final int size) {
    synchronized (statements) {
      statements.resize(size);
      parameterizedTexts.resize(size);
    }
    synchronized (policies) {
      policies.resize(size);
    }
    lastBulk = null;
  }

  /** The text with the stripped literals replaced by parameter references, filling {@code values}; null if a value fails. */
  private String buildKey(final LiteralScan scan, final byte[] policy, final Map<String, Object> values) {
    final String text = scan.getText();
    final StringBuilder key = new StringBuilder(text.length() + 16);
    // the name given to each group of identical literals, by the group's first literal, so a literal written twice is one
    // parameter: the two occurrences then stay the same expression, which the projection-matching rules of both languages
    // compare by text. Members of a group extracted differently (one with a folded sign) get names of their own.
    final String[] names = new String[scan.size()];
    final byte[] namedAction = new byte[scan.size()];
    int last = 0;
    int ordinal = 0;
    for (int i = 0; i < scan.size(); i++) {
      final byte action = policy[i];
      if ((action & STRIP) == 0)
        continue;

      final boolean withMinus = (action & WITH_MINUS) != 0;
      final int start = withMinus ? scan.getMinusStart(i) : scan.getStart(i);
      final int end = scan.getEnd(i);

      // an identical literal met before, extracted the same way, already has the name
      final int group = scan.getDuplicateOf(i) < 0 ? i : scan.getDuplicateOf(i);
      String name = names[group] != null && namedAction[group] == action ? names[group] : null;

      if (name == null) {
        final Object value;
        try {
          value = literalValue(text, scan.getStart(i), end, withMinus, (action & LANGUAGE) != 0);
        } catch (final RuntimeException e) {
          return null;
        }
        name = PARAMETER_PREFIX + kind(value) + ordinal++;
        values.put(name, value);
        if (names[group] == null) {
          names[group] = name;
          namedAction[group] = action;
        }
      }

      key.append(text, last, start);
      appendParameter(key, name);
      last = end;
    }
    return key.append(text, last, text.length()).toString();
  }

  /**
   * Parses a text whose literals have not been counted, and caches it as written unless it is a bulk text (see
   * {@link #parseBulk}) or longer than {@link #MAX_CACHED_TEXT_LENGTH}. The count costs one lex of the text, paid only by a text
   * longer than {@link #MAX_LITERALS} characters: a literal takes a character at least, so a shorter one cannot exceed it.
   */
  private Lookup<S> parseAsWritten(final String text) {
    if (text.length() > MAX_CACHED_TEXT_LENGTH)
      return parseBulk(text, null);
    if (text.length() > MAX_LITERALS) {
      final LiteralScan scan = scan(text);
      if (scan != null && scan.isBulk())
        return parseBulk(text, scan);
      return parseAndCache(text, scan);
    }
    return parseAndCache(text, null);
  }

  /** Parses a text, from what its scan lexed when the scan kept that (see {@link #parse(String, LiteralScan)}), and caches it. */
  private Lookup<S> parseAndCache(final String text, final LiteralScan scan) {
    return cache(text, parse(text, scan));
  }

  /**
   * Parses a text with more literals than {@link #MAX_LITERALS}, or longer than {@link #MAX_CACHED_TEXT_LENGTH}, keyed as
   * written and not cached: its parse tree is a multiple of its size (issue #12350), and a bulk write is shared by an exact resend
   * only. The lookup is kept as {@link #lastBulk} for the caller that asks for the same text again at once.
   */
  private Lookup<S> parseBulk(final String text, final LiteralScan scan) {
    final Lookup<S> lookup = new Lookup<>(parse(text, scan), text, null);
    lastBulk = new SoftReference<>(lookup);
    return lookup;
  }

  /** The lookup of {@code text} when it is the last bulk text parsed and the heap still holds it, or null. */
  private Lookup<S> recentBulk(final String text) {
    final SoftReference<Lookup<S>> reference = lastBulk;
    if (reference == null)
      return null;
    final Lookup<S> lookup = reference.get();
    return lookup != null && lookup.cacheKey().equals(text) ? lookup : null;
  }

  private Lookup<S> cache(final String key, final S statement) {
    final Lookup<S> lookup = new Lookup<>(statement, key, null);
    synchronized (statements) {
      statements.put(key, lookup);
    }
    return lookup;
  }

  /**
   * Keeps every literal written identically to one that must stay: both languages compare expressions by their text, so an
   * extracted literal and its kept twin would make two equal expressions different.
   */
  private static void keepIdenticalLiteralsTogether(final LiteralScan scan, final byte[] policy) {
    final boolean[] keptGroup = new boolean[scan.size()];
    for (int i = 0; i < scan.size(); i++)
      if ((policy[i] & STRIP) == 0)
        keptGroup[scan.getDuplicateOf(i) < 0 ? i : scan.getDuplicateOf(i)] = true;
    for (int i = 0; i < scan.size(); i++)
      if (keptGroup[scan.getDuplicateOf(i) < 0 ? i : scan.getDuplicateOf(i)])
        policy[i] = 0;
  }

  private static boolean stripsAny(final byte[] policy) {
    for (final byte action : policy)
      if ((action & STRIP) != 0)
        return true;
    return false;
  }

  /**
   * A statement parsed from a text as written, and the policy decided on its parse tree.
   *
   * @param statement the parsed statement
   * @param policy    one action per literal of the scan: 0 to keep it, or {@link #STRIP} with {@link #WITH_MINUS} and
   *                  {@link #LANGUAGE} as needed
   */
  public record Classified<S>(S statement, byte[] policy) {
  }

  /** Refuses a text over the maximum length of a statement, raising the language's own parsing error. Asked of a text not cached. */
  protected abstract void checkLength(String text);

  /** Lexes the text and records its literal tokens, or returns null when the text must not be parameterized. */
  protected abstract LiteralScan scan(String text);

  /** Parses a text, raising the language's own parsing errors. */
  protected abstract S parse(String text);

  /**
   * Parses a text that {@code scan} has been through, raising the language's own parsing errors. A scan that kept the lexing of its
   * text ({@link LiteralScan#getLexed}) lets the language parse that and lex the text once, as the scan of a text longer than
   * {@link #MAX_LITERALS} characters does when it can (issue #13239); by default the text is lexed again. The scan is null when the
   * text was not scanned, or the scan found a lexer error that the parser reports with its own message.
   */
  protected S parse(final String text, final LiteralScan scan) {
    return parse(text);
  }

  /** Parses the text as written and decides, literal by literal, which ones become parameters. */
  protected abstract Classified<S> parseAndClassify(String text, LiteralScan scan);

  /**
   * The value the parser gives the literal written at {@code [start, end)} of {@code text}, negated when {@code withMinus}.
   * Must be exactly the value, and the Java type, the parser would put in the statement for it.
   *
   * @throws RuntimeException when the literal has no value (an overflow): the text is then parsed as written instead
   */
  protected abstract Object literalValue(String text, int start, int end, boolean withMinus, boolean languageFlag);

  /** A character naming the class of a value, embedded in the parameter name so values of different classes get different keys. */
  protected abstract char kind(Object value);

  /** Appends a reference to the generated parameter {@code name} in the language's syntax. */
  protected abstract void appendParameter(StringBuilder key, String name);
}
