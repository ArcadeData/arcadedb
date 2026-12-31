/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.index.Term;
import org.apache.lucene.queryparser.charstream.FastCharStream;
import org.apache.lucene.queryparser.classic.MultiFieldQueryParser;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.queryparser.classic.QueryParserConstants;
import org.apache.lucene.queryparser.classic.QueryParserTokenManager;
import org.apache.lucene.queryparser.classic.Token;
import org.apache.lucene.queryparser.classic.TokenMgrError;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.TermRangeQuery;

import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Builds the parsers of the full-text query syntax. They are Lucene's classic parsers but for two clauses, the regexp
 * ({@code /pattern/}) and the wildcard ({@code te?t*}) ones: Lucene compiles each of them into an automaton while it parses, which
 * the {@link FullTextQueryExecutor} never uses, as it matches the keys of the index with {@link java.util.regex.Pattern} under the
 * shared regex deadline. These parsers keep the text of the clause in a query that holds nothing else, so parsing a clause costs
 * what its text is long.
 * <p>
 * It also states how large a query may be: {@link #checkText} and {@link #checkTree} refuse a query that goes past
 * {@link #MAX_PARENTHESES_DEPTH}, {@link #MAX_GROUP_DEPTH} or {@link #MAX_CLAUSES}, before and after it is parsed. {@link #checkTree}
 * also refuses the clauses that Lucene parses and the executor cannot answer (a range, {@code *:*}).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class FullTextQueryParsers {
  /**
   * Levels of groups a parsed query may nest, a boosted group or clause ({@code (a b)^2}) counting as one more, and the OR of a field
   * list a restricted search expands each clause into as well. Elasticsearch allows 20 levels of bool queries.
   */
  static final int MAX_GROUP_DEPTH = 16;

  /** Clauses, groups included, a parsed query may hold in all: Lucene's own limit of 1024 applies to each group alone. */
  static final int MAX_CLAUSES = 16_384;

  /**
   * Levels of parentheses the text of a query may open, checked before it is parsed. Looser than {@link #MAX_GROUP_DEPTH}: a group
   * of one clause is the clause, so {@code ((((a))))} nests no group at all.
   */
  static final int MAX_PARENTHESES_DEPTH = 64;

  /**
   * Lexical elements (words, operators, field names, parentheses, a quoted phrase being one) the text of a query may hold, checked
   * before it is parsed, as the parser keeps every clause it reads until the whole text is read. No query within
   * {@link #MAX_CLAUSES} comes close.
   */
  static final int MAX_LEXEMES = MAX_CLAUSES * 10;

  /** Tokens the analyzer may make of all the clauses of one query, the words of its phrases included. */
  static final int MAX_ANALYZED_TOKENS = MAX_CLAUSES * 10;

  private FullTextQueryParsers() {
  }

  /**
   * Refuses a query whose parentheses nest deeper than {@link #MAX_PARENTHESES_DEPTH}, or that holds more than
   * {@link #MAX_LEXEMES} lexical elements, before it reaches the parser. Both are told by the parser's own lexer, which knows the
   * parentheses inside a quoted phrase, a regexp, a range or after a backslash from the ones that open a group. A text that does
   * not even split into tokens is left to the parser to refuse.
   *
   * @throws FullTextQueryParseException when the text is over one of the two limits
   */
  static void checkText(final String text) {
    if (text == null)
      return;

    // The parentheses of a text cannot nest deeper than there are opening ones, and it cannot hold more lexical elements than
    // characters: the usual query is cleared by this pass alone
    int opening = 0;
    for (int i = 0, length = text.length(); i < length && opening <= MAX_PARENTHESES_DEPTH; i++)
      if (text.charAt(i) == '(')
        opening++;
    if (opening > MAX_PARENTHESES_DEPTH || text.length() > MAX_LEXEMES)
      checkLexemes(text);
  }

  private static void checkLexemes(final String text) {
    final QueryParserTokenManager tokens = new QueryParserTokenManager(new FastCharStream(new StringReader(text)));
    int depth = 0;
    int lexemes = 0;
    try {
      for (Token token = tokens.getNextToken(); token.kind != QueryParserConstants.EOF; token = tokens.getNextToken()) {
        if (++lexemes > MAX_LEXEMES)
          throw new FullTextQueryParseException("Invalid search query: more than " + MAX_LEXEMES + " words and operators");
        if (token.kind == QueryParserConstants.LPAREN) {
          if (++depth > MAX_PARENTHESES_DEPTH)
            throw new FullTextQueryParseException(
                "Invalid search query: parentheses nest deeper than " + MAX_PARENTHESES_DEPTH + " levels");
        } else if (token.kind == QueryParserConstants.RPAREN && depth > 0)
          depth--;
      }
    } catch (final TokenMgrError e) {
      // not a text the parser can read: it refuses it with the position of the fault
    }
  }

  /**
   * Refuses a parsed query whose groups nest deeper than {@link #MAX_GROUP_DEPTH}, or that holds more than {@link #MAX_CLAUSES}
   * clauses, or that holds a clause the {@link FullTextQueryExecutor} cannot answer: a range ({@code [a TO d]}) or the match-all
   * clause ({@code *:*}), which the parser reads and the executor would drop, so that the query answered what it was not asked
   * (issue #14147). It reads the query one level at a time instead of recursing: it is not known to be small yet.
   *
   * @throws FullTextQueryParseException when the query is too deep or too large, or holds a clause that cannot be answered
   */
  static void checkTree(final Query root) {
    List<Query> level = List.of(root);
    int depth = 0;
    int clauses = 0;
    while (!level.isEmpty()) {
      final List<Query> below = new ArrayList<>();
      for (final Query query : level) {
        if (query instanceof final BooleanQuery group) {
          for (final BooleanClause clause : group.clauses())
            below.add(clause.query());
        } else if (query instanceof final BoostQuery boost)
          below.add(boost.getQuery());
        else if (query instanceof TermRangeQuery)
          throw new FullTextQueryParseException("Invalid search query: a range clause ([a TO b]) is not supported");
        else if (query instanceof MatchAllDocsQuery)
          throw new FullTextQueryParseException("Invalid search query: the match-all clause (*:*) is not supported");
      }
      if (below.isEmpty())
        return;
      if (++depth > MAX_GROUP_DEPTH)
        throw new FullTextQueryParseException("Invalid search query: groups nest deeper than " + MAX_GROUP_DEPTH + " levels");
      clauses += below.size();
      if (clauses > MAX_CLAUSES)
        throw new FullTextQueryParseException("Invalid search query: more than " + MAX_CLAUSES + " clauses");
      level = below;
    }
  }

  /**
   * Compiles the pattern of a {@code /pattern/} clause.
   *
   * @throws FullTextQueryParseException when the pattern is malformed: it is the caller's mistake, the same as any other query
   *                                     that does not parse, and a clause that silently matched nothing would also change the
   *                                     answer of the query around it (issue #14673)
   */
  static Pattern compileRegexp(final String regexp) {
    return compileRegexp(regexp, regexp);
  }

  /**
   * Compiles the pattern of a {@code /pattern/} clause once the analyzer folded its literal text (see
   * {@link #foldRegexpLiterals}).
   *
   * @param folded    the pattern to compile
   * @param asWritten the pattern of the query, which is the one the error names: the caller wrote that one
   *
   * @throws FullTextQueryParseException when the pattern is malformed
   */
  static Pattern compileRegexp(final String folded, final String asWritten) {
    try {
      return Pattern.compile(folded);
    } catch (final PatternSyntaxException e) {
      final String foldedTo = folded.equals(asWritten) ? "" : " (folded by the analyzer to /" + folded + "/)";
      throw new FullTextQueryParseException(
          "Invalid search query: malformed regular expression /" + asWritten + "/" + foldedTo + ": " + e.getDescription(), e);
    }
  }

  /**
   * Folds the literal text of a regular expression and leaves its syntax as written. The analyzer folds a pattern the way it
   * folds the tokens it stores (lower-casing, for the standard one), and in a regular expression the case of a letter is syntax
   * in three places: after a backslash ({@code \D} is the opposite of {@code \d}, {@code \p{L}} is a class and {@code \p{l}} is
   * none), in the name of a group ({@code (?<Name>} and {@code \k<Name>}) and in the inline flags ({@code (?U)}). Folding the
   * whole text turned a well-formed pattern into another one, or into one that does not compile (issue #14673). The text between
   * {@code \Q} and {@code \E} is literal, and is folded.
   *
   * @param fold what the analyzer does to a literal text
   */
  static String foldRegexpLiterals(final String regexp, final UnaryOperator<String> fold) {
    if (regexp.indexOf('\\') < 0 && !regexp.contains("(?"))
      // no syntax a folding can change: the usual pattern
      return fold.apply(regexp);

    final int length = regexp.length();
    final StringBuilder folded = new StringBuilder(length);
    int literalFrom = 0;
    int i = 0;
    // a parenthesis is a literal inside a character class: [(?I] is three characters, and the I is folded
    int classDepth = 0;
    int firstOfClass = -1;
    while (i < length) {
      final char current = regexp.charAt(i);
      if (current == '[') {
        classDepth++;
        // a ] that comes first in a class, or first after its ^, is a literal and does not close it
        firstOfClass = i + 1 < length && regexp.charAt(i + 1) == '^' ? i + 2 : i + 1;
      } else if (current == ']' && classDepth > 0 && i != firstOfClass)
        classDepth--;

      final int end = current == '(' && classDepth > 0 ? i : caseSensitiveSyntaxEnd(regexp, i);
      if (end == i) {
        i++;
        continue;
      }
      if (i > literalFrom)
        folded.append(fold.apply(regexp.substring(literalFrom, i)));
      folded.append(regexp, i, end);
      // the escapes before this one were read in pairs, so this backslash is not the second of an escaped backslash
      final boolean quotation = regexp.charAt(i) == '\\' && end == i + 2 && regexp.charAt(i + 1) == 'Q';
      i = end;
      if (quotation) {
        // literal up to \E, or to the end of the pattern
        final int closing = regexp.indexOf("\\E", end);
        final int quotedTo = closing < 0 ? length : closing;
        if (quotedTo > end)
          folded.append(fold.apply(regexp.substring(end, quotedTo)));
        if (closing >= 0)
          folded.append("\\E");
        i = closing < 0 ? length : closing + 2;
      }
      literalFrom = i;
    }
    if (length > literalFrom)
      folded.append(fold.apply(regexp.substring(literalFrom)));
    return folded.toString();
  }

  /**
   * Where the construct that starts at {@code from} ends, when its letters are syntax: an escape sequence with its argument, the
   * name of a named group, the inline flags. Answers {@code from} for anything else.
   */
  private static int caseSensitiveSyntaxEnd(final String regexp, final int from) {
    final int length = regexp.length();
    final char first = regexp.charAt(from);
    if (first == '\\') {
      if (from + 1 >= length)
        return length;
      final char escaped = regexp.charAt(from + 1);
      final boolean braced = from + 2 < length && regexp.charAt(from + 2) == '{';
      return switch (escaped) {
        case 'p', 'P' -> braced ? endAfter(regexp, '}', from + 3) : Math.min(from + 3, length);
        case 'x' -> braced ? endAfter(regexp, '}', from + 3) : Math.min(from + 4, length);
        case 'N' -> braced ? endAfter(regexp, '}', from + 3) : from + 2;
        case 'k' -> from + 2 < length && regexp.charAt(from + 2) == '<' ? endAfter(regexp, '>', from + 3) : from + 2;
        case 'u' -> Math.min(from + 6, length);
        case 'c' -> Math.min(from + 3, length);
        default -> Character.isHighSurrogate(escaped) ? Math.min(from + 3, length) : from + 2;
      };
    }
    if (first == '(' && from + 1 < length && regexp.charAt(from + 1) == '?') {
      int end = from + 2;
      if (end + 1 < length && regexp.charAt(end) == '<' && regexp.charAt(end + 1) != '=' && regexp.charAt(end + 1) != '!')
        // (?<name>, and not the look-behinds (?<= and (?<!
        return endAfter(regexp, '>', end + 1);
      // (?idmsuxU-idmsuxU) and (?idmsuxU-idmsuxU: ; none for (?: (?= (?! (?>
      while (end < length && (regexp.charAt(end) == '-' || Character.isLetter(regexp.charAt(end))))
        end++;
      return end;
    }
    return from;
  }

  /** The position after the first {@code closing} found from {@code from}, or the end of the text when there is none. */
  private static int endAfter(final String text, final char closing, final int from) {
    final int found = text.indexOf(closing, from);
    return found < 0 ? text.length() : found + 1;
  }

  /**
   * @param defaultField     the field a clause targets when it is not field-qualified
   * @param restrictedFields the fields an unqualified clause is expanded over, or null to leave it on {@code defaultField}
   */
  static QueryParser create(final String defaultField, final String[] restrictedFields, final Analyzer analyzer) {
    return restrictedFields != null ? new RestrictedFieldsParser(restrictedFields, analyzer) : new SingleFieldParser(defaultField, analyzer);
  }

  /** Passes the tokens of one clause through, counting them towards the {@link #MAX_ANALYZED_TOKENS} of its query. */
  private static final class CountedTokens extends TokenFilter {
    private final int[] count;

    private CountedTokens(final TokenStream input, final int[] count) {
      super(input);
      this.count = count;
    }

    @Override
    public boolean incrementToken() throws IOException {
      if (!input.incrementToken())
        return false;
      if (++count[0] > MAX_ANALYZED_TOKENS)
        throw new FullTextQueryParseException("Invalid search query: more than " + MAX_ANALYZED_TOKENS + " analyzed tokens");
      return true;
    }
  }

  private static final class SingleFieldParser extends QueryParser {
    private final int[] analyzedTokens = new int[1];

    private SingleFieldParser(final String defaultField, final Analyzer analyzer) {
      super(defaultField, analyzer);
    }

    @Override
    protected Query createFieldQuery(final TokenStream source, final BooleanClause.Occur operator, final String field,
        final boolean quoted, final int phraseSlop) {
      return super.createFieldQuery(new CountedTokens(source, analyzedTokens), operator, field, quoted, phraseSlop);
    }

    /**
     * Keeps the pattern as written. Lucene's own method folds the whole text with the analyzer first, the letters of the syntax
     * included (see {@link #foldRegexpLiterals}): the executor folds the literal text when it matches.
     */
    @Override
    protected Query getRegexpQuery(final String field, final String termStr) {
      return new RegexpClause(new Term(field, termStr));
    }

    @Override
    protected Query newWildcardQuery(final Term term) {
      return new WildcardClause(term);
    }
  }

  private static final class RestrictedFieldsParser extends MultiFieldQueryParser {
    private final int[] analyzedTokens = new int[1];

    private RestrictedFieldsParser(final String[] fields, final Analyzer analyzer) {
      super(fields, analyzer);
    }

    @Override
    protected Query createFieldQuery(final TokenStream source, final BooleanClause.Occur operator, final String field,
        final boolean quoted, final int phraseSlop) {
      return super.createFieldQuery(new CountedTokens(source, analyzedTokens), operator, field, quoted, phraseSlop);
    }

    /** Keeps the pattern as written, as the single-field parser does, once the clause is on one field. */
    @Override
    protected Query getRegexpQuery(final String field, final String termStr) throws ParseException {
      // an unqualified clause: the parent expands it over the fields, and calls back here with each of them
      return field == null ? super.getRegexpQuery(null, termStr) : new RegexpClause(new Term(field, termStr));
    }

    @Override
    protected Query newWildcardQuery(final Term term) {
      return new WildcardClause(term);
    }
  }

  /**
   * A clause that matches index keys by their text: the term it carries, and nothing a search of a Lucene index would need. It is
   * parsed, then read by the executor, and never run against a Lucene index.
   */
  abstract static class TermPatternClause extends Query {
    private final Term term;

    private TermPatternClause(final Term term) {
      this.term = term;
    }

    Term getTerm() {
      return term;
    }

    @Override
    public void visit(final QueryVisitor visitor) {
      if (visitor.acceptField(term.field()))
        visitor.visitLeaf(this);
    }

    @Override
    public boolean equals(final Object other) {
      return sameClassAs(other) && term.equals(((TermPatternClause) other).term);
    }

    @Override
    public int hashCode() {
      return 31 * classHash() + term.hashCode();
    }
  }

  /** A {@code /pattern/} clause. */
  static final class RegexpClause extends TermPatternClause {
    private RegexpClause(final Term term) {
      super(term);
      // Refused while the query is parsed, before any index work. The compiled pattern is not kept: the executor matches
      // another one, this text with its literals folded by the analyzer of the field the clause is matched on
      compileRegexp(term.text());
    }

    @Override
    public String toString(final String field) {
      final Term term = getTerm();
      final StringBuilder buffer = new StringBuilder();
      if (!term.field().equals(field))
        buffer.append(term.field()).append(':');
      return buffer.append('/').append(term.text()).append('/').toString();
    }
  }

  /** A clause with {@code *} and {@code ?} in it. */
  static final class WildcardClause extends TermPatternClause {
    private WildcardClause(final Term term) {
      super(term);
    }

    @Override
    public String toString(final String field) {
      final Term term = getTerm();
      final StringBuilder buffer = new StringBuilder();
      if (!term.field().equals(field))
        buffer.append(term.field()).append(':');
      return buffer.append(term.text()).toString();
    }
  }
}
