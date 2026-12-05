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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function.text;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13802: the apoc.text encoding functions answer the values APOC 5.26.33 answers
 * (verified live against Neo4j 5.26.33 + APOC 5.26.33).
 */
class Issue13802TextEncodingTest {

  private final TextBase64Encode base64Encode = new TextBase64Encode();
  private final TextBase64Decode base64Decode = new TextBase64Decode();
  private final TextBase64UrlEncode base64UrlEncode = new TextBase64UrlEncode();
  private final TextBase64UrlDecode base64UrlDecode = new TextBase64UrlDecode();
  private final TextUrlEncode urlEncode = new TextUrlEncode();
  private final TextUrlDecode urlDecode = new TextUrlDecode();

  @Test
  void base64EncodesTheText() {
    assertThat(base64Encode.execute(new Object[] { "abc" }, null)).isEqualTo("YWJj");
    assertThat(base64Encode.execute(new Object[] { "héllo" }, null)).isEqualTo("aMOpbGxv");
    assertThat(base64Encode.execute(new Object[] { "" }, null)).isEqualTo("");
  }

  @Test
  void base64DecodesTheText() {
    assertThat(base64Decode.execute(new Object[] { "YWJj" }, null)).isEqualTo("abc");
    assertThat(base64Decode.execute(new Object[] { "aMOpbGxv" }, null)).isEqualTo("héllo");
  }

  @Test
  void base64UrlEncodesTheText() {
    assertThat(base64UrlEncode.execute(new Object[] { "abc?~" }, null)).isEqualTo("YWJjP34=");
  }

  @Test
  void base64UrlDecodesTheText() {
    assertThat(base64UrlDecode.execute(new Object[] { "YWJjP34-" }, null)).isEqualTo("abc?~>");
  }

  @Test
  void urlEncodesTheText() {
    assertThat(urlEncode.execute(new Object[] { "a b&c=d/e" }, null)).isEqualTo("a+b%26c%3Dd%2Fe");
  }

  @Test
  void urlDecodesTheText() {
    assertThat(urlDecode.execute(new Object[] { "a+b%26c%3Dd%2Fe" }, null)).isEqualTo("a b&c=d/e");
    assertThat(urlDecode.execute(new Object[] { "a%20b" }, null)).isEqualTo("a b");
  }

  @Test
  void aNullTextAnswersNull() {
    assertThat(base64Encode.execute(new Object[] { null }, null)).isNull();
    assertThat(base64Decode.execute(new Object[] { null }, null)).isNull();
    assertThat(base64UrlEncode.execute(new Object[] { null }, null)).isNull();
    assertThat(base64UrlDecode.execute(new Object[] { null }, null)).isNull();
    assertThat(urlEncode.execute(new Object[] { null }, null)).isNull();
    assertThat(urlDecode.execute(new Object[] { null }, null)).isNull();
  }
}
