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
package com.arcadedb.query.sql.method.misc;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.query.sql.method.conversion.SQLMethodAsString;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Hash a string supporting multiple algorithm, all those supported by JVM
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodHash extends AbstractSQLMethod {

  public static final String NAME = "hash";

  public static final String HASH_ALGORITHM = "SHA-256";

  public SQLMethodHash() {
    super(NAME, 0, 1);
  }

  @Override
  public String getSyntax() {
    return "hash([<algorithm>])";
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context,
      final Object[] params) {
    if (value == null)
      return null;

    final String algorithm = params.length > 0 && params[0] != null ? params[0].toString() : HASH_ALGORITHM;
    try {
      // A BINARY value is digested as the bytes it holds: decoding them first would map every invalid UTF-8 sequence to U+FFFD,
      // so different binaries would share a digest. For bytes that are valid UTF-8 the digest is that of b.asString(). Any other
      // value is digested as its text, an array as asString() reads it, never its JVM identity, which changed the digest with
      // every statement (issue #14950).
      if (value instanceof byte[] bytes)
        return createHash(bytes, algorithm);
      return createHash(SQLMethodAsString.toText(value), algorithm);

    } catch (final NoSuchAlgorithmException e) {
      // an algorithm the JVM does not provide is the caller's argument, not a server fault (issue #12020)
      throw new InvalidArgumentException("hash(): algorithm '" + InvalidArgumentException.quote(algorithm) + "' is not supported", e);
    }
  }

  public static String createHash(final String iInput, final String algorithm)
      throws NoSuchAlgorithmException {
    return createHash(iInput.getBytes(StandardCharsets.UTF_8), algorithm);
  }

  public static String createHash(final byte[] input, final String algorithm) throws NoSuchAlgorithmException {
    final MessageDigest msgDigest = MessageDigest.getInstance(algorithm != null ? algorithm : HASH_ALGORITHM);
    return byteArrayToHexStr(msgDigest.digest(input));
  }

  public static String byteArrayToHexStr(final byte[] data) {
    if (data == null)
      return null;

    final char[] chars = new char[data.length * 2];
    for (int i = 0; i < data.length; i++) {
      final byte current = data[i];
      final int hi = (current & 0xF0) >> 4;
      final int lo = current & 0x0F;
      chars[2 * i] = (char) (hi < 10 ? ('0' + hi) : ('A' + hi - 10));
      chars[2 * i + 1] = (char) (lo < 10 ? ('0' + lo) : ('A' + lo - 10));
    }
    return new String(chars);
  }

}
