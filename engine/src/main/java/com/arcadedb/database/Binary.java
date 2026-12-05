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
package com.arcadedb.database;

import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.UnsignedBytesComparator;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.io.IOException;
import java.io.InputStream;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.logging.Level;

/**
 * Binary data type. It is backed by Java Byte Buffers.
 * <br>
 * NOTE: This class is not thread safe and must be not used by multiple threads at the same time.
 *
 * @author Luca Garulli
 */
public class Binary implements BinaryStructure, Comparable<Binary> {
  public static final  int BYTE_SERIALIZED_SIZE     = 1;
  public static final  int SHORT_SERIALIZED_SIZE    = 2;
  public static final  int INT_SERIALIZED_SIZE      = 4;
  public static final  int LONG_SERIALIZED_SIZE     = 8;
  public static final  int FLOAT_SERIALIZED_SIZE    = 4;
  public static final  int DOUBLE_SERIALIZED_SIZE   = 8;
  private final static int DEFAULT_ALLOCATION_CHUNK = 512;
  // The largest array the JVM reliably allocates: a geometric growth is clamped to it, never below what is needed
  private final static int MAX_ARRAY_SIZE           = Integer.MAX_VALUE - 8;

  protected       boolean       autoResizable       = true;
  protected       byte[]        content;
  protected       ByteBuffer    buffer;
  protected       int           size;
  protected       int           allocationChunkSize = DEFAULT_ALLOCATION_CHUNK;
  protected       FetchCallback fetchCallback;
  protected final boolean       reusable;

  @ExcludeFromJacocoGeneratedReport
  public interface FetchCallback {
    void fetch(Binary newBuffer) throws IOException;
  }

  public Binary() {
    this.content = new byte[allocationChunkSize];
    this.buffer = ByteBuffer.wrap(content);
    this.size = 0;
    this.reusable = false;
  }

  public Binary(final int initialSize, final boolean reusable) {
    this.content = new byte[initialSize];
    this.buffer = ByteBuffer.wrap(content);
    this.size = 0;
    this.reusable = reusable;
  }

  public Binary(final int initialSize) {
    this(initialSize, false);
  }

  public Binary(final byte[] buffer) {
    this(buffer, buffer.length);
  }

  public Binary(final byte[] buffer, final int contentSize) {
    this.content = buffer;
    this.buffer = ByteBuffer.wrap(content);
    this.size = contentSize;
    this.autoResizable = false;
    this.reusable = false;
  }

  public Binary(final ByteBuffer buffer) {
    this.content = buffer.array();
    this.buffer = buffer;
    this.size = buffer.limit();
    this.autoResizable = false;
    this.reusable = false;
  }

  public Binary copyOfContent() {
    final Binary copy = new Binary(Arrays.copyOfRange(content, buffer.arrayOffset(), buffer.arrayOffset() + size), size);
    copy.setAutoResizable(autoResizable);
    return copy;
  }

  /**
   * Copy the Binary object without copying the underlying buffer. Use this when the buffer is not modified after the copy.
   */
  public Binary copy() {
    final Binary copy = new Binary(content, size);
    copy.autoResizable = autoResizable;
    copy.buffer.position(buffer.position());
    copy.buffer.limit(buffer.limit());
    return copy;
  }

  public void clear() {
    size = 0;
    buffer.clear();
    buffer.position(0);
  }

  /**
   * Return a not reusable buffer. if the current object is already not reusable and the underlying buffer fits perfectly the content, then the current object
   * is returned saving from an unnecessary and expensive copy.
   */
  public Binary getNotReusable() {
    return reusable || size != content.length || buffer.arrayOffset() > 0 ? copyOfContent() : this;
  }

  /**
   * Tells if the current buffer object is reused. Reusable buffers must be copied to avoid concurrent usage by multiple users.
   */
  public boolean isReusable() {
    return reusable;
  }

  public void rewind() {
    buffer.position(0);
  }

  public Binary setAutoResizable(final boolean autoResizable) {
    this.autoResizable = autoResizable;
    return this;
  }

  public int getAllocationChunkSize() {
    return allocationChunkSize;
  }

  public void setAllocationChunkSize(final int allocationChunkSize) {
    this.allocationChunkSize = allocationChunkSize;
  }

  @Override
  public void append(final Binary toCopy) {
    final int contentSize = toCopy.size();
    if (contentSize > 0) {
      checkForAllocation(buffer.position(), contentSize);
      buffer.put(toCopy.content, toCopy.getContentBeginOffset(), contentSize);
    }
  }

  public void append(final byte b) {
    checkForAllocation(size, 1);
    buffer.put(size - 1, b);
  }

  @Override
  public int position() {
    return buffer.position();
  }

  @Override
  public void position(final int index) {
    try {
      buffer.position(index);
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid position " + index + " (size=" + buffer.limit() + ")");
    }
  }

  @Override
  public void putByte(final int index, final byte value) {
    checkForAllocation(index, BYTE_SERIALIZED_SIZE);
    buffer.put(index, value);
  }

  @Override
  public void putByte(final byte value) {
    checkForAllocation(buffer.position(), BYTE_SERIALIZED_SIZE);
    buffer.put(value);
  }

  @Override
  public int putNumber(final int index, long value) {
    value = (value << 1) ^ (value >> 63);
    return putUnsignedNumber(index, value);
  }

  @Override
  public int putNumber(long value) {
    value = (value << 1) ^ (value >> 63);
    return putUnsignedNumber(value);
  }

  @Override
  public int putUnsignedNumber(final int index, final long value) {
    position(index);
    return putUnsignedNumber(value);
  }

  @Override
  public int putUnsignedNumber(final long value) {
    // Fast path: single-byte varint (0..127). Dominates in practice - property counts, small ids, short string lengths.
    if ((value & ~0x7FL) == 0L) {
      checkForAllocation(buffer.position(), 1);
      buffer.put((byte) value);
      return 1;
    }
    // Fast path: two-byte varint (128..16383). Covers most property ids and in-page offsets.
    if ((value & ~0x3FFFL) == 0L) {
      checkForAllocation(buffer.position(), 2);
      buffer.put((byte) ((value & 0x7F) | 0x80));
      buffer.put((byte) (value >>> 7));
      return 2;
    }
    // Slow path: 3+ bytes. Compute total length once, do a single bounds/allocation check, then write bytes without re-checking.
    final int bytesUsed = getUnsignedNumberSpace(value);
    checkForAllocation(buffer.position(), bytesUsed);
    long v = value;
    for (int remaining = bytesUsed - 1; remaining > 0; remaining--) {
      buffer.put((byte) ((v & 0x7F) | 0x80));
      v >>>= 7;
    }
    buffer.put((byte) v);
    return bytesUsed;
  }

  @Override
  public void putShort(final int index, final short value) {
    checkForAllocation(index, SHORT_SERIALIZED_SIZE);
    buffer.putShort(index, value);
  }

  @Override
  public void putShort(final short value) {
    checkForAllocation(buffer.position(), SHORT_SERIALIZED_SIZE);
    buffer.putShort(value);
  }

  @Override
  public void putInt(final int index, final int value) {
    checkForAllocation(index, INT_SERIALIZED_SIZE);
    buffer.putInt(index, value);
  }

  @Override
  public void putInt(final int value) {
    checkForAllocation(buffer.position(), INT_SERIALIZED_SIZE);
    buffer.putInt(value);
  }

  @Override
  public void putLong(final int index, final long value) {
    checkForAllocation(index, LONG_SERIALIZED_SIZE);
    buffer.putLong(index, value);
  }

  @Override
  public void putLong(final long value) {
    checkForAllocation(buffer.position(), LONG_SERIALIZED_SIZE);
    buffer.putLong(value);
  }

  @Override
  public void putFloat(final int index, final float value) {
    checkForAllocation(index, FLOAT_SERIALIZED_SIZE);
    buffer.putFloat(index, value);
  }

  @Override
  public void putFloat(final float value) {
    checkForAllocation(buffer.position(), FLOAT_SERIALIZED_SIZE);
    buffer.putFloat(value);
  }

  /**
   * Writes {@code values} at the current position as raw little-endian IEEE-754 floats, 4 bytes each, in one bulk copy. Little
   * endian because it is the order of every CPU this runs on, so the copy needs no byte swap (issue #10856).
   */
  public void putFloatArray(final float[] values) {
    final int bytes = arrayBytes(values.length, FLOAT_SERIALIZED_SIZE);
    final int position = buffer.position();
    checkForAllocation(position, bytes);
    buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN).asFloatBuffer().put(values);
    buffer.position(position + bytes);
  }

  /** Reads {@code count} floats written by {@link #putFloatArray(float[])}. */
  public float[] getFloatArray(final int count) {
    final int bytes = arrayBytes(count, FLOAT_SERIALIZED_SIZE);
    checkForFetching(bytes);
    if (readableBytes() < bytes)
      throw new BufferUnderflowException();
    final float[] values = new float[count];
    buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN).asFloatBuffer().get(values);
    buffer.position(buffer.position() + bytes);
    return values;
  }

  /**
   * Reads {@code count} floats written by {@link #putFloatArray(float[])} at {@code index} into {@code values}, without
   * moving the position, so a reader sharing the buffer with other threads reads it in place (issue #11298).
   */
  public void getFloatArrayAt(final int index, final float[] values, final int count) {
    final int bytes = arrayBytes(count, FLOAT_SERIALIZED_SIZE);
    if (index < 0 || count > values.length || (long) index + bytes > Math.min(size, buffer.limit()))
      throw new BufferUnderflowException();
    buffer.slice(index, bytes).order(ByteOrder.LITTLE_ENDIAN).asFloatBuffer().get(values, 0, count);
  }

  /** The double twin of {@link #putFloatArray(float[])}: raw little-endian IEEE-754 doubles, 8 bytes each. */
  public void putDoubleArray(final double[] values) {
    final int bytes = arrayBytes(values.length, DOUBLE_SERIALIZED_SIZE);
    final int position = buffer.position();
    checkForAllocation(position, bytes);
    buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN).asDoubleBuffer().put(values);
    buffer.position(position + bytes);
  }

  /** Reads {@code count} doubles written by {@link #putDoubleArray(double[])}. */
  public double[] getDoubleArray(final int count) {
    final int bytes = arrayBytes(count, DOUBLE_SERIALIZED_SIZE);
    checkForFetching(bytes);
    if (readableBytes() < bytes)
      throw new BufferUnderflowException();
    final double[] values = new double[count];
    buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN).asDoubleBuffer().get(values);
    buffer.position(buffer.position() + bytes);
    return values;
  }

  private static int arrayBytes(final int count, final int elementSize) {
    final long bytes = (long) count * elementSize;
    if (count < 0 || bytes > Integer.MAX_VALUE)
      throw new IllegalArgumentException("Invalid array length " + count);
    return (int) bytes;
  }

  /**
   * The bytes a bulk read may consume: up to the logical content ({@code size}) as well as the buffer's limit, so a count
   * read from corrupt content cannot pull in the bytes of a backing array that lie past the content.
   */
  private int readableBytes() {
    return Math.min(size, buffer.limit()) - buffer.position();
  }

  @Override
  public void putDouble(final int index, final double value) {
    checkForAllocation(index, DOUBLE_SERIALIZED_SIZE);
    buffer.putDouble(index, value);
  }

  @Override
  public int putString(final int index, final String value) {
    return putBytes(index, encodeString(value));
  }

  @Override
  public int putString(final String value) {
    return putBytes(encodeString(value));
  }

  /**
   * Encodes the string with the database charset (a constant, UTF-8, see {@link DatabaseFactory#getDefaultCharset()}), refusing a value the charset cannot represent (a lone UTF-16 surrogate, or a
   * character outside the charset). {@link String#getBytes(java.nio.charset.Charset)} silently replaces those with '?', which
   * would store a different string and make it collide with a real "?" (issue #9054). The check costs one scan of the encoded
   * bytes for '?'; only when one is found the characters are counted too and, if the counts differ, the charset encoder decides exactly. The charset is UTF-8, where a 0x3F byte is always a '?'.
   */
  private static byte[] encodeString(final String value) {
    final Charset charset = DatabaseFactory.getDefaultCharset();
    final byte[] bytes = value.getBytes(charset);
    int questionMarksInBytes = 0;
    for (final byte b : bytes)
      if (b == '?')
        questionMarksInBytes++;
    if (questionMarksInBytes > 0) {
      int questionMarksInChars = 0;
      for (int i = value.indexOf('?'); i >= 0; i = value.indexOf('?', i + 1))
        questionMarksInChars++;
      // more '?' bytes than '?' chars only suspects a replacement (a replacement is the only way a '?' byte can exceed the '?' chars), so the encoder confirms it
      if (questionMarksInBytes > questionMarksInChars && !charset.newEncoder().canEncode(value))
        throw new ValidationException(ValidationException.Kind.ENCODING, "The string cannot be stored with the " + charset
            + " charset because it holds a lone UTF-16 surrogate or a character the charset cannot encode: it would be stored as '?' (string length "
            + value.length() + ")");
    }
    return bytes;
  }

  @Override
  public int putBytes(final int index, final byte[] value) {
    position(index);
    return putBytes(value);
  }

  @Override
  public int putBytes(final byte[] value) {
    final int bytesUsed = putUnsignedNumber(value.length);
    checkForAllocation(buffer.position(), value.length);
    buffer.put(value);
    return bytesUsed + value.length;
  }

  @Override
  public int putBytes(final byte[] value, final int size) {
    final int bytesUsed = putUnsignedNumber(size);
    checkForAllocation(buffer.position(), size);
    buffer.put(value, 0, size);
    return bytesUsed + size;
  }

  @Override
  public int putBytes(final int index, final byte[] value, final int size) {
    position(index);
    return putBytes(value, size);
  }

  @Override
  public void putByteArray(final int index, final byte[] value) {
    position(index);
    putByteArray(value);
  }

  @Override
  public void putByteArray(final int index, final byte[] value, final int offset, final int length) {
    position(index);
    putByteArray(value, offset, length);
  }

  @Override
  public void putByteArray(final byte[] value) {
    checkForAllocation(buffer.position(), value.length);
    buffer.put(value);
  }

  @Override
  public void putByteArray(final byte[] value, final int length) {
    putByteArray(value, 0, length);
  }

  @Override
  public void putByteArray(final byte[] value, final int offset, final int length) {
    checkForAllocation(buffer.position(), length);
    buffer.put(value, offset, length);
  }

  @Override
  public void putBuffer(final ByteBuffer value) {
    checkForAllocation(buffer.position(), value.limit());
    buffer.put(value);
  }

  @Override
  public byte getByte(final int index) {
    return buffer.get(index);
  }

  @Override
  public byte getByte() {
    checkForFetching(1);
    return buffer.get();
  }

  /**
   * Index of the first of the next {@code length} bytes, counted from the current position, that differs from the
   * byte at the same offset of {@code other}; {@code -1} when the two runs are identical. The position is left where
   * the equivalent run of {@link #getByte()} calls would have left it: past the differing byte, or past the whole run
   * when there is none. It is moved here, inside the method, so that it is always relative to the buffer the
   * comparison actually read - see the note on fetching below.
   * <p>
   * Exists so a run can be compared in bulk - {@link Arrays#mismatch} is a vectorised JIT intrinsic - rather than one
   * bounds-checked {@link #getByte()} per byte. An LSM index probe compares a STRING key component against the page
   * this way, so on a long key (a file path, a URL) that byte-at-a-time walk was the single largest cost of a seek
   * (issue #7840).
   *
   * @param other  the bytes to compare this buffer's run against, always read from its offset 0. A plain array, not
   *               a second cursor: unlike the {@link Binary}-typed comparisons in this class it carries no position
   *               of its own, and this call does not move anything on its side
   * @param length how many bytes to compare
   *
   * @return the offset of the first difference, or {@code -1} when there is none
   *
   * @throws BufferUnderflowException when either operand holds fewer than {@code length} bytes to compare
   */
  public int mismatch(final byte[] other, final int length) {
    if (length == 0)
      // NOTHING TO COMPARE AND NOTHING TO CONSUME. Returned before checkForFetching() so that an empty run cannot
      // trigger a fetch sitting exactly at the end of the content, which the getByte() loop this replaces - whose
      // body simply never ran for an empty run - would not have triggered either
      return -1;

    checkForFetching(length);
    if (length > buffer.remaining() || length > other.length)
      // WHAT THE getByte() RUN THIS REPLACES WOULD THROW ONCE IT WALKED PAST THE LIMIT, JUST RAISED UP FRONT - and
      // answered for BOTH operands, so a caller that over-reads `other` gets this rather than an array index error
      // out of Arrays.mismatch
      throw new BufferUnderflowException();

    // READ AFTER checkForFetching(), NEVER BEFORE: a fetch replaces the buffer and rewinds the position, so a
    // position captured by the caller beforehand would address the buffer that is no longer being read
    final int position = buffer.position();
    final int base = buffer.arrayOffset() + position;
    final int mismatch = Arrays.mismatch(other, 0, length, buffer.array(), base, base + length);

    buffer.position(position + (mismatch < 0 ? length : mismatch + 1));
    return mismatch;
  }

  /**
   * Reads a signed number. This method is not thread safe
   *
   * @return An array of longs with the signed number in the 1st position and the occupied bytes on the 2nd position.
   */
  @Override
  public long[] getNumberAndSize(final int index) {
    position(index);
    final long[] raw = getUnsignedNumberAndSize();
    final long temp = (((raw[0] << 63) >> 63) ^ raw[0]) >> 1;
    // This extra step lets us deal with the largest signed values by
    // treating negative results from read unsigned methods as like unsigned values
    // Must re-flip the top bit if the original read value had it set.
    raw[0] = temp ^ (raw[0] & (1L << 63));
    return raw;
  }

  @Override
  public long getNumber() {
    final long raw = getUnsignedNumber();
    final long temp = (((raw << 63) >> 63) ^ raw) >> 1;
    // This extra step lets us deal with the largest signed values by
    // treating negative results from read unsigned methods as like unsigned values
    // Must re-flip the top bit if the original read value had it set.
    return temp ^ (raw & (1L << 63));
  }

  /**
   * Reads a signed number at {@code index} without moving the position: only the bytes of the backing array are read, so
   * many threads can call it on one instance at once (#10930). The number of bytes it occupies is
   * {@link #getNumberSizeAt(int)}. Out-of-range bytes throw {@link IllegalArgumentException}, as {@link #position(int)}
   * does for the relative read.
   */
  public long getNumberAt(final int index) {
    final long raw = getUnsignedNumberAt(index);
    final long temp = (((raw << 63) >> 63) ^ raw) >> 1;
    return temp ^ (raw & (1L << 63));
  }

  /**
   * Reads an unsigned number at {@code index} without moving the position (see {@link #getNumberAt(int)}).
   */
  public long getUnsignedNumberAt(final int index) {
    try {
      final long b0 = buffer.get(index);
      // Fast path: single-byte varint (high bit clear). Dominates in practice.
      if ((b0 & 0x80L) == 0L)
        return b0;

      long value = b0 & 0x7FL;
      int i = 7;
      int pos = index + 1;
      long b;
      while (((b = buffer.get(pos++)) & 0x80L) != 0) {
        value |= (b & 0x7FL) << i;
        i += 7;
        if (i > 63)
          throw new IllegalArgumentException(
              "Variable length quantity is too long (must be <= 63) at position " + index + " in buffer of size " + size);
      }
      return value | (b << i);
    } catch (final IndexOutOfBoundsException e) {
      throw new IllegalArgumentException("Invalid position " + index + " (size=" + buffer.limit() + ")", e);
    }
  }

  /**
   * The number of bytes the variable-length number at {@code index} occupies, without decoding it and without moving the
   * position (#10930). Bounded like {@link #skipNumber()}: a number longer than 10 bytes cannot be valid.
   */
  public int getNumberSizeAt(final int index) {
    try {
      int pos = index;
      while ((buffer.get(pos++) & 0x80) != 0)
        if (pos - index >= 10)
          throw new IllegalArgumentException(
              "Variable length quantity is too long (must be <= 10 bytes) at position " + index + " in buffer of size " + size);
      return pos - index;
    } catch (final IndexOutOfBoundsException e) {
      throw new IllegalArgumentException("Invalid position " + index + " (size=" + buffer.limit() + ")", e);
    }
  }

  /**
   * Advances past one variable-length number without decoding it, for a reader that only needs to step over it. Bounded
   * like {@link #getUnsignedNumber()}: a number longer than 10 bytes cannot be valid.
   */
  public void skipNumber() {
    final int startPos = buffer.position();
    int length = 1;
    while ((getByte() & 0x80) != 0)
      if (++length > 10)
        throw new IllegalArgumentException(
            "Variable length quantity is too long (must be <= 10 bytes) at position " + startPos + " in buffer of size " + size);
  }

  @Override
  public long getUnsignedNumber() {
    final long b0 = getByte();
    // Fast path: single-byte varint (high bit clear). Dominates in practice.
    if ((b0 & 0x80L) == 0L)
      return b0;

    final int startPos = buffer.position() - 1;
    long value = b0 & 0x7FL;
    int i = 7;
    long b;
    while (((b = getByte()) & 0x80L) != 0) {
      value |= (b & 0x7FL) << i;
      i += 7;
      if (i > 63)
        throw new IllegalArgumentException(
            "Variable length quantity is too long (must be <= 63) at position " + startPos + " in buffer of size " + size);
    }
    return value | (b << i);
  }

  /**
   * Reads an unsigned number.
   *
   * @return An array of longs with the unsigned number in the 1st position and the occupied bytes on the 2nd position.
   */
  @Override
  public long[] getUnsignedNumberAndSize() {
    final long b0 = getByte();
    // Fast path: single-byte varint.
    if ((b0 & 0x80L) == 0L)
      return new long[] { b0, 1 };

    final int startPos = buffer.position() - 1;
    long value = b0 & 0x7FL;
    int i = 7;
    long b;
    int byteRead = 2;
    while (((b = getByte()) & 0x80L) != 0) {
      value |= (b & 0x7FL) << i;
      i += 7;
      if (i > 63)
        throw new IllegalArgumentException(
            "Variable length quantity is too long (must be <= 63) at position " + startPos + " in buffer of size " + size);
      ++byteRead;
    }
    return new long[] { value | (b << i), byteRead };
  }

  @Override
  public short getShort(final int index) {
    return buffer.getShort(index);
  }

  @Override
  public short getShort() {
    checkForFetching(2);
    return buffer.getShort();
  }

  @Override
  public short getUnsignedShort() {
    checkForFetching(2);
    final int firstByte = 0x000000FF & ((int) buffer.get());
    final int secondByte = 0x000000FF & ((int) buffer.get());
    return (short) (firstByte << 8 | secondByte);
  }

  @Override
  public int getInt() {
    checkForFetching(4);
    return buffer.getInt();
  }

  @Override
  public int getInt(final int index) {
    return buffer.getInt(index);
  }

  @Override
  public long getLong() {
    checkForFetching(8);
    return buffer.getLong();
  }

  @Override
  public long getLong(final int index) {
    return buffer.getLong(index);
  }

  @Override
  public float getFloat(final int index) {
    return buffer.getFloat(index);
  }

  @Override
  public float getFloat() {
    checkForFetching(FLOAT_SERIALIZED_SIZE);
    return buffer.getFloat();
  }

  @Override
  public String getString() {
    // Decoded straight out of the backing array rather than through getBytes(): that would copy the content into a
    // throwaway byte[] which the String constructor then copies again. A string key component is read back once per
    // page entry an index cursor walks, so the pair of allocations was on the hot path of every scan (issue #7840).
    final int length = readLengthPrefix();
    final int position = buffer.position();
    // MOVED FIRST SO THE LIMIT IS STILL WHAT BOUNDS THE READ, AS IT WAS WHEN THE CONTENT WENT THROUGH buffer.get()
    buffer.position(position + length);
    return new String(buffer.array(), buffer.arrayOffset() + position, length, DatabaseFactory.getDefaultCharset());
  }

  @Override
  public String getString(final int index) {
    buffer.position(index);
    return getString();
  }

  @Override
  public void getByteArray(final byte[] buffer) {
    this.buffer.get(buffer);
  }

  @Override
  public void getByteArray(final int index, final byte[] buffer) {
    this.buffer.position(index);
    this.buffer.get(buffer);
  }

  @Override
  public void getByteArray(final int index, final byte[] buffer, final int offset, final int length) {
    this.buffer.position(index);
    this.buffer.get(buffer, offset, length);
  }

  @Override
  public byte[] getBytes() {
    final int length = readLengthPrefix();
    final byte[] result = new byte[length];
    if (length > 0)
      buffer.get(result);
    return result;
  }

  /**
   * Reads the length prefix of a byte array or string and validates it against what the buffer actually holds,
   * leaving the position on the first content byte.
   * <p>
   * A negative or out-of-int-range length means the buffer is misaligned or the underlying record is corrupted.
   * Surface a clear, actionable error instead of a cryptic NegativeArraySizeException (issue #4420): when a record
   * written by an older buggy version (or replicated as a corrupted page) is read back, the length prefix can decode
   * to a value &gt; Integer.MAX_VALUE that wraps to a small negative when cast to int (e.g. -51).
   */
  private int readLengthPrefix() {
    final long len = getUnsignedNumber();
    if (len < 0L || len > Integer.MAX_VALUE)
      throw new SerializationException(
          "Invalid byte array length " + len + " at position " + (buffer.position() - getUnsignedNumberSpace(len))
              + " in buffer of size " + size + " (corrupted record or misaligned read)");

    final int length = (int) len;
    if (length > 0) {
      checkForFetching(length);
      // Bounded by the LIMIT as well as by size: getString() reads the content straight out of the backing array, so
      // this check stands in for the one ByteBuffer.get() used to make, and must not rely on size <= limit holding
      final int readableUpTo = Math.min(size, buffer.limit());
      final int available = readableUpTo - buffer.position();
      if (length > available)
        throw new SerializationException(
            "Byte array length " + length + " exceeds the " + available + " bytes available in buffer of size "
                + readableUpTo + " (corrupted record or misaligned read)");
    }
    return length;
  }

  @Override
  public byte[] getBytes(final int index) {
    buffer.position(index);
    return getBytes();
  }

  @Override
  public byte[] toByteArray() {
    final byte[] result = new byte[size];
    System.arraycopy(content, buffer.arrayOffset(), result, 0, result.length);
    return result;
  }

  @Override
  public byte[] remainingToByteArray() {
    final int tot = size - buffer.position();
    if (tot < 1)
      return new byte[0];

    final byte[] result = new byte[tot];
    System.arraycopy(content, buffer.position(), result, 0, result.length);
    return result;
  }

  @Override
  public ByteBuffer getByteBuffer() {
    return buffer;
  }

  public void flip() {
    size = buffer.position();
    buffer.flip();
  }

  /**
   * Creates a copy of this object referring to the same underlying buffer.
   *
   * @return the binary copy
   */
  public Binary slice() {
    // THE ABSOLUTE SLICE GIVES A VIEW WITH ITS OWN POSITION AND LIMIT, SO THE DUPLICATE THAT USED TO KEEP THE SHARED
    // BUFFER'S POSITION OUT OF IT IS NOT NEEDED (#1509): THE SHARED BUFFER IS NOT TOUCHED AT ALL
    return new Binary(buffer.slice(0, buffer.limit()));
  }

  /**
   * Creates a copy of this object referring to the same underlying buffer, starting from a position.
   *
   * @param position the starting position
   *
   * @return the binary copy
   */
  public Binary slice(final int position) {
    // THE ABSOLUTE SLICE, AS ABOVE: ONE BUFFER INSTEAD OF TWO
    if (position < 0 || position > buffer.limit())
      // THE SAME REFUSAL THE POSITION OF A DUPLICATE GAVE
      throw new IllegalArgumentException("new position (" + position + ") is not less than or equal to limit (" + buffer.limit() + ")");
    return new Binary(buffer.slice(position, buffer.limit() - position));
  }

  /**
   * Creates a copy of this object referring to the same underlying buffer, starting from a position and with a custom length.
   *
   * @param position the starting position
   * @param length   the length
   *
   * @return the binary copy
   */
  public Binary slice(final int position, final int length) {
    // THE ABSOLUTE SLICE, AS ABOVE: ONE BUFFER INSTEAD OF TWO, AND THE SHARED BUFFER'S POSITION IS NOT MOVED
    if (position < 0 || length < 0 || position + length > buffer.limit())
      // THE SAME REFUSAL THE POSITION AND THE LIMIT OF A DUPLICATE GAVE
      throw new IllegalArgumentException("new position (" + position + ") is not less than or equal to limit (" + buffer.limit() + ")");
    return new Binary(buffer.slice(position, length));
  }

  @Override
  public int size() {
    return size;
  }

  public void size(final int newSize) {
    if (newSize > content.length)
      checkForAllocation(0, newSize);
    else
      size = newSize;
  }

  public void move(final int startPosition, final int destPosition, final int length) {
    if (length == 0)
      return;
    if (length < 0)
      throw new IllegalArgumentException(
          "Cannot move a negative number of bytes (startPosition=" + startPosition + " destPosition=" + destPosition + " length="
              + length + " bufferSize=" + size + ")");
    checkForAllocation(0, destPosition + length);
    System.arraycopy(content, buffer.arrayOffset() + startPosition, content, buffer.arrayOffset() + destPosition, length);
  }

  /**
   * Whether {@code length} bytes of this buffer, from {@code index}, are the same as {@code length} bytes of
   * {@code other}, from {@code otherIndex}. Both indexes are absolute, so neither buffer's position is read or
   * moved - the two regions being compared usually belong to buffers somebody else is reading through.
   * <p>
   * One {@link Arrays#equals(byte[], int, int, byte[], int, int)} rather than a byte loop: it is a JIT intrinsic
   * that compares a machine word (and, where the hardware has it, a vector) at a time and stops at the first
   * difference, which is what makes comparing regions the size of a page affordable at all (#6217). Every
   * {@code Binary} is backed by a heap array - the {@link ByteBuffer} constructor calls {@code array()} - so there
   * is no direct-buffer case to fall back for.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  public boolean isSameRegionAs(final int index, final Binary other, final int otherIndex, final int length) {
    final int from = buffer.arrayOffset() + index;
    final int otherFrom = other.buffer.arrayOffset() + otherIndex;
    return Arrays.equals(content, from, from + length, other.content, otherFrom, otherFrom + length);
  }

  public byte[] getContent() {
    return content;
  }

  public int getContentBeginOffset() {
    return buffer.arrayOffset();
  }

  public int readFromStream(final InputStream is) throws IOException {
    final int read = is.read(content, buffer.position(), buffer.capacity() - buffer.position());
    size += read;
    return read;
  }

  public int getContentSize() {
    return content.length;
  }

  public static int getNumberSpace(final long value) {
    return getUnsignedNumberSpace((value << 1) ^ (value >> 63));
  }

  public static int getUnsignedNumberSpace(final long value) {
    // O(1) branchless: bitsUsed = 64 - leading zeros, rounded up to a multiple of 7. Returns 1 for value == 0 (1 leading-zero slot = 64, 64/7 ceil = 10; but
    // we want 1 byte for 0). Handle 0 as a special case so the ceil formula stays simple.
    if (value == 0L)
      return 1;
    final int bitsUsed = 64 - Long.numberOfLeadingZeros(value);
    return (bitsUsed + 6) / 7;
  }

  @Override
  public String toString() {
    return "Binary size=" + size + " pos=" + buffer.position();
  }

  /**
   * Allocates enough space (max 1 page) and update the size according to the bytes to write.
   *
   * @param offset       the offset
   * @param bytesToWrite number of bytes to write
   */
  protected void checkForAllocation(final int offset, final int bytesToWrite) {
    final long newSizeAsLong = (long) offset + (long) bytesToWrite;
    if (newSizeAsLong > Integer.MAX_VALUE)
      throw new IllegalArgumentException("Binary objects cannot be larger than 2GB");

    if (newSizeAsLong > content.length - buffer.arrayOffset()) {
      if (!autoResizable)
        throw new IllegalArgumentException("Cannot resize the buffer (autoResizable=false)");

      // At least half again the current capacity, rounded up to the allocation chunk. Rounding up to the chunk alone
      // copied the whole buffer once per chunk written, so writing or assembling N bytes in small pieces cost O(N^2 / chunk):
      // a multi-page record read or a large record written took about the square of its size (issue #11709)
      final int needed = offset + bytesToWrite;
      final int currentCapacity = content.length - buffer.arrayOffset();
      final long wanted = Math.max(needed, (long) currentCapacity + (currentCapacity >> 1));
      final int newSize;
      if (wanted > allocationChunkSize)
        newSize = (int) Math.max(needed, Math.min(MAX_ARRAY_SIZE, ((wanted / allocationChunkSize) + 1) * allocationChunkSize));
      else
        newSize = allocationChunkSize;

      final byte[] newContent = new byte[newSize];
      if (size > 0)
        System.arraycopy(content, buffer.arrayOffset(), newContent, 0, size);
      this.content = newContent;

      final int oldPosition = this.buffer.position();
      this.buffer = ByteBuffer.wrap(this.content, 0, this.content.length);
      this.buffer.position(oldPosition);
    }

    if (offset + bytesToWrite > size)
      size = offset + bytesToWrite;

    if (size > buffer.limit())
      buffer.limit(size);
  }

  public int capacity() {
    return content.length;
  }

  public int limit() {
    return buffer.limit();
  }

  public void fill(final byte filler, final int size) {
    checkForAllocation(buffer.position(), size);
    for (int i = 0; i < size; ++i)
      buffer.put(filler);
  }

  public void fetch(final FetchCallback callback) {
    fetchCallback = callback;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (!(o instanceof Binary))
      return false;
    final Binary binary = (Binary) o;

    return BinaryComparator.equalsBinary(this, binary);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(content);
  }

  @Override
  public int compareTo(final Binary o) {
    return UnsignedBytesComparator.BEST_COMPARATOR.compare(content, o.content);
  }

  private void checkForFetching(final int bytes) {
    if (fetchCallback == null)
      return;

    if (size - buffer.position() - 1 < bytes) {
      try {

        // ADD REMAINING CONTENT USING A NEW BUFFER OF THE SAME SIZE OF THE CURRENT ONE
        final Binary newBuffer = new Binary(buffer.capacity());
        newBuffer.putByteArray(this.remainingToByteArray());

        // FETCH NEW CONTENT
        fetchCallback.fetch(newBuffer);

        // REPLACE NEW CONTENT WITH CURRENT ONE
        newBuffer.rewind();
        buffer = newBuffer.buffer;
        content = newBuffer.content;
        size = newBuffer.size;

      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on fetching", e);
      }
    }
  }
}
