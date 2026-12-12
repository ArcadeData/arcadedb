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
package com.arcadedb.schema.trigger;

import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.Record;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Date;
import java.util.List;
import java.util.Set;

/**
 * The {@code record} and {@code oldRecord} of a JavaScript trigger: the properties of the document as members ({@code record.email},
 * {@code record["email"]}, and {@code record.email = "x"} on a document that can be changed), as the trigger documentation writes them.
 * <p>
 * Any other member is the one the document itself answers to the script, resolved by GraalVM under the host access policy of the
 * context: {@code record.get("email")}, {@code record.getIdentity()} and the other methods of the record API keep working, and the
 * methods the sandbox refuses stay refused. A property wins over a method of the same name. {@code @rid} and {@code @type} answer the
 * identity and the type name.
 */
final class TriggerRecordProxy implements ProxyObject {
  private final Record record;

  TriggerRecordProxy(final Record record) {
    this.record = record;
  }

  /** The proxy of a document, the record itself for anything else (a record that is not a document has no properties). */
  static Object of(final Record record) {
    return record instanceof Document ? new TriggerRecordProxy(record) : record;
  }

  private Document document() {
    return (Document) record;
  }

  @Override
  public Object getMember(final String key) {
    if (key.startsWith("@")) {
      if ("@rid".equals(key))
        return record.getIdentity();
      if ("@type".equals(key))
        return document().getTypeName();
      return null;
    }
    if (document().has(key))
      return document().get(key);
    return Value.asValue(record).getMember(key);
  }

  @Override
  public boolean hasMember(final String key) {
    if (key.startsWith("@"))
      return "@rid".equals(key) || "@type".equals(key);
    return document().has(key) || Value.asValue(record).hasMember(key);
  }

  @Override
  public Object getMemberKeys() {
    final Set<String> names = document().getPropertyNames();
    return names.toArray(new String[0]);
  }

  @Override
  public void putMember(final String key, final Value value) {
    if (!(record instanceof MutableDocument mutable))
      throw new UnsupportedOperationException("The record is read only: " + key);
    mutable.set(key, toJava(value));
  }

  @Override
  public boolean removeMember(final String key) {
    if (!(record instanceof MutableDocument mutable))
      throw new UnsupportedOperationException("The record is read only: " + key);
    mutable.remove(key);
    return true;
  }

  private static Object toJava(final Value value) {
    if (value.isNull())
      return null;
    if (value.isHostObject())
      return value.asHostObject();
    if (value.isString())
      return value.asString();
    if (value.isBoolean())
      return value.asBoolean();
    if (value.isNumber()) {
      if (value.fitsInInt())
        return value.asInt();
      if (value.fitsInLong())
        return value.asLong();
      return value.asDouble();
    }
    // a JavaScript Date
    if (value.isInstant())
      return Date.from(value.asInstant());
    if (value.hasArrayElements()) {
      final long size = value.getArraySize();
      final java.util.ArrayList<Object> list = new java.util.ArrayList<>((int) size);
      for (long i = 0; i < size; i++)
        list.add(toJava(value.getArrayElement(i)));
      return (List<Object>) list;
    }
    return value.as(Object.class);
  }
}
