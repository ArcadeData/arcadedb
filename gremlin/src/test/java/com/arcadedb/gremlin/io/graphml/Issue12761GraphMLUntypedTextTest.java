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
package com.arcadedb.gremlin.io.graphml;

import org.junit.jupiter.api.Test;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.XMLStreamWriter;
import java.io.StringReader;
import java.io.StringWriter;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #12761: a value the writer has no type for is written as its text, which the reader takes as it is. A character XML
 * cannot carry must not become a JSON escape there: nothing reads the escape back, so the value would come back as the six
 * characters of the escape.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue12761GraphMLUntypedTextTest {

  @Test
  void aTextWithNoTypeKeepsACharacterXmlCannotCarry() throws Exception {
    // A Character IS NO String AND HAS NO TYPE HINT: IT IS WRITTEN AS ITS TEXT IN A string KEY
    assertThat(roundTrip('\u0001')).isEqualTo("\u0001");
    assertThat(roundTrip('￾')).isEqualTo("￾");
    assertThat(roundTrip('\r')).isEqualTo("\r");
    assertThat(roundTrip('a')).isEqualTo("a");
  }

  private static Object roundTrip(final Object value) throws Exception {
    final StringWriter xml = new StringWriter();
    final XMLStreamWriter writer = XMLOutputFactory.newInstance().createXMLStreamWriter(xml);
    writer.writeStartElement(GraphMLConstants.GRAPHML);
    writer.writeNamespace(ArcadeGraphMLWriter.ARCADEDB_PREFIX, ArcadeGraphMLWriter.ARCADEDB_NAMESPACE);
    ArcadeGraphMLWriter.writeData(writer, "k", value, GraphMLConstants.STRING);
    writer.writeEndElement();
    writer.close();

    final XMLStreamReader reader = XMLInputFactory.newInstance().createXMLStreamReader(new StringReader(xml.toString()));
    while (reader.hasNext())
      if (reader.next() == XMLStreamConstants.START_ELEMENT && GraphMLConstants.DATA.equals(reader.getLocalName())) {
        final String typeAttribute = reader.getAttributeValue(ArcadeGraphMLWriter.ARCADEDB_NAMESPACE, ArcadeGraphMLWriter.TYPE_ATTRIBUTE);
        return ArcadeGraphMLReader.value(null, reader.getElementText(), GraphMLConstants.STRING, typeAttribute);
      }
    throw new AssertionError("No <data> element in " + xml);
  }
}
