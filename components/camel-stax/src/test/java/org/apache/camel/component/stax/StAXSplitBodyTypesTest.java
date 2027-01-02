/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.stax;

import java.io.ByteArrayInputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.component.stax.model.Record;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.apache.camel.component.stax.StAXBuilder.stax;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * A split with the stax expression works for a body of text and bytes too, for which there is no type converter to an
 * XMLEventReader, and does not load external entities.
 */
class StAXSplitBodyTypesTest extends CamelTestSupport {

    private static final String XML = "<records><record key='1' value='a &amp; b'/><record key='2' value='æøå'/></records>";

    @TempDir
    Path tempDir;

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("direct:aware").split(stax(Record.class)).streaming().to("mock:records");
                from("direct:unaware").split(stax(Record.class, false)).streaming().to("mock:records");
            }
        };
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:aware", "direct:unaware" })
    void text(String uri) throws Exception {
        assertSplit(uri, XML, null);
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:aware", "direct:unaware" })
    void bytes(String uri) throws Exception {
        assertSplit(uri, XML.getBytes(StandardCharsets.UTF_8), null);
    }

    @Test
    void stream() throws Exception {
        assertSplit("direct:aware", new ByteArrayInputStream(XML.getBytes(StandardCharsets.UTF_8)), null);
    }

    @Test
    void encodingOfTheXmlDeclaration() throws Exception {
        String xml = "<?xml version='1.0' encoding='ISO-8859-1'?>" + XML;
        assertSplit("direct:aware", xml, null);
        assertSplit("direct:aware", xml.getBytes(StandardCharsets.ISO_8859_1), null);
    }

    @Test
    void charsetOfTheExchange() throws Exception {
        assertSplit("direct:aware", XML, StandardCharsets.ISO_8859_1);
        assertSplit("direct:aware", XML.getBytes(StandardCharsets.ISO_8859_1), StandardCharsets.ISO_8859_1);
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:aware", "direct:unaware" })
    void externalEntitiesAndDtdsAreNotLoaded(String uri) throws Exception {
        // each file would give a record with this value, if it was loaded
        Path entity = Files.writeString(tempDir.resolve("entity.xml"), "<record key='2' value='top-secret'/>");
        Path dtd = Files.writeString(tempDir.resolve("records.dtd"), "<!ATTLIST record value CDATA 'top-secret'>");
        String withEntity = "<!DOCTYPE records [<!ENTITY xxe SYSTEM '" + entity.toUri() + "'>]>"
                            + "<records><record key='1'/>&xxe;</records>";
        String withDtd = "<!DOCTYPE records SYSTEM '" + dtd.toUri() + "'><records><record key='1'/></records>";

        for (String xml : List.of(withEntity, withDtd)) {
            for (Object body : List.of(xml, xml.getBytes(StandardCharsets.UTF_8))) {
                MockEndpoint mock = getMockEndpoint("mock:records");
                mock.reset();
                mock.expectedMessageCount(1);

                template.send(uri, e -> e.getMessage().setBody(body));

                mock.assertIsSatisfied();
                assertNull(mock.getReceivedExchanges().get(0).getMessage().getBody(Record.class).getValue());
            }
        }
    }

    private void assertSplit(String uri, Object body, Charset charset) throws Exception {
        MockEndpoint mock = getMockEndpoint("mock:records");
        mock.reset();
        mock.expectedMessageCount(2);

        template.send(uri, e -> {
            e.getMessage().setBody(body);
            if (charset != null) {
                e.setProperty(Exchange.CHARSET_NAME, charset.name());
            }
        });

        mock.assertIsSatisfied();
        assertEquals(List.of("a & b", "æøå"), mock.getReceivedExchanges().stream()
                .map(e -> e.getMessage().getBody(Record.class).getValue()).toList());
    }
}
