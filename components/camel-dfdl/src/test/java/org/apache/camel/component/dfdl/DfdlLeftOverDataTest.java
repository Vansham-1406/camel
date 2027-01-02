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
package org.apache.camel.component.dfdl;

import java.nio.charset.StandardCharsets;

import org.w3c.dom.Document;

import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.dataformat.dfdl.DfdlDataFormat;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Data that is left over after the part that fits the schema fails the exchange, with the component and the data
 * format.
 */
class DfdlLeftOverDataTest extends CamelTestSupport {

    private static final String FIRST = "4711*Ann*1120.50";

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("direct:component").to("dfdl:orders.dfdl.xsd");
                from("direct:dataformat").unmarshal(dfdl("orders.dfdl.xsd"));
                from("direct:component-bits").to("dfdl:bits.dfdl.xsd");
                from("direct:dataformat-bits").unmarshal(dfdl("bits.dfdl.xsd"));
            }
        };
    }

    private static DfdlDataFormat dfdl(String schema) {
        DfdlDataFormat answer = new DfdlDataFormat();
        answer.setSchemaUri(schema);
        return answer;
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:component", "direct:dataformat" })
    void wrongRecordFails(String uri) {
        String data = FIRST + "\n47xx*Bob*8.00\n4713*Eve*9.00\n";

        DfdlParseException e = assertInstanceOf(DfdlParseException.class, send(uri, data).getException());

        // the first byte after the last record that fits
        int stop = FIRST.length() + 1;
        assertTrue(e.getMessage().contains("stopped at byte " + stop + " of " + data.length() + ","), e.getMessage());
        assertNotNull(e.getParseResult());
        assertEquals(stop, e.getParseResult().location().bytePos1b());
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:component", "direct:dataformat" })
    void dataAfterTheLastLineBreakFails(String uri) {
        assertInstanceOf(DfdlParseException.class, send(uri, FIRST + "\nEND").getException());
        assertInstanceOf(DfdlParseException.class, send(uri, FIRST + "\n\0").getException());
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "\n", "\r\n", "\n\n" })
    void lineBreaksAtTheEndDoNotFail(String end) {
        for (String uri : new String[] { "direct:component", "direct:dataformat" }) {
            Exchange exchange = send(uri, FIRST + "\n4712*Bob*8.00" + end);

            assertNull(exchange.getException());
            assertEquals(2, exchange.getMessage().getBody(Document.class).getElementsByTagName("order").getLength());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "direct:component-bits", "direct:dataformat-bits" })
    void lastBitsOfAByteDoNotFail(String uri) {
        Exchange exchange = send(uri, new byte[] { (byte) 0b1010_0001 });
        assertNull(exchange.getException());
        assertEquals("5", exchange.getMessage().getBody(Document.class).getDocumentElement().getTextContent());

        // but a whole byte does
        assertInstanceOf(DfdlParseException.class, send(uri, new byte[] { (byte) 0b1010_0000, 0 }).getException());
    }

    private Exchange send(String uri, String data) {
        return send(uri, data.getBytes(StandardCharsets.UTF_8));
    }

    private Exchange send(String uri, byte[] data) {
        return template.send(uri, e -> e.getMessage().setBody(data));
    }
}
