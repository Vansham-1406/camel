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

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URI;

import org.w3c.dom.Document;

import org.apache.camel.CamelContext;
import org.apache.camel.spi.Resource;
import org.apache.camel.support.ResourceHelper;
import org.apache.camel.util.ObjectHelper;
import org.apache.daffodil.japi.Daffodil;
import org.apache.daffodil.japi.DataProcessor;
import org.apache.daffodil.japi.Diagnostic;
import org.apache.daffodil.japi.ParseResult;
import org.apache.daffodil.japi.ProcessorFactory;
import org.apache.daffodil.japi.infoset.W3CDOMInfosetOutputter;
import org.apache.daffodil.japi.io.InputSourceDataInputStream;

/**
 * Compiles a DFDL schema with Apache Daffodil, for the dfdl component and the dfdl data format.
 */
public final class DfdlHelper {

    private DfdlHelper() {
    }

    /**
     * Compiles the DFDL schema and returns the processor factory.
     *
     * @param  camelContext  the camel context
     * @param  schemaUri     the location of the schema
     * @param  rootElement   the name of the root element, or null or empty for the first global element of the schema
     * @param  rootNamespace the namespace of the root element, or null or empty to infer it from the schema (when
     *                       rootElement is set)
     * @param  errorMessage  the start of the message of the IOException thrown when the schema has errors
     * @return               the processor factory, without errors
     * @throws IOException   if the schema is not found, cannot be read, or has errors
     */
    public static ProcessorFactory compileSchema(
            CamelContext camelContext, String schemaUri, String rootElement, String rootNamespace, String errorMessage)
            throws IOException {
        Resource schemaResource = ResourceHelper.resolveMandatoryResource(camelContext, schemaUri);
        if (!schemaResource.exists()) {
            throw new FileNotFoundException("Cannot find DFDL schema: " + schemaUri);
        }
        URI uri = schemaURI(schemaResource, schemaUri);

        ProcessorFactory processorFactory;
        if (ObjectHelper.isNotEmpty(rootElement)) {
            // a null namespace lets Daffodil infer it from the schema, which also selects a root element in no namespace
            String namespace = ObjectHelper.isNotEmpty(rootNamespace) ? rootNamespace : null;
            processorFactory = Daffodil.compiler().compileSource(uri, rootElement, namespace);
        } else {
            processorFactory = Daffodil.compiler().compileSource(uri);
        }
        if (processorFactory.isError()) {
            StringBuilder buf = new StringBuilder(errorMessage).append(": [");
            for (Diagnostic d : processorFactory.getDiagnostics()) {
                buf.append(d.getMessage()).append("; ");
            }
            buf.append("]");
            throw new IOException(buf.toString());
        }
        return processorFactory;
    }

    /**
     * Parses the data to the XML infoset.
     *
     * @param  processor          the processor of the schema
     * @param  data               the data, all of it
     * @return                    the infoset
     * @throws DfdlParseException if the data does not fit the schema, or if data is left over after the part that fits
     */
    public static Document parse(DataProcessor processor, byte[] data) throws DfdlParseException {
        W3CDOMInfosetOutputter outputter = new W3CDOMInfosetOutputter();
        ParseResult result = processor.parse(new InputSourceDataInputStream(data), outputter);
        if (result.isError()) {
            throw new DfdlParseException(result);
        }
        if (isDataLeftOver(result.location().bitPos1b() - 1, data)) {
            // not an error for Daffodil: it stops at the first record that does not fit a repeated element
            throw new DfdlParseException(
                    "DFDL parse failed: Left over data: the parser stopped at byte " + result.location().bytePos1b() + " of "
                                         + data.length + ", as the data from there on does not fit the schema",
                    result);
        }
        return outputter.getResult();
    }

    /**
     * Whether the parser has left data that matters. The last bits of a byte do not, as a message is sent in whole
     * bytes, and neither do line breaks at the end, as many text files end with one that their schema does not
     * describe.
     */
    private static boolean isDataLeftOver(long parsedBits, byte[] data) {
        long start = (parsedBits + 7) / 8;
        for (long i = start; i < data.length; i++) {
            byte b = data[(int) i];
            if (b != '\r' && b != '\n') {
                return true;
            }
        }
        return false;
    }

    private static URI schemaURI(Resource schemaResource, String schemaUri) throws IOException {
        // Daffodil reads the schema (and the schemas it includes or imports) from a URL, so the resource must have one:
        // in-memory resources (such as ref:, mem: or base64:) have none
        URI uri;
        try {
            uri = schemaResource.getURI();
            if (uri != null) {
                uri.toURL();
            }
        } catch (IllegalArgumentException | MalformedURLException e) {
            uri = null;
        }
        if (uri == null) {
            throw new IOException(
                    "The DFDL schema " + schemaUri
                                  + " must be loaded from the classpath, the file system or a URL, as Apache Daffodil"
                                  + " reads it by URL; resources without a URL, such as ref:, mem: or base64:, are not"
                                  + " supported");
        }
        return uri;
    }
}
