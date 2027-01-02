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

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import com.typesafe.config.ConfigFactory;
import org.apache.daffodil.lib.api.ValidationResult;
import org.apache.daffodil.lib.api.Validator;
import org.apache.daffodil.lib.validation.Validators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Schematron validation of Daffodil, the part that uses Saxon, works with the Saxon version of Camel, which is
 * newer than the one that Daffodil brings.
 */
class DfdlSchematronTest {

    private static final String RULES = """
            <sch:schema xmlns:sch="http://purl.oclc.org/dsdl/schematron" queryBinding="xslt2">
              <sch:pattern>
                <sch:rule context="order">
                  <sch:assert test="xs:integer(@quantity) gt 0">the quantity must be positive</sch:assert>
                </sch:rule>
              </sch:pattern>
              <sch:ns prefix="xs" uri="http://www.w3.org/2001/XMLSchema"/>
            </sch:schema>
            """;

    @TempDir
    Path tempDir;

    @Test
    void schematronValidationWorksWithTheSaxonVersionOfCamel() throws Exception {
        Path rules = Files.writeString(tempDir.resolve("rules.sch"), RULES);
        Validator validator = Validators.get("schematron")
                .make(ConfigFactory.parseMap(Map.of("schematron", rules.toString())));

        assertTrue(validate(validator, "<order quantity='1'/>").errors().isEmpty());

        ValidationResult invalid = validate(validator, "<order quantity='0'/>");
        assertEquals(1, invalid.errors().size());
        String message = invalid.errors().iterator().next().getMessage();
        assertTrue(message.contains("the quantity must be positive"), message);
    }

    private static ValidationResult validate(Validator validator, String xml) {
        return validator.validateXML(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    }
}
