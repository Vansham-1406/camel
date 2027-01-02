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
package org.apache.camel.component.consul;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.mock.MockEndpoint;
import org.junit.jupiter.api.Test;
import org.kiwiproject.consul.KeyValueClient;

/**
 * A recursive consumer gets the keys that are added when there was no key with the prefix.
 */
public class ConsulKeyValueRecursiveWatchIT extends ConsulTestSupport {
    private String prefix;
    private KeyValueClient client;

    @Override
    protected void setupResources() {
        prefix = generateKey() + "/";
        client = getConsul().keyValueClient();
    }

    @Test
    public void testKeyIsAddedWhenThereIsNone() throws Exception {
        MockEndpoint mock = getMockEndpoint("mock:kv-recursive");

        // no key when the route starts
        mock.expectedBodiesReceived("v1");
        client.putValue(prefix + "one", "v1");
        mock.assertIsSatisfied();

        // no key after the last one is deleted
        mock.reset();
        mock.expectedBodiesReceived("v2");
        client.deleteKey(prefix + "one");
        client.putValue(prefix + "two", "v2");
        mock.assertIsSatisfied();
    }

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                fromF("consul:kv?key=%s&recursive=true&valueAsString=true", prefix).to("mock:kv-recursive");
            }
        };
    }
}
