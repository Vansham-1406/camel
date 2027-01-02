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
package org.apache.camel.test.infra.hazelcast.services;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import org.apache.camel.test.infra.common.services.ContainerEnvironmentUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HazelcastEmbeddedInfraServiceTest {

    private final HazelcastEmbeddedInfraService service = new HazelcastEmbeddedInfraService();

    @AfterEach
    void stop() {
        System.clearProperty(ContainerEnvironmentUtil.INFRA_PORT_PROPERTY);
        service.shutdown();
    }

    @Test
    void aClientConnectsToTheMember() {
        service.initialize();

        assertTrue(service.port() > 0);
        // the client of the Hazelcast components would look for the default port
        assertNull(service.hazelcastMode());

        HazelcastInstance client = client();
        try {
            client.getMap("orders").put("1", "book");
            assertEquals("book", client.getMap("orders").get("1"));
            assertEquals(1, client.getCluster().getMembers().size());
        } finally {
            client.shutdown();
        }
    }

    @Test
    void aTakenPortFailsWithItsNumber() {
        service.initialize();
        int port = service.port();
        System.setProperty(ContainerEnvironmentUtil.INFRA_PORT_PROPERTY, String.valueOf(port));

        HazelcastEmbeddedInfraService other = new HazelcastEmbeddedInfraService();
        Exception e = assertThrows(Exception.class, other::initialize);

        assertTrue(e.getMessage().contains(":" + port + ": address already in use"), e.getMessage());
    }

    @Test
    void theServiceOfTheTestsStartsNoMember() {
        HazelcastService tests = HazelcastServiceFactory.createService();
        int before = Hazelcast.getAllHazelcastInstances().size();

        tests.initialize();

        assertEquals(before, Hazelcast.getAllHazelcastInstances().size());
    }

    private HazelcastInstance client() {
        ClientConfig config = new ClientConfig();
        config.setClusterName(service.clusterName());
        config.getNetworkConfig().addAddress(service.host() + ":" + service.port());
        return HazelcastClient.newHazelcastClient(config);
    }
}
