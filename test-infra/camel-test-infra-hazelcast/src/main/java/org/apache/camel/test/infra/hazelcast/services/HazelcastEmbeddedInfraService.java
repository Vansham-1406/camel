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

import java.net.BindException;

import com.hazelcast.config.Config;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstance;
import org.apache.camel.spi.annotations.InfraService;
import org.apache.camel.test.infra.common.services.ContainerEnvironmentUtil;
import org.apache.camel.test.infra.hazelcast.common.HazelcastProperties;

@InfraService(service = HazelcastInfraService.class,
              description = "Hazelcast is a distributed in-memory computing platform",
              serviceAlias = { "hazelcast" })
public class HazelcastEmbeddedInfraService implements HazelcastInfraService {

    private static final String LOCALHOST = "127.0.0.1";

    private HazelcastInstance member;

    @Override
    public void registerProperties() {
        System.setProperty(HazelcastProperties.HAZELCAST_HOST, host());
        System.setProperty(HazelcastProperties.HAZELCAST_PORT, String.valueOf(port()));
        System.setProperty(HazelcastProperties.HAZELCAST_CLUSTER_NAME, clusterName());
    }

    @Override
    public void initialize() {
        int port = ContainerEnvironmentUtil.getConfiguredPortOrRandom(HazelcastProperties.DEFAULT_PORT);
        try {
            member = Hazelcast.newHazelcastInstance(createMemberConfiguration(port));
        } catch (HazelcastException e) {
            if (e.getCause() instanceof BindException) {
                // the address as camel infra run looks for it, to say what has the port
                throw new IllegalStateException(
                        "Cannot start Hazelcast: " + LOCALHOST + ":" + port + ": address already in use", e);
            }
            throw e;
        }
        registerProperties();
    }

    @Override
    public void shutdown() {
        if (member != null) {
            member.shutdown();
            member = null;
        }
    }

    @Override
    public String host() {
        return "localhost";
    }

    @Override
    public int port() {
        return member != null ? member.getCluster().getLocalMember().getAddress().getPort() : 0;
    }

    @Override
    public String clusterName() {
        return HazelcastProperties.DEFAULT_CLUSTER_NAME;
    }

    /**
     * A member on its own, that only this machine can reach: Hazelcast has no login, and by default a member listens on
     * all network interfaces and joins the other members that it finds.
     */
    private Config createMemberConfiguration(int port) {
        Config config = new Config();
        config.setClusterName(clusterName());
        config.setProperty("hazelcast.socket.bind.any", "false");
        config.setProperty("hazelcast.phone.home.enabled", "false");

        NetworkConfig network = config.getNetworkConfig();
        network.setPort(port);
        // fail when the port is taken, as the clients would look for the member there
        network.setPortAutoIncrement(false);
        network.getInterfaces().setEnabled(true).addInterface(LOCALHOST);
        network.getJoin().getAutoDetectionConfig().setEnabled(false);
        network.getJoin().getMulticastConfig().setEnabled(false);
        return config;
    }

    @Override
    public Config createConfiguration(String name, int port, String instanceName, String componentName) {
        Config config = new Config();

        if (componentName == "configuration") {
            if (name == null) {
                if (instanceName != null) {
                    config.setInstanceName(instanceName);
                }
                config.getNetworkConfig().setPort(port);
                config.getNetworkConfig().getJoin().getAwsConfig().setEnabled(false);
                config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(true);
                config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
            } else {
                config.setInstanceName(name + "-" + instanceName);
                config.getMetricsConfig().setEnabled(false);
                config.getNetworkConfig().setPort(port);
                config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
            }
        } else if ((componentName == "list") || (componentName == "seda") || (componentName == "set")) {
            config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        } else if (componentName == "idempotent") {
            config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
            config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        } else if (componentName == "aggregation") {
            config.setInstanceName(instanceName);
            config.getMetricsConfig().setEnabled(false);
            config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
            config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(true).addMember("127.0.0.1");
        }
        return config;
    }
}
