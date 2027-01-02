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
package org.apache.camel.component.docker;

import java.util.Map;

import com.github.dockerjava.api.command.CommitCmd;
import com.github.dockerjava.api.command.CreateContainerCmd;
import com.github.dockerjava.api.command.ExecCreateCmd;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Capability;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.ExposedPorts;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.Volume;
import com.github.dockerjava.api.model.Volumes;
import com.github.dockerjava.api.model.VolumesFrom;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.docker.headers.BaseDockerHeaderTest;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;

/**
 * The parameters that hold a list work in the endpoint URI, with a semicolon between the elements. A header wins.
 */
class ListParametersUriTest extends BaseDockerHeaderTest<CreateContainerCmd> {

    @Mock
    private CreateContainerCmd create;
    @Mock
    private HostConfig hostConfig;
    @Mock
    private CommitCmd commit;
    @Mock
    private ExecCreateCmd exec;

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("direct:create").to("docker:containercreate?image=busybox&cmd=echo;hi&env=A=1;B=2&dns=1.1.1.1;8.8.8.8"
                                         + "&portSpecs=80;81&entryPoint=sh;-c&capAdd=NET_ADMIN;SYS_TIME&capDrop=CHOWN"
                                         + "&exposedPorts=80/tcp;53/udp&volumes=/data;/logs&volumesFrom=other:ro"
                                         + "&binds=/a:/b:ro;/c:/d");
                from("direct:commit").to("docker:containercommit?containerId=c1&cmd=echo;hi&env=A=1;B=2&portSpecs=80;81"
                                         + "&exposedPorts=80/tcp;53/udp&volumes=/data;/logs");
                from("direct:exec").to("docker:execcreate?containerId=c1&cmd=echo;hi");
                from("direct:invalid").to("docker:containercreate?image=busybox&capAdd=NET_ADMIN;NO_SUCH");
            }
        };
    }

    @Test
    void createContainer() {
        template.sendBody("direct:create", "");

        verify(create).withCmd("echo", "hi");
        verify(create).withEnv("A=1", "B=2");
        verify(create).withPortSpecs("80", "81");
        verify(create).withEntrypoint("sh", "-c");
        verify(create).withExposedPorts(ExposedPort.tcp(80), ExposedPort.udp(53));
        verify(create).withVolumes(new Volume("/data"), new Volume("/logs"));
        verify(hostConfig).withDns("1.1.1.1", "8.8.8.8");
        verify(hostConfig).withCapAdd(Capability.NET_ADMIN, Capability.SYS_TIME);
        verify(hostConfig).withCapDrop(Capability.CHOWN);
        verify(hostConfig).withVolumesFrom(VolumesFrom.parse("other:ro"));
        verify(hostConfig).withBinds(Bind.parse("/a:/b:ro"), Bind.parse("/c:/d"));
    }

    @Test
    void headerWins() {
        template.sendBodyAndHeaders("direct:create", "", Map.of(
                DockerConstants.DOCKER_CMD, "ls",
                DockerConstants.DOCKER_CAP_ADD, Capability.SYS_ADMIN,
                DockerConstants.DOCKER_CAP_DROP, "KILL;MKNOD",
                DockerConstants.DOCKER_VOLUMES, new Volume[] { new Volume("/header") },
                DockerConstants.DOCKER_ENTRYPOINT, "a;b"));

        verify(create).withCmd("ls");
        verify(create).withVolumes(new Volume("/header"));
        // a text in this header is one element
        verify(create).withEntrypoint("a;b");
        verify(hostConfig).withCapAdd(Capability.SYS_ADMIN);
        verify(hostConfig).withCapDrop(Capability.KILL, Capability.MKNOD);
    }

    @Test
    void commitContainer() {
        template.sendBody("direct:commit", "");

        verify(commit).withCmd("echo", "hi");
        verify(commit).withEnv("A=1", "B=2");
        verify(commit).withPortSpecs("80", "81");
        ArgumentCaptor<ExposedPorts> ports = ArgumentCaptor.forClass(ExposedPorts.class);
        verify(commit).withExposedPorts(ports.capture());
        assertArrayEquals(new ExposedPort[] { ExposedPort.tcp(80), ExposedPort.udp(53) }, ports.getValue().getExposedPorts());
        ArgumentCaptor<Volumes> volumes = ArgumentCaptor.forClass(Volumes.class);
        verify(commit).withVolumes(volumes.capture());
        assertArrayEquals(new Volume[] { new Volume("/data"), new Volume("/logs") }, volumes.getValue().getVolumes());
    }

    @Test
    void createExec() {
        template.sendBody("direct:exec", "");

        verify(exec).withCmd("echo", "hi");
    }

    @Test
    void invalidValueNamesTheParameter() {
        CamelExecutionException e
                = assertThrows(CamelExecutionException.class, () -> template.sendBody("direct:invalid", ""));
        IllegalArgumentException cause = assertInstanceOf(IllegalArgumentException.class, rootOf(e));
        assertTrue(cause.getMessage().contains("'NO_SUCH'") && cause.getMessage().contains("capAdd"), cause.getMessage());
    }

    private static Throwable rootOf(CamelExecutionException e) {
        Throwable answer = e.getCause();
        while (answer.getCause() != null && !answer.getMessage().startsWith("Invalid value")) {
            answer = answer.getCause();
        }
        return answer;
    }

    @Override
    protected void setupMocks() {
        // each test uses one of the operations
        lenient().when(dockerClient.createContainerCmd(anyString())).thenReturn(create);
        lenient().when(create.getHostConfig()).thenReturn(hostConfig);
        lenient().when(dockerClient.commitCmd(anyString())).thenReturn(commit);
        lenient().when(dockerClient.execCreateCmd(anyString())).thenReturn(exec);
    }

    @Override
    protected DockerOperation getOperation() {
        return DockerOperation.CREATE_CONTAINER;
    }
}
