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
package org.apache.camel.component.hazelcast;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.hazelcast.collection.IList;
import com.hazelcast.collection.IQueue;
import com.hazelcast.collection.ISet;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.Exchange;
import org.apache.camel.Producer;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The producers against a Hazelcast member: a missing operation, header or body fails with a message that names what is
 * missing, getAll gives a copy of the list or set, and removeIf works on a Hazelcast queue.
 */
class HazelcastProducerChecksTest extends CamelTestSupport {

    private static HazelcastInstance member;

    @BeforeAll
    static void startMember() {
        Config config = new Config();
        config.setClusterName("producer-checks-" + UUID.randomUUID());
        config.getMetricsConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
        member = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void stopMember() {
        if (member != null) {
            member.shutdown();
        }
    }

    @Override
    protected CamelContext createCamelContext() throws Exception {
        CamelContext context = super.createCamelContext();
        HazelcastCamelTestHelper.registerHazelcastComponents(context, member);
        return context;
    }

    @ParameterizedTest
    @ValueSource(strings = { "map", "multimap", "replicatedmap", "list", "set", "ringbuffer", "pncounter" })
    void noOperationNamesTheHeaderAndTheOption(String type) {
        IllegalArgumentException e = failure(() -> template.sendBody("hazelcast-" + type + ":no-operation", "a"));
        assertTrue(e.getMessage().contains(HazelcastConstants.OPERATION), e.getMessage());
        assertTrue(e.getMessage().contains("defaultOperation"), e.getMessage());
    }

    @ParameterizedTest
    @CsvSource({
            "map,PUT", "map,PUT_IF_ABSENT", "map,GET", "map,CONTAINS_KEY", "map,DELETE", "map,UPDATE",
            "map,EVICT",
            "multimap,PUT", "multimap,GET", "multimap,DELETE", "multimap,REMOVE_VALUE", "multimap,CONTAINS_KEY",
            "multimap,VALUE_COUNT",
            "replicatedmap,PUT", "replicatedmap,GET", "replicatedmap,DELETE", "replicatedmap,CONTAINS_KEY" })
    void keyOperationWithoutKeyNamesTheHeader(String type, HazelcastOperation operation) {
        IllegalArgumentException e = failure(() -> template.sendBodyAndHeader("hazelcast-" + type + ":no-key", "a",
                HazelcastConstants.OPERATION, operation));
        assertTrue(e.getMessage().contains(HazelcastConstants.OBJECT_ID), e.getMessage());
    }

    @ParameterizedTest
    @EnumSource(names = { "PUT", "PUT_IF_ABSENT" })
    void mapTtlOfAnyNumberType(HazelcastOperation operation) {
        // an Integer and a String are what a constant in the DSL gives
        for (Object ttl : List.of(2, 2L, "2")) {
            for (Object unit : List.of(TimeUnit.MINUTES, "MINUTES", "minutes")) {
                String key = operation + "-" + ttl.getClass() + "-" + unit.getClass() + "-" + unit;
                template.sendBodyAndHeaders("hazelcast-map:ttl", "a", Map.of(
                        HazelcastConstants.OPERATION, operation, HazelcastConstants.OBJECT_ID, key,
                        HazelcastConstants.TTL_VALUE, ttl, HazelcastConstants.TTL_UNIT, unit));
                assertEquals(TimeUnit.MINUTES.toMillis(2), member.getMap("ttl").getEntryView(key).getTtl(), key);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "PUT,CamelHazelcastObjectTtlValue,2,CamelHazelcastObjectTtlUnit",
            "PUT_IF_ABSENT,CamelHazelcastObjectTtlValue,2,CamelHazelcastObjectTtlUnit",
            "PUT,CamelHazelcastObjectTtlUnit,MINUTES,CamelHazelcastObjectTtlValue",
            "PUT_IF_ABSENT,CamelHazelcastObjectTtlUnit,MINUTES,CamelHazelcastObjectTtlValue" })
    void mapTtlWithOneHeaderNamesTheOther(HazelcastOperation operation, String header, String value, String missing) {
        Object typed = HazelcastConstants.TTL_VALUE.equals(header) ? Long.valueOf(value) : TimeUnit.valueOf(value);
        IllegalArgumentException e = failure(() -> template.sendBodyAndHeaders("hazelcast-map:ttl-one-header", "a", Map.of(
                HazelcastConstants.OPERATION, operation, HazelcastConstants.OBJECT_ID, "key", header, typed)));
        assertTrue(e.getMessage().contains(missing), e.getMessage());
        assertEquals(0, member.getMap("ttl-one-header").size());
    }

    @Test
    void listGetWithoutIndexNamesTheHeader() {
        member.getList("get-without-index").add("a");

        IllegalArgumentException e = failure(() -> template.sendBodyAndHeader("hazelcast-list:get-without-index", null,
                HazelcastConstants.OPERATION, HazelcastOperation.GET));
        assertTrue(e.getMessage().contains(HazelcastConstants.OBJECT_POS), e.getMessage());
    }

    @Test
    void listIndexOfAnyNumberType() {
        member.getList("index").addAll(List.of("a", "b"));

        // a constant in XML and YAML gives a String
        for (Object index : List.of(1, 1L, "1")) {
            assertEquals("b", template.requestBodyAndHeaders("hazelcast-list:index", null, Map.of(
                    HazelcastConstants.OPERATION, HazelcastOperation.GET, HazelcastConstants.OBJECT_POS, index)));
        }
    }

    @Test
    void listIndexThatIsNotAnIndexNamesTheHeader() {
        IList<Object> list = member.getList("no-index");
        list.add("a");

        // 4294967296 is 0 when it is cut to an int
        for (Object index : List.of("first", "", 4294967296L, "4294967296")) {
            IllegalArgumentException e = failure(() -> template.sendBodyAndHeaders("hazelcast-list:no-index", null, Map.of(
                    HazelcastConstants.OPERATION, HazelcastOperation.REMOVE_VALUE, HazelcastConstants.OBJECT_POS, index)));
            assertTrue(e.getMessage().contains(HazelcastConstants.OBJECT_POS), e.getMessage());
        }
        assertEquals(1, list.size());
    }

    @Test
    void mapGetAllWithKeysOfAnyType() {
        member.getMap("keys").putAll(Map.of("a", 1, "b", 2, "c", 3, 4, "four"));

        for (Object keys : List.of(Set.of("a", "b"), List.of("a", "b"), new String[] { "a", "b" }, "a,b", " a , b,")) {
            assertEquals(Map.of("a", 1, "b", 2), getAll(keys), keys.toString());
        }
        assertEquals(Map.of("c", 3), getAll("c"));
        // the keys keep their type
        assertEquals(Map.of(4, "four"), getAll(List.of(4)));
        assertEquals(Map.of(4, "four"), getAll(4));
    }

    private Object getAll(Object keys) {
        return template.requestBodyAndHeaders("hazelcast-map:keys", null, Map.of(
                HazelcastConstants.OPERATION, HazelcastOperation.GET_ALL, HazelcastConstants.OBJECT_ID, keys));
    }

    @Test
    void mapGetAllWithoutKeysIsEmpty() {
        member.getMap("no-keys").put("a", 1);

        assertEquals(Map.of(), template.requestBodyAndHeader("hazelcast-map:no-keys", null,
                HazelcastConstants.OPERATION, HazelcastOperation.GET_ALL));
    }

    @Test
    void pnCounterStartsAgainAfterDestroy() throws Exception {
        // two producers that stay started, as in two routes
        Producer first = startedCounterProducer();
        Producer second = startedCounterProducer();
        assertEquals(1L, count(first, HazelcastOperation.INCREMENT));
        assertEquals(2L, count(second, HazelcastOperation.INCREMENT));

        count(first, HazelcastOperation.DESTROY);

        assertEquals(0L, count(first, HazelcastOperation.GET));
        assertEquals(1L, count(second, HazelcastOperation.INCREMENT));
        assertEquals(1L, count(first, HazelcastOperation.GET));
    }

    private Producer startedCounterProducer() throws Exception {
        Producer producer = context.getEndpoint("hazelcast-pncounter:destroyed").createProducer();
        context.addService(producer);
        return producer;
    }

    private static Object count(Producer producer, HazelcastOperation operation) throws Exception {
        Exchange exchange = producer.getEndpoint().createExchange();
        exchange.getMessage().setHeader(HazelcastConstants.OPERATION, operation);
        producer.process(exchange);
        return exchange.getMessage().getBody();
    }

    @Test
    void unknownOperationNamesTheReplicatedMap() {
        IllegalArgumentException e = failure(() -> template.sendBodyAndHeaders("hazelcast-replicatedmap:unknown", null,
                Map.of(HazelcastConstants.OPERATION, HazelcastOperation.GET_ALL, HazelcastConstants.OBJECT_ID, "a")));
        assertTrue(e.getMessage().contains("REPLICATED MAP"), e.getMessage());
    }

    @Test
    void listGetAllGivesACopy() {
        IList<Object> list = member.getList("get-all");
        list.add("a");

        List<?> body = template.requestBodyAndHeader("hazelcast-list:get-all", null, HazelcastConstants.OPERATION,
                HazelcastOperation.GET_ALL, List.class);
        assertFalse(body instanceof IList, "the body is the distributed list itself");

        // a change of the distributed list does not show in the body, and the reverse
        list.add("b");
        assertEquals(List.of("a"), body);
        ((List<Object>) body).add("c");
        assertEquals(List.of("a", "b"), new ArrayList<>(list));
    }

    @Test
    void setGetAllGivesACopy() {
        ISet<Object> set = member.getSet("get-all");
        set.add("a");

        Set<?> body = template.requestBodyAndHeader("hazelcast-set:get-all", null, HazelcastConstants.OPERATION,
                HazelcastOperation.GET_ALL, Set.class);
        assertFalse(body instanceof ISet, "the body is the distributed set itself");

        // a change of the distributed set does not show in the body, and the reverse
        set.add("b");
        assertEquals(Set.of("a"), body);
        ((Set<Object>) body).add("c");
        assertEquals(Set.of("a", "b"), Set.copyOf(set));
    }

    @Test
    void queueRemoveIfRemovesTheMatchingItems() {
        IQueue<Object> queue = member.getQueue("remove-if");
        queue.addAll(List.of("a", "bb", "ccc", "dd", "bb"));

        Predicate<Object> twoLetters = item -> item.toString().length() == 2;
        Boolean removed = template.requestBodyAndHeader("hazelcast-queue:remove-if", twoLetters,
                HazelcastConstants.OPERATION, HazelcastOperation.REMOVE_IF, Boolean.class);
        assertTrue(removed);
        assertEquals(List.of("a", "ccc"), new ArrayList<>(queue));

        // nothing matches any more
        removed = template.requestBodyAndHeader("hazelcast-queue:remove-if", twoLetters,
                HazelcastConstants.OPERATION, HazelcastOperation.REMOVE_IF, Boolean.class);
        assertFalse(removed);
        assertEquals(List.of("a", "ccc"), new ArrayList<>(queue));
    }

    @Test
    void queueRemoveIfWithoutPredicateSaysSo() {
        IQueue<Object> queue = member.getQueue("remove-if-without-predicate");
        queue.add("a");

        IllegalArgumentException e = failure(() -> template.sendBodyAndHeader("hazelcast-queue:remove-if-without-predicate",
                null, HazelcastConstants.OPERATION, HazelcastOperation.REMOVE_IF));
        assertTrue(e.getMessage().contains("Predicate"), e.getMessage());
        assertEquals(1, queue.size());
    }

    @Test
    void queueDrainToWithoutCollectionNamesTheHeader() {
        IQueue<Object> queue = member.getQueue("drain-to-without-collection");
        queue.add("a");

        IllegalArgumentException e = failure(() -> template.sendBodyAndHeader("hazelcast-queue:drain-to-without-collection",
                null, HazelcastConstants.OPERATION, HazelcastOperation.DRAIN_TO));
        assertTrue(e.getMessage().contains(HazelcastConstants.DRAIN_TO_COLLECTION), e.getMessage());
        // no item was taken from the queue
        assertEquals(1, queue.size());
    }

    @Test
    void pnCounterGetAndAddWithoutBodySaysSo() {
        IllegalArgumentException e = failure(() -> template.sendBodyAndHeader("hazelcast-pncounter:get-and-add", null,
                HazelcastConstants.OPERATION, HazelcastOperation.GET_AND_ADD));
        assertTrue(e.getMessage().contains("numeric body"), e.getMessage());
        assertEquals(0, member.getPNCounter("get-and-add").get());
    }

    @Test
    void sedaBodyNeitherSerializableNorBytesSaysSo() {
        IllegalArgumentException e = failure(() -> template.sendBody("hazelcast-seda:not-serializable", new NotSerializable()));
        assertTrue(e.getMessage().contains("Serializable or convertible to bytes"), e.getMessage());
        assertTrue(e.getMessage().contains(NotSerializable.class.getName()), e.getMessage());
        assertEquals(0, member.getQueue("not-serializable").size());
    }

    @Test
    void sedaWithoutBodySaysSo() {
        IllegalArgumentException e = failure(() -> template.sendBody("hazelcast-seda:no-body", null));
        assertTrue(e.getMessage().contains("no body"), e.getMessage());
        assertEquals(0, member.getQueue("no-body").size());
    }

    private static IllegalArgumentException failure(Runnable send) {
        CamelExecutionException e = assertThrows(CamelExecutionException.class, send::run);
        return assertInstanceOf(IllegalArgumentException.class, e.getCause());
    }

    /**
     * A body that is not Serializable and that no type converter turns into bytes.
     */
    private static final class NotSerializable {
    }
}
