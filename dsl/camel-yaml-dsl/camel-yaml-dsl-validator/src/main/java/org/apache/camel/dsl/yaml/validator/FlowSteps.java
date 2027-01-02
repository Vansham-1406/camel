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
package org.apache.camel.dsl.yaml.validator;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import com.networknt.schema.path.NodePath;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * The routes of a file with the steps where they run. The YAML DSL makes the steps after an EIP that has no steps of
 * its own the steps of that EIP (flow mode, CAMEL-16504):
 *
 * <pre>
 * - split:                       - split:
 *     tokenize: {token: ","}         tokenize: {token: ","}
 * - log: "${body}"         is        steps:
 *                                      - log: "${body}"
 * </pre>
 *
 * Only for a split and an aggregate, whose steps get another message than the steps after them. The steps of any other
 * EIP, such as a filter or a transacted, go on with the message of the route, so it is the same for the checks where
 * they are written.
 */
final class FlowSteps {

    private static final Set<String> EIPS = Set.of("split", "aggregate");

    private final JsonNode tree;
    /** Where a node that was moved is in the file, by its location in the tree. */
    private final Map<NodePath, NodePath> moved = new HashMap<>();

    FlowSteps(JsonNode target, NodePath path) {
        this.tree = move(target, path, path);
    }

    /** The tree with the steps moved; the one of the file when there is nothing to move. */
    JsonNode tree() {
        return tree;
    }

    /** The location in the file of a location in the tree. */
    NodePath inFile(NodePath at) {
        for (NodePath p = moved.isEmpty() ? null : at; p != null; p = p.getParent()) {
            NodePath file = moved.get(p);
            if (file != null) {
                for (int i = p.getNameCount(); i < at.getNameCount(); i++) {
                    file = at.getElement(i) instanceof Integer index
                            ? file.append(index) : file.append(String.valueOf(at.getElement(i)));
                }
                return file;
            }
        }
        return at;
    }

    /**
     * A copy of the node with the steps moved, or the node itself when there are none to move.
     *
     * @param at   the location in the tree
     * @param file the location in the file
     */
    private JsonNode move(JsonNode node, NodePath at, NodePath file) {
        if (node.isArray()) {
            ArrayNode answer = JsonNodeFactory.instance.arrayNode();
            boolean changed = false;
            for (int i = 0; i < node.size(); i++) {
                JsonNode child = move(node.get(i), at.append(i), file.append(i));
                changed |= child != node.get(i);
                answer.add(child);
            }
            return changed ? answer : node;
        }
        if (!node.isObject()) {
            return node;
        }
        ObjectNode answer = JsonNodeFactory.instance.objectNode();
        boolean changed = false;
        for (String key : node.propertyNames()) {
            JsonNode value = node.get(key);
            JsonNode child = "steps".equals(key) && value.isArray()
                    ? moveSteps(value, 0, at.append(key), file.append(key)) : move(value, at.append(key), file.append(key));
            changed |= child != value;
            answer.set(key, child);
        }
        return changed ? answer : node;
    }

    /**
     * The steps from index start, where a split with no steps of its own ends the list: the steps after it are in it.
     */
    private JsonNode moveSteps(JsonNode steps, int start, NodePath at, NodePath file) {
        ArrayNode answer = JsonNodeFactory.instance.arrayNode();
        boolean changed = start > 0;
        for (int i = start; i < steps.size(); i++) {
            NodePath stepAt = at.append(i - start);
            NodePath stepFile = file.append(i);
            if (start > 0) {
                moved.put(stepAt, stepFile);
            }
            JsonNode step = steps.get(i);
            String name = i + 1 < steps.size() ? takesTheStepsAfterIt(step) : null;
            if (name != null) {
                ObjectNode eip = JsonNodeFactory.instance.objectNode();
                for (String key : step.get(name).propertyNames()) {
                    eip.set(key, step.get(name).get(key));
                }
                eip.set("steps", moveSteps(steps, i + 1, stepAt.append(name).append("steps"), file));
                answer.add(JsonNodeFactory.instance.objectNode().set(name, eip));
                return answer;
            }
            JsonNode child = move(step, stepAt, stepFile);
            changed |= child != step;
            answer.add(child);
        }
        return changed ? answer : steps;
    }

    /** The name of the EIP of a step that has no steps of its own and takes the ones after it, or null. */
    private static String takesTheStepsAfterIt(JsonNode step) {
        if (!step.isObject() || step.size() != 1) {
            return null;
        }
        String name = step.propertyNames().iterator().next();
        JsonNode eip = step.get(name);
        return EIPS.contains(name) && eip.isObject() && (!eip.has("steps") || eip.get("steps").isEmpty()) ? name : null;
    }
}
