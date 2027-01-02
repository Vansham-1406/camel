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

import java.lang.reflect.Array;
import java.util.Locale;
import java.util.function.Function;

import org.apache.camel.CamelContext;
import org.apache.camel.Message;
import org.apache.camel.util.StringHelper;
import org.apache.commons.lang3.BooleanUtils;

/**
 * Utility methods for Docker Component
 */
public final class DockerHelper {

    private static final String STRING_DELIMITER = ";";
    private static final String DOCKER_HUB = "docker.io";

    private DockerHelper() {
        // Helper class
    }

    /**
     * Transforms a Docker Component header value to its analogous URI parameter
     *
     * @param  name
     * @return
     */
    public static String transformFromHeaderName(String name) {
        StringHelper.notEmpty(name, "name");

        StringBuilder formattedName = new StringBuilder();

        String nameSubstring = name.substring(DockerConstants.DOCKER_PREFIX.length());

        if (nameSubstring.length() > 0) {
            formattedName.append(nameSubstring.substring(0, 1).toLowerCase());
            formattedName.append(nameSubstring, 1, nameSubstring.length());
        }

        return formattedName.toString();
    }

    /**
     * Attempts to locate a given property name within a URI parameter or the message header. A found value in a message
     * header takes precedence over a URI parameter.
     *
     * @param  name
     * @param  configuration
     * @param  message
     * @param  clazz
     * @return
     */
    public static <T> T getProperty(String name, DockerConfiguration configuration, Message message, Class<T> clazz) {
        return getProperty(name, configuration, message, clazz, null);
    }

    /**
     * Attempts to locate a given property name within a URI parameter or the message header. A found value in a message
     * header takes precedence over a URI parameter. Returns a default value if given
     *
     * @param  name
     * @param  configuration
     * @param  message
     * @param  clazz
     * @param  defaultValue
     * @return
     */
    @SuppressWarnings("unchecked")
    public static <
            T> T getProperty(String name, DockerConfiguration configuration, Message message, Class<T> clazz, T defaultValue) {
        // First attempt to locate property from Message Header, then fallback
        // to Endpoint property

        if (message != null) {
            T headerProperty = message.getHeader(name, clazz);

            if (headerProperty != null) {
                return headerProperty;
            }
        }

        Object prop = configuration.getParameters().get(transformFromHeaderName(name));

        if (prop != null) {

            if (clazz.isAssignableFrom(prop.getClass())) {
                return (T) prop;
            } else if (message != null && message.getExchange() != null) {
                // Use CamelContext TypeConverter for all type conversions
                return message.getExchange().getContext().getTypeConverter().convertTo(clazz, prop);
            } else {
                // Fallback to old logic if message/exchange not available
                if (Integer.class == clazz) {
                    return (T) Integer.valueOf((String) prop);
                } else if (Boolean.class == clazz) {
                    return (T) BooleanUtils.toBooleanObject((String) prop, "true", "false", "null");
                }
            }
        } else if (defaultValue != null) {
            return defaultValue;
        }

        return null;
    }

    /**
     * Attempts to locate a given property name within a URI parameter, using the CamelContext's TypeConverter for type
     * conversions. This overload is for callers that do not have a Message, such as consumers.
     *
     * @param  name          the header/property name (e.g. {@code DockerConstants.DOCKER_API_REQUEST_TIMEOUT})
     * @param  configuration the Docker endpoint configuration (URI params are checked first)
     * @param  context       the CamelContext whose TypeConverter is used for String-to-T conversion
     * @param  clazz         the target type
     * @param  defaultValue  the value to return when the property is absent or cannot be converted
     * @return               the resolved value, or {@code defaultValue} when not found
     */
    @SuppressWarnings("unchecked")
    public static <T> T getProperty(
            String name, DockerConfiguration configuration, CamelContext context, Class<T> clazz, T defaultValue) {

        Object prop = configuration.getParameters().get(transformFromHeaderName(name));

        if (prop != null) {
            if (clazz.isAssignableFrom(prop.getClass())) {
                return (T) prop;
            }
            return context.getTypeConverter().convertTo(clazz, prop);
        } else if (defaultValue != null) {
            return defaultValue;
        }

        return null;
    }

    /**
     * Attempts to locate a given property which is an array by name within a URI parameter or the message header. A
     * found value in a message header takes precedence over a URI parameter. The value is an object or an array of the
     * type, or a text with a semicolon between the elements.
     *
     * @param  name
     * @param  configuration
     * @param  message
     * @param  clazz
     * @param  parser                   creates an element from its text
     * @return                          the elements, or <tt>null</tt> if there is no value
     * @throws IllegalArgumentException if the text of an element is not valid
     */
    @SuppressWarnings("unchecked")
    public static <T> T[] getArrayProperty(
            String name, DockerConfiguration configuration, Message message, Class<T> clazz, Function<String, T> parser) {

        Object value = message != null ? message.getHeader(name) : null;

        if (clazz.isInstance(value)) {
            T[] answer = (T[]) Array.newInstance(clazz, 1);
            answer[0] = (T) value;
            return answer;
        }

        if (value == null) {
            value = configuration.getParameters().get(transformFromHeaderName(name));
        }

        if (value instanceof String text) {
            value = text.split(STRING_DELIMITER);
        }

        if (value instanceof Object[] && clazz.isAssignableFrom(value.getClass().getComponentType())) {
            return (T[]) value;
        }

        if (value instanceof String[] texts) {
            T[] answer = (T[]) Array.newInstance(clazz, texts.length);
            for (int i = 0; i < texts.length; i++) {
                try {
                    answer[i] = parser.apply(texts[i].trim());
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException(
                            "Invalid value '" + texts[i] + "' of the Docker parameter " + transformFromHeaderName(name), e);
                }
            }
            return answer;
        }

        return null;
    }

    /**
     * Returns the registry host (with the port, if any) of an image reference, following the rules of Docker: the first
     * path component is a registry when it contains a dot or a colon, is <tt>localhost</tt> or has upper case letters;
     * otherwise the image is on Docker Hub. The names of Docker Hub are returned as <tt>docker.io</tt>, and the host is
     * in lower case.
     *
     * @param  image the image reference, such as <tt>ubuntu:24.04</tt> or <tt>myregistry:5000/team/app@sha256:...</tt>
     * @return       the registry host, or <tt>null</tt> if the image is empty
     */
    public static String getImageRegistryHost(String image) {
        if (image == null || image.isBlank()) {
            return null;
        }
        int slash = image.indexOf('/');
        if (slash == -1) {
            return DOCKER_HUB;
        }
        String first = image.substring(0, slash);
        if (first.indexOf('.') == -1 && first.indexOf(':') == -1 && !"localhost".equals(first)
                && first.equals(first.toLowerCase(Locale.ROOT))) {
            return DOCKER_HUB;
        }
        return normalizeRegistryHost(first);
    }

    /**
     * Returns the registry host (with the port, if any) of a registry server address, such as
     * <tt>https://index.docker.io/v1/</tt> or <tt>myregistry:5000</tt>. The scheme and the path are ignored, the names
     * of Docker Hub are returned as <tt>docker.io</tt>, and the host is in lower case.
     *
     * @param  serverAddress the server address of the registry
     * @return               the registry host, or <tt>null</tt> if the server address is empty
     */
    public static String getServerAddressRegistryHost(String serverAddress) {
        if (serverAddress == null || serverAddress.isBlank()) {
            return null;
        }
        String host = serverAddress.trim();
        int scheme = host.indexOf("://");
        if (scheme != -1) {
            host = host.substring(scheme + 3);
        }
        int slash = host.indexOf('/');
        if (slash != -1) {
            host = host.substring(0, slash);
        }
        return host.isEmpty() ? null : normalizeRegistryHost(host);
    }

    private static String normalizeRegistryHost(String host) {
        String answer = host.toLowerCase(Locale.ROOT);
        if ("index.docker.io".equals(answer) || "registry-1.docker.io".equals(answer)) {
            return DOCKER_HUB;
        }
        return answer;
    }

    /**
     * Attempts to locate a list of texts within a URI parameter or the message header. A found value in a message
     * header takes precedence over a URI parameter. The value is an array, or a text with a semicolon between the
     * elements.
     *
     * @param  name
     * @param  configuration
     * @param  message
     * @return               the elements, or <tt>null</tt> if there is no value
     */
    public static String[] parseDelimitedString(String name, DockerConfiguration configuration, Message message) {

        Object value = message.getHeader(name);

        if (value == null) {
            value = configuration.getParameters().get(transformFromHeaderName(name));
        }

        if (value instanceof String text) {
            return text.split(STRING_DELIMITER);
        }

        if (value instanceof String[] texts) {
            return texts;
        }

        return null;
    }

}
