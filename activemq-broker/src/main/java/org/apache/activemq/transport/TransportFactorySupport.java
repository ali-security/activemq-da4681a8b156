/**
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
package org.apache.activemq.transport;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.BrokerServiceAware;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.nio.BrokerNIOSSLTransportFactory;
import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.util.TypedFactoryFinder;
import org.apache.activemq.util.URISupport;
import org.apache.activemq.util.URISupport.CompositeData;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Map;

/**
 * @author <a href="http://hiramchirino.com">Hiram Chirino</a>
 */
public class TransportFactorySupport {

    private static final String WIRE_FORMAT_OPTION = "wireFormat";

    public static TransportServer bind(BrokerService brokerService, URI location) throws IOException {
        validateFactoryKeys(location);
        TransportFactory tf = BrokerNIOSSLTransportFactory.forBroker(TransportFactory.findTransportFactory(location));
        if( brokerService!=null && tf instanceof BrokerServiceAware) {
            ((BrokerServiceAware)tf).setBrokerService(brokerService);
        }
        try {
            if( brokerService!=null ) {
                SslContext.setCurrentSslContext(brokerService.getSslContext());
            }
            return tf.doBind(location);
        } finally {
            SslContext.setCurrentSslContext(null);
        }
    }

    /**
     * Validates the keys a transport URI hands to the transport and wire format
     * FactoryFinder lookups (the scheme of the URI and of every composite component
     * and any wireFormat option) so they can not escape the FactoryFinder
     * configured directories.
     *
     * @param location the URI to validate, null is ignored
     * @throws IOException if the URI contains a key that escapes a FactoryFinder directory
     *
     * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-33227-announcement.txt">CVE-2026-33227</a>
     */
    public static void validateFactoryKeys(URI location) throws IOException {
        if (location == null) {
            return;
        }
        validateFactoryKey(location.getScheme());

        final Map<String, String> options;
        try {
            if (URISupport.isCompositeURI(location)) {
                CompositeData data = URISupport.parseComposite(location);
                for (URI component : data.getComponents()) {
                    validateFactoryKeys(component);
                }
                options = data.getParameters();
            } else {
                options = URISupport.parseParameters(location);
            }
        } catch (URISyntaxException e) {
            // the transport reports the invalid URI when it parses it
            return;
        }

        for (Map.Entry<String, String> option : options.entrySet()) {
            final String name = option.getKey();
            if (name != null && (name.equals(WIRE_FORMAT_OPTION) || name.endsWith("." + WIRE_FORMAT_OPTION))) {
                validateFactoryKey(option.getValue());
            }
        }
    }

    /**
     * Validates a key that is handed to a transport, wire format or discovery agent
     * FactoryFinder lookup so it can not escape the FactoryFinder configured directory.
     *
     * @param key the key to validate, null is ignored
     * @throws IOException if the key escapes the FactoryFinder configured directory
     */
    public static void validateFactoryKey(String key) throws IOException {
        try {
            TypedFactoryFinder.validateKey(key);
        } catch (InstantiationException e) {
            throw IOExceptionSupport.create("Invalid factory key: [" + key + "], reason: " + e.getMessage(), e);
        }
    }

}
