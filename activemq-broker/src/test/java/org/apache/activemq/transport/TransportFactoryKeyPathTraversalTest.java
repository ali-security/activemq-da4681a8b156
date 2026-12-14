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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.EscapedFactory;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.NotAFactory;
import org.apache.activemq.command.DiscoveryEvent;
import org.apache.activemq.network.DiscoveryNetworkConnector;
import org.apache.activemq.network.MulticastNetworkConnector;
import org.apache.activemq.network.NetworkBridgeFactory;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.discovery.DiscoveryAgent;
import org.apache.activemq.transport.discovery.DiscoveryListener;
import org.apache.activemq.transport.logwriters.CustomLogWriter;
import org.apache.activemq.transport.logwriters.DefaultLogWriter;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.util.LogWriterFinder;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies the broker does not hand keys taken from transport URIs to the transport,
 * wire format and log writer FactoryFinder lookups when they escape their
 * META-INF/services directory.
 */
public class TransportFactoryKeyPathTraversalTest {

    // META-INF/services/org/apache/activemq/test-escape is outside of every
    // FactoryFinder directory and maps to a class implementing WireFormatFactory
    private static final String ESCAPING_WIRE_FORMAT = "../test-escape";
    private static final String ESCAPING_LOG_WRITER = "../../test-escape";

    private static final String SEPARATORS_REASON = "Provided key may not contain path separators";
    private static final String ESCAPES_REASON = "Provided key escapes the FactoryFinder configured directory";

    private final List<String> requestedPaths = new CopyOnWriteArrayList<String>();
    private ObjectFactory originalObjectFactory;

    @Before
    public void setUp() throws Exception {
        EscapedFactory.INSTANCES.set(0);
        NotAFactory.INSTANCES.set(0);
        originalObjectFactory = FactoryFinder.getObjectFactory();
        // record every path handed to the object factory so the tests can verify
        // that an escaping key is rejected before it ever reaches the lookup
        FactoryFinder.setObjectFactory(new ObjectFactory() {
            @Override
            public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
                requestedPaths.add(path);
                return originalObjectFactory.create(path);
            }
        });
    }

    @After
    public void tearDown() throws Exception {
        FactoryFinder.setObjectFactory(originalObjectFactory);
    }

    @Test
    public void testValidateFactoryKeys() throws Exception {
        // valid URIs are accepted
        TransportFactorySupport.validateFactoryKeys(null);
        TransportFactorySupport.validateFactoryKeys(new URI("tcp://localhost:61616?wireFormat=default&wireFormat.maxFrameSize=1024"));
        TransportFactorySupport.validateFactoryKeys(new URI("failover:(tcp://localhost:61616,tcp://localhost:61617)?randomize=false&nested.wireFormat=default"));
        TransportFactorySupport.validateFactoryKeys(new URI("static:(tcp://localhost:61616)"));
        TransportFactorySupport.validateFactoryKeys(new URI("vm://localhost?broker.persistent=false"));

        assertRejected("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT, SEPARATORS_REASON);
        assertRejected("tcp://localhost:61616?wireFormat=..%5Ctest-escape", SEPARATORS_REASON);
        assertRejected("tcp://localhost:61616?wireFormat=%2E%2E%2Ftest-escape", SEPARATORS_REASON);
        assertRejected("tcp://localhost:61616?wireFormat=..", ESCAPES_REASON);
        assertRejected("failover:(tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT + ")", SEPARATORS_REASON);
        assertRejected("failover:(tcp://localhost:61616)?nested.wireFormat=" + ESCAPING_WIRE_FORMAT, SEPARATORS_REASON);
        assertRejected("static:(failover:(tcp://localhost:61616?wireFormat=..))", ESCAPES_REASON);
    }

    @Test
    public void testBindRejectsEscapingWireFormat() throws Exception {
        try {
            TransportFactorySupport.bind(null, new URI("tcp://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have rejected the wire format");
        } catch (IOException e) {
            assertInvalidKey(e, SEPARATORS_REASON);
        }
        assertNotRequested();
    }

    @Test
    public void testBrokerConnectorRejectsEscapingWireFormat() throws Exception {
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        try {
            broker.addConnector("tcp://localhost:0?wireFormat=" + ESCAPING_WIRE_FORMAT);
            fail("should have rejected the wire format");
        } catch (IOException e) {
            assertInvalidKey(e, SEPARATORS_REASON);
        }
        assertNotRequested();
    }

    @Test
    public void testDiscoveredServiceRejectsEscapingWireFormat() throws Exception {
        RecordingDiscoveryAgent agent = new RecordingDiscoveryAgent();
        DiscoveryNetworkConnector connector = new DiscoveryNetworkConnector();
        connector.setDiscoveryAgent(agent);
        connector.setLocalUri(new URI("vm://localhost"));
        connector.setBrokerService(new BrokerService());

        // a service advertised by a remote peer
        DiscoveryEvent event = new DiscoveryEvent("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT);
        connector.onServiceAdd(event);

        // the discovered service is reported as failed without loading the wire format
        assertEquals(1, agent.failed.size());
        assertSame(event, agent.failed.get(0));
        assertNotRequested();
    }

    @Test
    public void testMulticastNetworkConnectorRejectsEscapingWireFormat() throws Exception {
        MulticastNetworkConnector connector = new MulticastNetworkConnector(
                new URI("multicast://default?wireFormat=" + ESCAPING_WIRE_FORMAT));
        connector.setLocalUri(new URI("vm://localhost"));
        try {
            connector.start();
            fail("should have rejected the wire format");
        } catch (IOException e) {
            assertInvalidKey(e, SEPARATORS_REASON);
        }
        assertNotRequested();
    }

    @Test
    public void testNetworkBridgeLocalTransportRejectsEscapingWireFormat() throws Exception {
        try {
            NetworkBridgeFactory.createLocalAsyncTransport(new URI("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT));
            fail("should have rejected the wire format");
        } catch (IOException e) {
            assertInvalidKey(e, SEPARATORS_REASON);
        }
        assertNotRequested();
    }

    @Test
    public void testProxyConnectorRejectsEscapingWireFormat() throws Exception {
        URI escaping = new URI("tcp://localhost:61616?wireFormat=" + ESCAPING_WIRE_FORMAT);
        URI valid = new URI("tcp://localhost:0");

        assertProxyRejected(escaping, valid, null);
        assertProxyRejected(valid, escaping, null);
        assertProxyRejected(valid, valid, new URI("vm://localhost?wireFormat=" + ESCAPING_WIRE_FORMAT));
        assertNotRequested();
    }

    @Test
    public void testVmTransportRejectsEscapingWireFormat() throws Exception {
        BrokerService broker = new BrokerService();
        broker.setBrokerName("factoryKeyTest");
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.start();
        try {
            try {
                TransportFactory.connect(new URI("vm://factoryKeyTest?create=false&marshal=true&wireFormat=" + ESCAPING_WIRE_FORMAT));
                fail("should have rejected the wire format");
            } catch (IOException e) {
                assertInvalidKey(e, SEPARATORS_REASON);
            }
            assertNotRequested();
        } finally {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void testLogWriterFinderRejectsEscapingName() throws Exception {
        LogWriterFinder finder = new LogWriterFinder("META-INF/services/org/apache/activemq/transport/logwriters/");

        assertLogWriterRejected(finder, ESCAPING_LOG_WRITER, SEPARATORS_REASON);
        assertLogWriterRejected(finder, "..\\..\\test-escape", SEPARATORS_REASON);
        assertLogWriterRejected(finder, "..", ESCAPES_REASON);
        // a class of the wrong type is never instantiated
        assertLogWriterRejected(finder, "test-invalid",
                NotAFactory.class.getName() + " is not assignable to interface " + LogWriter.class.getName());
        assertEquals(0, EscapedFactory.INSTANCES.get());
        assertEquals(0, NotAFactory.INSTANCES.get());

        // valid names still work
        assertTrue(finder.newInstance("default") instanceof DefaultLogWriter);
        assertTrue(finder.newInstance("custom") instanceof CustomLogWriter);
    }

    @Test
    public void testTransportLoggerRejectsEscapingLogWriterName() throws Exception {
        try {
            TransportLoggerFactory.getInstance().createTransportLogger(null, ESCAPING_LOG_WRITER, false, false, 1099);
            fail("should have rejected the log writer name");
        } catch (IOException e) {
            assertInvalidKey(e, SEPARATORS_REASON);
        }
        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    private void assertProxyRejected(URI bind, URI remote, URI localUri) throws Exception {
        ProxyConnector connector = new ProxyConnector();
        connector.setName("factory-key-test");
        connector.setBind(bind);
        connector.setRemote(remote);
        connector.setLocalUri(localUri);
        try {
            connector.start();
            fail("should have rejected the wire format");
        } catch (IOException e) {
            assertInvalidKey(e, SEPARATORS_REASON);
        } finally {
            connector.stop();
        }
    }

    private static void assertRejected(String uri, String expectedReason) throws Exception {
        try {
            TransportFactorySupport.validateFactoryKeys(new URI(uri));
            fail("should have rejected " + uri);
        } catch (IOException e) {
            assertInvalidKey(e, expectedReason);
        }
    }

    private static void assertLogWriterRejected(LogWriterFinder finder, String name, String expectedReason) throws Exception {
        try {
            finder.newInstance(name);
            fail("should have rejected " + name);
        } catch (InstantiationException e) {
            assertTrue("Unexpected message: " + e.getMessage(), e.getMessage().contains(expectedReason));
        }
    }

    private static void assertInvalidKey(Throwable e, String expectedReason) {
        Throwable cause = e;
        while (cause != null && !(cause instanceof InstantiationException)) {
            cause = cause.getCause();
        }
        assertNotNull("Unexpected exception: " + e, cause);
        assertTrue("Unexpected message: " + cause.getMessage(), cause.getMessage().contains(expectedReason));
    }

    private void assertNotRequested() {
        for (String path : requestedPaths) {
            assertFalse("Escaping path handed to the object factory: " + path, path.contains("test-escape"));
        }
        assertEquals(0, EscapedFactory.INSTANCES.get());
    }

    private static class RecordingDiscoveryAgent implements DiscoveryAgent {
        private final List<DiscoveryEvent> failed = new CopyOnWriteArrayList<DiscoveryEvent>();

        @Override
        public void setDiscoveryListener(DiscoveryListener listener) {
        }

        @Override
        public void registerService(String name) {
        }

        @Override
        public void serviceFailed(DiscoveryEvent event) {
            failed.add(event);
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }
    }
}
