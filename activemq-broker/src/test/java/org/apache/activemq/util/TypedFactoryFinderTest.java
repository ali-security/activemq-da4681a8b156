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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.activemq.broker.BrokerFactoryHandler;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.EscapedFactory;
import org.apache.activemq.broker.FactoryFinderPathTraversalTest.NotAFactory;
import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.nio.NIOTransportFactory;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.util.FactoryFinder.StandaloneObjectFactory;
import org.apache.activemq.util.TypedFactoryFinder.PathValidatingObjectFactory;
import org.junit.Test;

public class TypedFactoryFinderTest {

    private static final String TRANSPORT_FACTORY_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String WIREFORMAT_FACTORY_PATH = "META-INF/services/org/apache/activemq/wireformat/";
    private static final String GROUPS_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";
    private static final String BROKER_FACTORY_PATH = "META-INF/services/org/apache/activemq/broker/";

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../../tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal2() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("..");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory",
                    e.getMessage());
        }
    }

    @Test
    public void testPathTraversal3() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        // test backslashes as well
        try {
            finder.newInstance("..\\..\\tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Verify interface check works to verify that
    // any classes loaded will implement/extend the required type
    @Test
    public void testInterfaceMismatch() throws Exception {
        // use wrong interface type, WIREFORMAT_FACTORY_PATH should be of type WireFormatFactory
        // and not TransportFactory
        TypedFactoryFinder<TransportFactory> factory = new TypedFactoryFinder<>(WIREFORMAT_FACTORY_PATH,
                TransportFactory.class);
        assertEquals(TransportFactory.class, factory.getRequiredType());
        // This is a valid impl in the wireformat directory, but it isn't a TransportFactory type
        try {
            factory.newInstance("default");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                    TransportFactory.class.getName()));
        }
    }

    // Test that impls of the required type are not filtered
    @Test
    public void testAllowAll() throws Exception {
        TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH,
                TransportFactory.class);
        assertEquals(TransportFactory.class, finder.getRequiredType());
        assertTrue(finder.newInstance("tcp") instanceof TcpTransportFactory);
        assertTrue(finder.newInstance("ssl") instanceof SslTransportFactory);
        assertTrue(finder.newInstance("nio") instanceof NIOTransportFactory);
        // should not contain backslashes, even on Windows
        assertFalse(finder.resolvePath("tcp").contains("\\"));
        assertEquals(TRANSPORT_FACTORY_PATH + "tcp", finder.resolvePath("tcp"));

        try {
            // abc is allowed because it does not escape the directory but
            // we should not be able to find it
            finder.newInstance("abc");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }
    }

    @Test
    public void testBackslashReplace() throws Exception {
        // Forward slashes are usually used but this test uses backslashes to
        // test that resolvePath() will replace any backslashes
        String backslashPath = GROUPS_FACTORY_PATH.replace("/", "\\");
        TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<>(backslashPath,
                MessageGroupMapFactory.class);
        assertTrue(finder.newInstance("simple") instanceof SimpleMessageGroupMapFactory);
        // should not contain backslashes
        assertFalse(finder.resolvePath("simple").contains("\\"));
    }

    // A custom ObjectFactory (like the OSGi one) must only be handed the resolved path
    // and the object it creates must still be of the required type
    @Test
    public void testCustomObjectFactory() throws Exception {
        final List<String> paths = new ArrayList<>();
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new ObjectFactory() {
            @Override
            public Object create(String path) {
                paths.add(path);
                return path.endsWith("/default") ? new OpenWireFormatFactory() : new TcpTransportFactory();
            }
        });
        try {
            TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH,
                    TransportFactory.class);
            assertNotNull(finder.newInstance("tcp"));
            assertEquals(TRANSPORT_FACTORY_PATH + "tcp", paths.get(0));

            try {
                finder.newInstance("../../tcp");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertEquals("Provided key may not contain path separators", e.getMessage());
            }

            try {
                finder.newInstance("..");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
            }
            // the object factory was never asked for an escaping path
            assertEquals(1, paths.size());

            try {
                finder.newInstance("default");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                        TransportFactory.class.getName()));
            }
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    @Test
    public void testValidateKey() throws Exception {
        TypedFactoryFinder.validateKey(null);
        TypedFactoryFinder.validateKey("tcp");
        TypedFactoryFinder.validateKey("default");
        TypedFactoryFinder.validateKey("jms-object-xml");

        for (String key : new String[] {"../tcp", "..\\tcp", "a/b", "/tcp"}) {
            try {
                TypedFactoryFinder.validateKey(key);
                fail("should have rejected " + key);
            } catch (InstantiationException e) {
                assertEquals("Provided key may not contain path separators", e.getMessage());
            }
        }
        try {
            TypedFactoryFinder.validateKey("..");
            fail("should have rejected ..");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }

        assertTrue(TypedFactoryFinder.containsParentSegment(TRANSPORT_FACTORY_PATH + "../tcp"));
        assertTrue(TypedFactoryFinder.containsParentSegment(TRANSPORT_FACTORY_PATH + "..\\tcp"));
        assertTrue(TypedFactoryFinder.containsParentSegment(TRANSPORT_FACTORY_PATH + ".."));
        assertFalse(TypedFactoryFinder.containsParentSegment(TRANSPORT_FACTORY_PATH + "tcp"));
        assertFalse(TypedFactoryFinder.containsParentSegment(TRANSPORT_FACTORY_PATH + "..tcp"));
        assertFalse(TypedFactoryFinder.containsParentSegment(TRANSPORT_FACTORY_PATH + "tcp.."));
    }

    // A plain FactoryFinder (used for transports, wire formats, STOMP frame translators,
    // web console views, ...) is guarded by the PathValidatingObjectFactory
    @Test
    public void testPathValidatingObjectFactory() throws Exception {
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new StandaloneObjectFactory());
        try {
            EscapedFactory.INSTANCES.set(0);
            NotAFactory.INSTANCES.set(0);
            final FactoryFinder finder = new FactoryFinder(WIREFORMAT_FACTORY_PATH);

            // without the guard the default object factory loads a class from outside of the directory
            assertTrue(finder.newInstance("../test-escape") instanceof EscapedFactory);
            assertEquals(1, EscapedFactory.INSTANCES.get());

            TypedFactoryFinder.installPathValidatingObjectFactory();
            final ObjectFactory guard = FactoryFinder.getObjectFactory();
            assertTrue(guard instanceof PathValidatingObjectFactory);
            // installing again does not wrap the guard again
            TypedFactoryFinder.installPathValidatingObjectFactory();
            assertSame(guard, FactoryFinder.getObjectFactory());

            for (String key : new String[] {"../test-escape", "..\\test-escape", "..", "default/../../test-escape"}) {
                try {
                    finder.newInstance(key);
                    fail("should have failed instantiation of " + key);
                } catch (InstantiationException e) {
                    assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
                }
            }
            assertEquals(1, EscapedFactory.INSTANCES.get());

            // valid keys still work
            assertTrue(finder.newInstance("default") instanceof OpenWireFormatFactory);
            assertTrue(new FactoryFinder(TRANSPORT_FACTORY_PATH).newInstance("tcp") instanceof TcpTransportFactory);

            // the TypedFactoryFinder still validates the type before the class is instantiated
            TypedFactoryFinder<BrokerFactoryHandler> typedFinder = new TypedFactoryFinder<>(BROKER_FACTORY_PATH,
                    BrokerFactoryHandler.class);
            try {
                typedFinder.newInstance("test-invalid");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertTrue(e.getMessage().contains(NotAFactory.class.getName() + " is not assignable to interface "
                        + BrokerFactoryHandler.class.getName()));
            }
            assertEquals(0, NotAFactory.INSTANCES.get());
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    // A custom ObjectFactory (like the OSGi one) is not replaced by the guard
    @Test
    public void testPathValidatingObjectFactoryKeepsCustomObjectFactory() throws Exception {
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        final ObjectFactory custom = new ObjectFactory() {
            @Override
            public Object create(String path) {
                return null;
            }
        };
        FactoryFinder.setObjectFactory(custom);
        try {
            TypedFactoryFinder.installPathValidatingObjectFactory();
            assertSame(custom, FactoryFinder.getObjectFactory());
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    // Initializing the broker guards the default ObjectFactory
    @Test
    public void testBrokerServiceInstallsPathValidatingObjectFactory() throws Exception {
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        try {
            Class.forName(BrokerService.class.getName(), true, TypedFactoryFinderTest.class.getClassLoader());
            assertTrue(FactoryFinder.getObjectFactory() instanceof PathValidatingObjectFactory);
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }
}
