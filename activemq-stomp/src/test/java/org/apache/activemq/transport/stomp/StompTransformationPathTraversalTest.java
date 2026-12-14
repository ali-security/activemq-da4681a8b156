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
package org.apache.activemq.transport.stomp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.MessageProducer;
import javax.jms.Session;

import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.junit.Test;

/**
 * Verifies the transformation header of a STOMP consumer can not be used to load a
 * frame translator from outside of the frametranslator META-INF/services directory.
 */
public class StompTransformationPathTraversalTest extends StompTestSupport {

    // META-INF/services/org/apache/activemq/test-stomp-escape is outside of the
    // frametranslator directory and maps to the EscapedTranslator
    private static final String ESCAPING_TRANSFORMATION = "../../test-stomp-escape";
    private static final String ESCAPED_HEADER = "escaped-translator";

    private Connection connection;
    private Session session;

    @Override
    public void setUp() throws Exception {
        EscapedTranslator.INSTANCES.set(0);
        super.setUp();
        stompConnect();

        connection = cf.createConnection("system", "manager");
        session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        connection.start();
    }

    @Override
    public void tearDown() throws Exception {
        try {
            if (connection != null) {
                connection.close();
            }
        } finally {
            super.tearDown();
        }
    }

    @Test(timeout = 60000)
    public void testTransformationPathTraversal() throws Exception {
        String frame = subscribeAndReceive(ESCAPING_TRANSFORMATION);

        // the message is converted by the default translator
        assertTrue(frame.startsWith("MESSAGE"));
        assertTrue(frame.contains("Hello World"));
        assertFalse(frame.contains(ESCAPED_HEADER));
        // the translator outside of the frametranslator directory is never created
        assertEquals(0, EscapedTranslator.INSTANCES.get());
    }

    // Without any validation of the path the escaping transformation does reach the
    // translator outside of the frametranslator directory, so the test above really
    // exercises the path traversal
    @Test(timeout = 60000)
    public void testTransformationPathTraversalWithoutValidation() throws Exception {
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new UnvalidatedObjectFactory());
        try {
            String frame = subscribeAndReceive(ESCAPING_TRANSFORMATION);

            assertTrue(frame.startsWith("MESSAGE"));
            assertTrue(frame.contains(ESCAPED_HEADER));
            assertTrue(EscapedTranslator.INSTANCES.get() > 0);
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    private String subscribeAndReceive(String transformation) throws Exception {
        MessageProducer producer = session.createProducer(new ActiveMQQueue("USERS." + getQueueName()));
        producer.send(session.createTextMessage("Hello World"));

        String frame = "CONNECT\n" + "login:system\n" + "passcode:manager\n\n" + Stomp.NULL;
        stompConnection.sendFrame(frame);

        frame = stompConnection.receiveFrame();
        assertTrue(frame.startsWith("CONNECTED"));

        frame = "SUBSCRIBE\n" + "destination:/queue/USERS." + getQueueName() + "\n" + "ack:auto" + "\n"
                + "transformation:" + transformation + "\n\n" + Stomp.NULL;
        stompConnection.sendFrame(frame);

        return stompConnection.receiveFrame();
    }

    /**
     * Loads the class named in the resource at the given path, like the default
     * object factory, but without any validation of the path.
     */
    private static class UnvalidatedObjectFactory implements ObjectFactory {
        @Override
        public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
            ClassLoader loader = StompTransformationPathTraversalTest.class.getClassLoader();
            InputStream in = loader.getResourceAsStream(path);
            if (in == null) {
                throw new IOException("Could not find factory class for resource: " + path);
            }
            Properties properties = new Properties();
            try {
                properties.load(in);
            } finally {
                in.close();
            }
            return loader.loadClass(properties.getProperty("class")).newInstance();
        }
    }

    /**
     * A translator that marks every frame it converts.
     */
    public static class EscapedTranslator extends LegacyFrameTranslator {
        public static final AtomicInteger INSTANCES = new AtomicInteger();

        public EscapedTranslator() {
            INSTANCES.incrementAndGet();
        }

        @Override
        public StompFrame convertMessage(ProtocolConverter converter, ActiveMQMessage message) throws IOException, JMSException {
            StompFrame frame = super.convertMessage(converter, message);
            frame.getHeaders().put(ESCAPED_HEADER, "true");
            return frame;
        }
    }
}
