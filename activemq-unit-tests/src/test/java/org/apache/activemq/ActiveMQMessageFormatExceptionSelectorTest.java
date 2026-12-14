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
package org.apache.activemq;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Queue;
import javax.jms.QueueBrowser;
import javax.jms.Session;
import javax.jms.Topic;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.net.URI;
import java.util.Enumeration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.DeflaterOutputStream;
import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerFilter;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerPluginSupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.MessageReference;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.store.kahadb.KahaDBStore;
import org.apache.activemq.store.kahadb.disk.journal.Journal;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.ByteSequenceData;
import org.apache.activemq.util.MarshallingSupport;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Corrupt messages, with marshalled properties or a body that declare sizes larger than the
 * data they contain, are rejected by the broker when they are sent so they never reach a
 * destination, a selector or a consumer, while the good messages keep flowing.
 */
public class ActiveMQMessageFormatExceptionSelectorTest {

    private static final String REMAINING_ERROR = "Read is greater than remaining available data in the stream";

    @Rule
    public TemporaryFolder dataFileDir = new TemporaryFolder(new File("target"));

    private URI clientUri;
    private BrokerService brokerService;
    private final AtomicInteger dlqCount = new AtomicInteger();

    @Before
    public void setUp() throws Exception {
        dlqCount.set(0);
        startBroker();
    }

    @After
    public void tearDown() throws Exception {
        stopBroker();
    }

    // Test that queue browsers only see the good messages as the corrupt
    // ones are rejected on send
    @Test(timeout = 30000)
    public void testUnmarshalQueueBrowseSubscription() throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                clientUri).createConnection();
        try {
            connection.setClientID("client");
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Queue dest = session.createQueue("test.queue");
            MessageProducer producer = session.createProducer(dest);
            QueueBrowser browser =  session.createBrowser(dest, "stringProperty = 'a'");

            // Mix good and bad messages to ensure the good ones are still received
            assertEquals(20, sendMessages(session, producer, 100, 5));

            Enumeration enumeration = browser.getEnumeration();
            int i = 0;
            while (enumeration.hasMoreElements()) {
                // skip expected bad message
                if (i % 5 == 0) {
                    i++;
                }
                javax.jms.Message message = (Message) enumeration.nextElement();
                assertNotNull(message);
                assertEquals(i, message.getIntProperty("count"));
                i++;
            }
            assertEquals(100, i);

            Destination destination = brokerService.getDestination((ActiveMQDestination) dest);
            // browsers should NOT remove/move messages and the corrupt ones never got there
            assertEquals(80, destination.getDestinationStatistics().getMessages().getCount());
            assertTrue(destination.getMemoryUsage().getUsage() > 0);
            assertEquals(0, dlqCount.get());
            assertEquals(80, destination.getMessageStore().getMessageCount());
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 30000)
    public void testUnmarshalQueueSubscription() throws Exception {
        testUnmarshalFail("test.queue", true, false);
        // The corrupt messages are rejected before they are accepted onto the
        // queue so there is nothing to send to the DLQ
        assertEquals(0, dlqCount.get());
    }

    @Test(timeout = 30000)
    public void testUnmarshalTopicSubscription() throws Exception {
        testUnmarshalFail("test.topic", false, false);
        assertEquals(0, dlqCount.get());
    }

    @Test(timeout = 30000)
    public void testUnmarshalDurableSubscription() throws Exception {
        testUnmarshalFail("test.topic", false, true);
        assertEquals(0, dlqCount.get());
    }

    // Test mixing subs with and without selectors
    @Test(timeout = 30000)
    public void testMultipleTopicSubs() throws Exception {
        testMultipleSubs(false);
    }

    @Test(timeout = 30000)
    public void testMultipleDurableSubs() throws Exception {
        testMultipleSubs(true);
    }

    private void testMultipleSubs(boolean durable) throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                clientUri).createConnection();
        try {
            connection.setClientID("client");
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            ActiveMQTopic dest =  (ActiveMQTopic) session.createTopic("topic");
            MessageProducer producer = session.createProducer(dest);
            MessageConsumer selectorConsumer = durable ?
                    session.createDurableSubscriber((Topic) dest, "sub", "stringProperty = 'a'", false) :
                    session.createConsumer(dest, "stringProperty = 'a'");
            MessageConsumer consumer = durable ?
                    session.createDurableSubscriber((Topic) dest, "sub2") : session.createConsumer(dest);

            // All bad messages, none of them should get onto the topic
            for (int i = 0; i < 10; i++) {
                ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("test-message");
                message.setIntProperty("count", i);
                message.setStringProperty("stringProperty", "a");
                message.beforeMarshall(null);
                // corrupt
                ByteSequenceData.writeIntBig(message.getMarshalledProperties(), 1024 * 1024);
                assertSendRejected(producer, message);
            }

            // corrupt messages are not delivered to subs with or without a selector
            assertNull(consumer.receive(100));
            assertNull(selectorConsumer.receive(100));

            // the subs still work
            ActiveMQTextMessage good = (ActiveMQTextMessage) session.createTextMessage("test-message");
            good.setStringProperty("stringProperty", "a");
            producer.send(good);
            assertNotNull(consumer.receive(1000));
            assertNotNull(selectorConsumer.receive(1000));

            // messages should be gone
            Destination destination = brokerService.getDestination(dest);
            assertTrue(Wait.waitFor(() -> destination.getDestinationStatistics().getMessages().getCount() == 0,
                    500, 10));
            assertTrue(Wait.waitFor(
                    () -> destination.getMemoryUsage().getUsage() == 0, 1000, 100));
            assertEquals(0, dlqCount.get());
        } finally {
            connection.close();
        }
    }

    private void testUnmarshalFail(String destName, boolean queue, boolean durable) throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                clientUri).createConnection();
        try {
            connection.setClientID("client");
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            ActiveMQDestination dest = queue ? (ActiveMQDestination) session.createQueue(destName) :
                    (ActiveMQDestination) session.createTopic(destName);
            MessageProducer producer = session.createProducer(dest);
            MessageConsumer consumer = durable ?
                    session.createDurableSubscriber((Topic) dest, "sub", "stringProperty = 'a'", false) :
                    session.createConsumer(dest, "stringProperty = 'a'");

            // Mix good and bad messages to ensure the good ones are still received
            assertEquals(20, sendMessages(session, producer, 100, 5));

            for (int i = 0; i < 100; i++) {
                // skip expected bad message
                if (i % 5 == 0) {
                    i++;
                }
                javax.jms.Message message = consumer.receive(1000);
                assertNotNull(message);
                assertEquals(i, message.getIntProperty("count"));
            }
            assertNull(consumer.receive(100));

            Destination destination = brokerService.getDestination(dest);
            assertTrue(Wait.waitFor(() -> destination.getDestinationStatistics().getMessages().getCount() == 0,
                    500, 10));
            assertTrue(Wait.waitFor(
                    () -> destination.getMemoryUsage().getUsage() == 0, 1000, 100));
            assertEquals(0, destination.getMessageStore().getMessageCount());
        } finally {
            connection.close();
        }
    }

    // test that the corrupt messages are never persisted so on restart and load when
    // consumers come online only the good messages are there
    @Test
    public void testRestart() throws Exception {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(clientUri);
        ActiveMQConnection connection = (ActiveMQConnection) factory.createConnection();
        connection.setClientID("client");
        connection.start();
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("Test'") ;
        MessageProducer producer = session.createProducer(dest);

        // send 10 good and 10 bad
        assertEquals(10, sendMessages(session, producer, 20, 2));
        connection.close();
        // Only the 10 good messages should be persisted as no consumers yet
        Destination destination = brokerService.getDestination(dest);
        assertEquals(10, destination.getMessageStore().getMessageCount());
        // stop and restart broker to verify it loads all the messages
        brokerService.stop();
        brokerService.waitUntilStopped();
        startBroker();

        // bring the consumer online
        factory = new ActiveMQConnectionFactory(clientUri);
        connection = (ActiveMQConnection) factory.createConnection();
        connection.setClientID("client");
        connection.start();
        session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = session.createConsumer(dest, "stringProperty = 'a'");

        // we should get 10
        for (int i = 0; i < 10; i++) {
            javax.jms.Message message = consumer.receive(1000);
            assertNotNull(message);
        }
        // should only get 10
        assertNull(consumer.receive(100));
        Destination regionDest = brokerService.getDestination(dest);
        // makes sure messages are gone
        assertTrue(Wait.waitFor(() -> regionDest.getDestinationStatistics().getMessages().getCount() == 0,
                500, 10));
        assertTrue(Wait.waitFor(
                () -> regionDest.getMemoryUsage().getUsage() == 0, 1000, 100));
        assertEquals(0, regionDest.getMessageStore().getMessageCount());
        assertEquals(0, dlqCount.get());
        connection.close();
    }

    // Xpath selector will trigger the body to unmarshal, make sure a corrupt
    // body is rejected before it gets there
    @Test
    public void testXpath() throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                clientUri).createConnection();
        try {
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.queue");
            MessageProducer producer = session.createProducer(dest);
            MessageConsumer consumer = session.createConsumer(dest, "XPATH '//books//book[@lang=''en'']'");

            String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><books><book lang=\"en\">ABC</book></books>";
            ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage(xml);
            message.storeContentAndClear();
            ByteSequenceData.writeIntBig(message.getContent(), 1024 * 1024);
            assertSendRejected(producer, message);

            assertNull(consumer.receive(100));

            // a good message still matches
            producer.send(session.createTextMessage(xml));
            javax.jms.TextMessage received = (javax.jms.TextMessage) consumer.receive(1000);
            assertNotNull(received);
            assertEquals(xml, received.getText());

            Destination destination = brokerService.getDestination(dest);
            assertTrue(Wait.waitFor(() -> destination.getDestinationStatistics().getMessages().getCount() == 0,
                    500, 10));
            assertTrue(Wait.waitFor(
                    () -> destination.getMemoryUsage().getUsage() == 0, 1000, 100));
            assertEquals(0, destination.getMessageStore().getMessageCount());
        } finally {
            connection.close();
        }
    }

    // Messages crafted to make the broker allocate huge buffers when it unmarshals
    // them for selector evaluation are rejected before anything is allocated
    @Test(timeout = 30000)
    public void testExcessiveAllocationRejected() throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                clientUri).createConnection();
        try {
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.allocation");
            MessageProducer producer = session.createProducer(dest);
            MessageConsumer consumer = session.createConsumer(dest, "stringProperty = 'a'");

            // properties declaring Integer.MAX_VALUE entries
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeInt(Integer.MAX_VALUE);
            out.writeUTF("stringProperty");
            out.writeByte(MarshallingSupport.STRING_TYPE);
            out.writeUTF("a");
            ActiveMQTextMessage hugeMap = (ActiveMQTextMessage) session.createTextMessage("test-message");
            hugeMap.setMarshalledProperties(new ByteSequence(bytes.toByteArray()));
            assertSendRejected(producer, hugeMap);

            // properties holding a byte array of Integer.MAX_VALUE bytes
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(1);
            out.writeUTF("stringProperty");
            out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
            out.writeInt(Integer.MAX_VALUE);
            ActiveMQTextMessage hugeBytes = (ActiveMQTextMessage) session.createTextMessage("test-message");
            hugeBytes.setMarshalledProperties(new ByteSequence(bytes.toByteArray()));
            assertSendRejected(producer, hugeBytes);

            // properties nested deep enough to exhaust the stack
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(1);
            out.writeUTF("stringProperty");
            for (int i = 0; i < 100000; i++) {
                out.writeByte(MarshallingSupport.LIST_TYPE);
                out.writeInt(1);
            }
            out.writeByte(MarshallingSupport.NULL);
            ActiveMQTextMessage deep = (ActiveMQTextMessage) session.createTextMessage("test-message");
            deep.setMarshalledProperties(new ByteSequence(bytes.toByteArray()));
            assertSendRejected(producer, deep);

            // map body declaring Integer.MAX_VALUE entries
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(Integer.MAX_VALUE);
            out.writeUTF("a");
            out.writeByte(MarshallingSupport.NULL);
            ActiveMQMapMessage hugeMapBody = (ActiveMQMapMessage) session.createMapMessage();
            hugeMapBody.setStringProperty("stringProperty", "a");
            hugeMapBody.setContent(new ByteSequence(bytes.toByteArray()));
            assertSendRejected(producer, hugeMapBody);

            // stream body holding a byte array of Integer.MAX_VALUE bytes
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
            out.writeInt(Integer.MAX_VALUE);
            ActiveMQStreamMessage hugeStreamBody = (ActiveMQStreamMessage) session.createStreamMessage();
            hugeStreamBody.setStringProperty("stringProperty", "a");
            hugeStreamBody.setContent(new ByteSequence(bytes.toByteArray()));
            assertSendRejected(producer, hugeStreamBody);

            assertNull(consumer.receive(100));

            // the connection and broker are still fine
            ActiveMQTextMessage good = (ActiveMQTextMessage) session.createTextMessage("test-message");
            good.setStringProperty("stringProperty", "a");
            producer.send(good);
            assertNotNull(consumer.receive(1000));

            Destination destination = brokerService.getDestination(dest);
            assertTrue(Wait.waitFor(() -> destination.getDestinationStatistics().getMessages().getCount() == 0,
                    500, 10));
            assertEquals(0, destination.getMessageStore().getMessageCount());
            assertEquals(0, dlqCount.get());
        } finally {
            connection.close();
        }
    }

    // A compressed body is unmarshalled from its inflated data, messages crafted to make the
    // broker allocate huge buffers once the body is inflated are rejected the same way
    @Test(timeout = 30000)
    public void testCompressedExcessiveAllocationRejected() throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                clientUri).createConnection();
        try {
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            ActiveMQDestination dest = (ActiveMQDestination) session.createQueue("test.compressed");
            MessageProducer producer = session.createProducer(dest);
            MessageConsumer consumer = session.createConsumer(dest, "stringProperty = 'a'");

            // compressed map body declaring Integer.MAX_VALUE entries
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeInt(Integer.MAX_VALUE);
            out.writeUTF("a");
            out.writeByte(MarshallingSupport.NULL);
            ActiveMQMapMessage hugeMapBody = (ActiveMQMapMessage) session.createMapMessage();
            hugeMapBody.setStringProperty("stringProperty", "a");
            hugeMapBody.setContent(new ByteSequence(deflate(bytes.toByteArray())));
            hugeMapBody.setCompressed(true);
            assertSendRejected(producer, hugeMapBody);

            // compressed text body declaring Integer.MAX_VALUE bytes
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(Integer.MAX_VALUE);
            out.writeBytes("<books/>");
            ActiveMQTextMessage hugeTextBody = (ActiveMQTextMessage) session.createTextMessage();
            hugeTextBody.setStringProperty("stringProperty", "a");
            hugeTextBody.setContent(new ByteSequence(deflate(bytes.toByteArray())));
            hugeTextBody.setCompressed(true);
            assertSendRejected(producer, hugeTextBody);

            // compressed stream body holding a byte array of Integer.MAX_VALUE bytes
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeByte(MarshallingSupport.BYTE_ARRAY_TYPE);
            out.writeInt(Integer.MAX_VALUE);
            ActiveMQStreamMessage hugeStreamBody = (ActiveMQStreamMessage) session.createStreamMessage();
            hugeStreamBody.setStringProperty("stringProperty", "a");
            hugeStreamBody.setContent(new ByteSequence(deflate(bytes.toByteArray())));
            hugeStreamBody.setCompressed(true);
            assertSendRejected(producer, hugeStreamBody);

            // compressed bytes body declaring more bytes than it inflates to
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(1024 * 1024);
            out.write(deflate("bytes".getBytes()));
            ActiveMQBytesMessage hugeBytesBody = (ActiveMQBytesMessage) session.createBytesMessage();
            hugeBytesBody.setStringProperty("stringProperty", "a");
            // store the (empty) body written so far so sending keeps the crafted content
            hugeBytesBody.reset();
            hugeBytesBody.setContent(new ByteSequence(bytes.toByteArray()));
            hugeBytesBody.setCompressed(true);
            assertSendRejected(producer, hugeBytesBody);

            // compressed bytes body declaring Integer.MAX_VALUE bytes
            bytes = new ByteArrayOutputStream();
            out = new DataOutputStream(bytes);
            out.writeInt(Integer.MAX_VALUE);
            out.write(deflate("bytes".getBytes()));
            ActiveMQBytesMessage maxBytesBody = (ActiveMQBytesMessage) session.createBytesMessage();
            maxBytesBody.setStringProperty("stringProperty", "a");
            maxBytesBody.reset();
            maxBytesBody.setContent(new ByteSequence(bytes.toByteArray()));
            maxBytesBody.setCompressed(true);
            assertSendRejected(producer, maxBytesBody, "Inflated message body is larger than the allowed size");

            // body flagged as compressed that is not valid compressed data
            ActiveMQMapMessage corrupt = (ActiveMQMapMessage) session.createMapMessage();
            corrupt.setStringProperty("stringProperty", "a");
            corrupt.setContent(new ByteSequence("not compressed data".getBytes()));
            corrupt.setCompressed(true);
            assertSendRejected(producer, corrupt, null);

            assertNull(consumer.receive(100));

            // good compressed messages still flow
            connection.setUseCompression(true);
            ActiveMQTextMessage goodText = (ActiveMQTextMessage) session.createTextMessage("compressed-message");
            goodText.setStringProperty("stringProperty", "a");
            producer.send(goodText);
            ActiveMQMapMessage goodMap = (ActiveMQMapMessage) session.createMapMessage();
            goodMap.setString("key", "value");
            goodMap.setStringProperty("stringProperty", "a");
            producer.send(goodMap);
            ActiveMQBytesMessage goodBytes = (ActiveMQBytesMessage) session.createBytesMessage();
            goodBytes.writeBytes("bytes".getBytes());
            goodBytes.setStringProperty("stringProperty", "a");
            producer.send(goodBytes);

            ActiveMQTextMessage receivedText = (ActiveMQTextMessage) consumer.receive(1000);
            assertNotNull(receivedText);
            assertTrue(receivedText.isCompressed());
            assertEquals("compressed-message", receivedText.getText());
            ActiveMQMapMessage receivedMap = (ActiveMQMapMessage) consumer.receive(1000);
            assertNotNull(receivedMap);
            assertTrue(receivedMap.isCompressed());
            assertEquals("value", receivedMap.getString("key"));
            ActiveMQBytesMessage receivedBytes = (ActiveMQBytesMessage) consumer.receive(1000);
            assertNotNull(receivedBytes);
            assertTrue(receivedBytes.isCompressed());
            byte[] body = new byte[(int) receivedBytes.getBodyLength()];
            receivedBytes.readBytes(body);
            assertEquals("bytes", new String(body));
            assertNull(consumer.receive(100));

            Destination destination = brokerService.getDestination(dest);
            assertTrue(Wait.waitFor(() -> destination.getDestinationStatistics().getMessages().getCount() == 0,
                    500, 10));
            assertEquals(0, destination.getMessageStore().getMessageCount());
            assertEquals(0, dlqCount.get());
        } finally {
            connection.close();
        }
    }

    private static byte[] deflate(byte[] data) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DeflaterOutputStream out = new DeflaterOutputStream(bytes);
        out.write(data);
        out.close();
        return bytes.toByteArray();
    }

    // Sends count messages, every badInterval one with corrupt properties, and returns
    // the number of messages the broker rejected
    private int sendMessages(Session session, MessageProducer producer, int count, int badInterval) throws Exception {
        int rejected = 0;
        for (int i = 0; i < count; i++) {
            ActiveMQTextMessage message = (ActiveMQTextMessage) session.createTextMessage("test-message");
            message.setIntProperty("count", i);
            message.setStringProperty("stringProperty", "a");

            if (i % badInterval == 0) {
                message.beforeMarshall(null);
                ByteSequenceData.writeIntBig(message.getMarshalledProperties(), 1024 * 1024);
                assertSendRejected(producer, message);
                rejected++;
            } else {
                producer.send(message);
            }
        }
        return rejected;
    }

    private static void assertSendRejected(MessageProducer producer, Message message) {
        try {
            producer.send(message);
            fail("Corrupt message should have been rejected");
        } catch (JMSException e) {
            assertTrue(e.getMessage(), e.getMessage() != null &&
                    (e.getMessage().contains(REMAINING_ERROR) || e.getMessage().contains("Max unmarshaling depth")));
        }
    }

    private static void assertSendRejected(MessageProducer producer, Message message, String expectedError) {
        try {
            producer.send(message);
            fail("Corrupt message should have been rejected");
        } catch (JMSException e) {
            if (expectedError != null) {
                assertTrue(e.getMessage(), e.getMessage() != null && e.getMessage().contains(expectedError));
            }
        }
    }

    protected void startBroker() throws Exception {
        brokerService = new BrokerService();
        PolicyEntry policy = new PolicyEntry();
        policy.setSendAdvisoryIfNoConsumers(true);
        PolicyMap pMap = new PolicyMap();
        pMap.setDefaultEntry(policy);
        brokerService.setDestinationPolicy(pMap);
        brokerService.setPersistent(true);
        brokerService.setDataDirectoryFile(dataFileDir.getRoot());
        KahaDBStore store = new KahaDBStore();
        store.setDirectory(dataFileDir.getRoot());
        store.setJournalDiskSyncStrategy(Journal.JournalDiskSyncStrategy.NEVER.name());
        brokerService.setPersistenceAdapter(store);
        brokerService.setUseJmx(false);
        brokerService.setPlugins(new BrokerPlugin[]{new BrokerPluginSupport() {
            @Override
            public Broker installPlugin(Broker broker) {
                return new BrokerFilter(broker) {
                    @Override
                    public boolean sendToDeadLetterQueue(ConnectionContext context,
                            MessageReference messageReference, Subscription subscription,
                            Throwable poisonCause) {
                        dlqCount.getAndIncrement();
                        return super.sendToDeadLetterQueue(context, messageReference,
                                subscription, poisonCause);
                    }
                };
            }
        }});

        TransportConnector connector = brokerService.addConnector("nio://localhost:0");
        brokerService.start();
        brokerService.waitUntilStarted();

        clientUri = connector.getPublishableConnectURI();
    }

    public void stopBroker() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
            brokerService = null;
        }
    }
}
