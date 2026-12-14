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
package org.apache.activemq.transport.nio;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.net.Socket;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportFactorySupport;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.auto.nio.AutoNIOSSLTransportServer;
import org.apache.activemq.transport.auto.nio.AutoNioSslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.After;
import org.junit.Test;

/**
 * Verifies every broker side NIO SSL transport connector (nio+ssl transport
 * connectors, proxy connectors and the OpenWire connections detected by
 * auto+nio+ssl) accepts connections with a {@link BrokerNIOSSLTransport},
 * which processes the TLS handshake updates (TLSv1.3 KeyUpdate and TLSv1.2
 * renegotiation) requested by clients.
 */
public class BrokerNIOSSLTransportFactoryTest {

    private final List<TransportServer> servers = new ArrayList<TransportServer>();
    private final List<Socket> sockets = new ArrayList<Socket>();

    @After
    public void tearDown() throws Exception {
        for (TransportServer server : servers) {
            try {
                server.stop();
            } catch (Exception ignore) {
            }
        }
        for (Socket socket : sockets) {
            try {
                socket.close();
            } catch (Exception ignore) {
            }
        }
    }

    @Test
    public void testForBrokerReplacesDefaultNioSslFactory() throws Exception {
        assertTrue(BrokerNIOSSLTransportFactory.forBroker(new NIOSSLTransportFactory()) instanceof BrokerNIOSSLTransportFactory);

        // the factory registered for the nio+ssl scheme is the unpatched client one
        TransportFactory registered = TransportFactory.findTransportFactory(new URI("nio+ssl://localhost:0"));
        assertSame(NIOSSLTransportFactory.class, registered.getClass());
        assertTrue(BrokerNIOSSLTransportFactory.forBroker(registered) instanceof BrokerNIOSSLTransportFactory);
    }

    @Test
    public void testForBrokerKeepsOtherFactories() throws Exception {
        assertNull(BrokerNIOSSLTransportFactory.forBroker(null));

        TransportFactory tcp = new TcpTransportFactory();
        assertSame(tcp, BrokerNIOSSLTransportFactory.forBroker(tcp));

        TransportFactory nio = new NIOTransportFactory();
        assertSame(nio, BrokerNIOSSLTransportFactory.forBroker(nio));

        TransportFactory auto = new AutoNioSslTransportFactory();
        assertSame(auto, BrokerNIOSSLTransportFactory.forBroker(auto));

        TransportFactory brokerFactory = new BrokerNIOSSLTransportFactory();
        assertSame(brokerFactory, BrokerNIOSSLTransportFactory.forBroker(brokerFactory));

        // protocol specific subclasses (stomp+nio+ssl, mqtt+nio+ssl, ...) are left alone
        TransportFactory subclass = new NIOSSLTransportFactory() {
        };
        assertSame(subclass, BrokerNIOSSLTransportFactory.forBroker(subclass));
    }

    @Test
    public void testFactoryCreatesBrokerTransport() throws Exception {
        BrokerNIOSSLTransportFactory factory = new BrokerNIOSSLTransportFactory();
        assertTrue(factory.createTransport(new OpenWireFormat(), newSocket(), null, null, null) instanceof BrokerNIOSSLTransport);
    }

    @Test
    public void testNioSslConnectorAcceptsBrokerTransport() throws Exception {
        TransportServer server = bind(TransportFactorySupport.bind(new BrokerService(),
                new URI("nio+ssl://localhost:0?needClientAuth=true")));
        assertTrue(server instanceof BrokerNIOSSLTransportServer);

        BrokerNIOSSLTransportServer brokerServer = (BrokerNIOSSLTransportServer) server;
        assertTrue(brokerServer.isNeedClientAuth());
        assertFalse(brokerServer.isWantClientAuth());

        Transport accepted = brokerServer.createTransport(newSocket(), new OpenWireFormat());
        assertTrue(accepted instanceof BrokerNIOSSLTransport);
        assertTrue(((BrokerNIOSSLTransport) accepted).isNeedClientAuth());
        assertFalse(((BrokerNIOSSLTransport) accepted).isWantClientAuth());
    }

    @Test
    public void testBindWithoutBrokerAcceptsBrokerTransport() throws Exception {
        TransportServer server = bind(TransportFactorySupport.bind(null,
                new URI("nio+ssl://localhost:0?wantClientAuth=true")));
        assertTrue(server instanceof BrokerNIOSSLTransportServer);

        Transport accepted = ((BrokerNIOSSLTransportServer) server).createTransport(newSocket(), new OpenWireFormat());
        assertTrue(accepted instanceof BrokerNIOSSLTransport);
        assertTrue(((BrokerNIOSSLTransport) accepted).isWantClientAuth());
    }

    @Test
    public void testProxyConnectorAcceptsBrokerTransport() throws Exception {
        ProxyConnector proxy = new ProxyConnector();
        proxy.setName("proxy");
        proxy.setBind(new URI("nio+ssl://localhost:0"));

        TransportServer server = bind(proxy.getServer());
        assertTrue(server instanceof BrokerNIOSSLTransportServer);
        assertTrue(((BrokerNIOSSLTransportServer) server).createTransport(newSocket(), new OpenWireFormat()) instanceof BrokerNIOSSLTransport);
    }

    @Test
    public void testAutoNioSslDetectedOpenWireUsesBrokerTransport() throws Exception {
        TransportServer server = bind(TransportFactorySupport.bind(new BrokerService(),
                new URI("auto+nio+ssl://localhost:0")));
        assertTrue(server instanceof AutoNIOSSLTransportServer);

        // OpenWire detected on an auto+nio+ssl connector is handed to the nio+ssl transport factory
        TransportFactory detected = ((AutoNIOSSLTransportServer) server).findTransportFactory("", null);
        assertTrue(detected instanceof BrokerNIOSSLTransportFactory);
        assertTrue(((TcpTransportFactory) detected).createTransport(new OpenWireFormat(), newSocket(), null, null, null) instanceof BrokerNIOSSLTransport);
    }

    @Test
    public void testAutoNioSslInitTransportHandlesHandshakeUpdates() throws Exception {
        // the transport reading the initial bytes used to detect the protocol
        assertTrue(new AutoInitNioSSLTransport(new OpenWireFormat(), newSocket()) instanceof BrokerNIOSSLTransport);
    }

    private TransportServer bind(TransportServer server) {
        servers.add(server);
        return server;
    }

    private Socket newSocket() {
        Socket socket = new Socket();
        sockets.add(socket);
        return socket;
    }
}
