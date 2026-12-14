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
package org.apache.activemq.web;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import javax.servlet.http.HttpServletRequest;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.web.view.SimpleMessageRenderer;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Verifies the view parameter of the queue browse servlet can not be used to load a
 * message renderer from outside of the web view META-INF/services directory.
 */
public class QueueBrowseServletPathTraversalTest {

    // META-INF/services/org/apache/activemq/test-web-escape is outside of the
    // web view directory and maps to the EscapedRenderer
    private static final String ESCAPING_VIEW = "../../test-web-escape";

    private final HttpServletRequest request = mock(HttpServletRequest.class);
    private final QueueBrowseServlet servlet = new QueueBrowseServlet();

    @BeforeClass
    public static void loadBroker() throws Exception {
        // the web console runs in the broker JVM and the broker guards the FactoryFinder lookups
        Class.forName(BrokerService.class.getName(), true, QueueBrowseServletPathTraversalTest.class.getClassLoader());
    }

    @Before
    public void setUp() {
        EscapedRenderer.INSTANCES.set(0);
    }

    @Test
    public void testViewPathTraversal() throws Exception {
        when(request.getParameter("view")).thenReturn(ESCAPING_VIEW);
        try {
            servlet.getMessageRenderer(request);
            fail("should have rejected the view");
        } catch (NoSuchViewStyleException e) {
            assertEquals(ESCAPING_VIEW, e.getStyle());
            assertTrue(e.getCause() instanceof InstantiationException);
        }
        // the renderer outside of the view directory is never created
        assertEquals(0, EscapedRenderer.INSTANCES.get());

        // valid views still work
        when(request.getParameter("view")).thenReturn("simple");
        assertTrue(servlet.getMessageRenderer(request) instanceof SimpleMessageRenderer);
        assertEquals(0, EscapedRenderer.INSTANCES.get());
    }

    // Without any validation of the path the escaping view does reach the renderer
    // outside of the view directory, so the test above really exercises the path traversal
    @Test
    public void testViewPathTraversalWithoutValidation() throws Exception {
        final ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new UnvalidatedObjectFactory());
        try {
            when(request.getParameter("view")).thenReturn(ESCAPING_VIEW);
            assertTrue(servlet.getMessageRenderer(request) instanceof EscapedRenderer);
            assertEquals(1, EscapedRenderer.INSTANCES.get());
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    /**
     * Loads the class named in the resource at the given path, like the default
     * object factory, but without any validation of the path.
     */
    private static class UnvalidatedObjectFactory implements ObjectFactory {
        @Override
        public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
            ClassLoader loader = QueueBrowseServletPathTraversalTest.class.getClassLoader();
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
     * A renderer that counts how often it is created.
     */
    public static class EscapedRenderer extends SimpleMessageRenderer {
        public static final AtomicInteger INSTANCES = new AtomicInteger();

        public EscapedRenderer() {
            INSTANCES.incrementAndGet();
        }
    }
}
