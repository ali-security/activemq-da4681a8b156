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

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * A {@link FactoryFinder} that only creates objects of a required type and that
 * does not allow the provided key to escape the configured directory.
 *
 * @param <T> the type every created object must implement or extend
 *
 * @see <a href="https://activemq.apache.org/security-advisories.data/CVE-2026-33227-announcement.txt">CVE-2026-33227</a>
 */
public class TypedFactoryFinder<T> extends FactoryFinder {

    /**
     * An {@link ObjectFactory} that is given the required type of the objects it
     * creates so it can validate the loaded class before it is instantiated.
     */
    public interface TypedObjectFactory extends ObjectFactory {
        /**
         * This method loads objects by searching for classes in the given path.
         * Any loaded class must implement or extend the requiredType.
         *
         * @param path the full service path
         * @param requiredType the requiredType any objects must implement
         * @return a newly created instance
         */
        <T> T create(String path, Class<T> requiredType)
                throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException;
    }

    /**
     * Wraps the default {@link ObjectFactory} so the lookups made with a plain
     * {@link FactoryFinder} (transport, wire format and discovery agent factories,
     * STOMP frame translators, web console views, ...) can not use ".." segments
     * in the provided key to escape the FactoryFinder configured directory.
     */
    static final class PathValidatingObjectFactory implements ObjectFactory {
        private final ObjectFactory delegate;

        PathValidatingObjectFactory(ObjectFactory delegate) {
            this.delegate = Objects.requireNonNull(delegate);
        }

        @Override
        public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
            // The path is the FactoryFinder configured directory plus the provided key, do not
            // allow relative ".." segments to escape that directory
            if (containsParentSegment(path)) {
                throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
            }
            return delegate.create(path);
        }

        ObjectFactory getDelegate() {
            return delegate;
        }
    }

    private final String path;
    private final Class<T> requiredType;
    private final ConcurrentMap<String, Class<?>> classMap = new ConcurrentHashMap<String, Class<?>>();

    /**
     *
     * @param path The path to search for impls
     * @param requiredType Required interface type that any impl must implement
     */
    public TypedFactoryFinder(String path, Class<T> requiredType) {
        super(Objects.requireNonNull(path));
        this.path = path;
        this.requiredType = Objects.requireNonNull(requiredType);
    }

    /**
     * Creates a new instance of the given key
     *
     * @param key is the key to add to the path to find a text file containing
     *                the factory name
     * @return a newly created instance
     */
    @Override
    public T newInstance(String key) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        final String resolvedPath = resolvePath(key);
        ObjectFactory objectFactory = getObjectFactory();
        if (objectFactory instanceof PathValidatingObjectFactory) {
            // The resolved path is already validated, use the wrapped object factory
            // so the type is still validated before the class is ever instantiated
            objectFactory = ((PathValidatingObjectFactory) objectFactory).getDelegate();
        }
        final Object instance;
        if (objectFactory != null && objectFactory.getClass() == StandaloneObjectFactory.class) {
            Class<?> clazz = classMap.get(resolvedPath);
            if (clazz == null) {
                clazz = StandaloneObjectFactory.loadClass(StandaloneObjectFactory.loadProperties(resolvedPath));
                // no reason to cache if invalid so validate before caching
                // and before the class is ever instantiated
                validateClass(clazz, requiredType);
                classMap.put(resolvedPath, clazz);
            }
            instance = clazz.newInstance();
        } else if (objectFactory instanceof TypedObjectFactory) {
            // The object factory validates the class before it is instantiated
            instance = ((TypedObjectFactory) objectFactory).create(resolvedPath, requiredType);
        } else {
            // Any other custom ObjectFactory only resolves the path so the
            // type can only be validated on the created object
            instance = objectFactory.create(resolvedPath);
            if (instance != null) {
                validateClass(instance.getClass(), requiredType);
            }
        }
        return requiredType.cast(instance);
    }

    Class<T> getRequiredType() {
        return requiredType;
    }

    String resolvePath(final String key) throws InstantiationException {
        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath = Paths.get(path).resolve(key).normalize();

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }

        // replace any backslashes with forward slashes (may happen in some Windows versions)
        return resolvedPath.toString().replace("\\", "/");
    }

    private static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }

    /**
     * Validates a key that is handed to a {@link FactoryFinder} so it can not be
     * used to escape the FactoryFinder configured directory.
     *
     * @param key the key to validate, null is ignored
     * @throws InstantiationException if the key contains path separators or is ".."
     */
    public static void validateKey(String key) throws InstantiationException {
        if (key == null) {
            return;
        }
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }
        if ("..".equals(key)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }
    }

    /**
     * @param path the path to check
     * @return true if any segment of the path, separated by forward or backslash, is ".."
     */
    public static boolean containsParentSegment(String path) {
        // Check segments separated by forward and backslash
        for (String segment : path.split("[/\\\\]")) {
            if ("..".equals(segment)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Installs a {@link PathValidatingObjectFactory} in front of the default
     * {@link ObjectFactory} so every {@link FactoryFinder} lookup in this JVM rejects
     * keys that escape the FactoryFinder configured directory. A custom ObjectFactory
     * (like the OSGi one that validates the path itself) is left untouched.
     */
    public static synchronized void installPathValidatingObjectFactory() {
        final ObjectFactory current = getObjectFactory();
        if (current != null && current.getClass() == StandaloneObjectFactory.class) {
            setObjectFactory(new PathValidatingObjectFactory(current));
        }
    }

    public static void validateClass(Class<?> clazz, Class<?> requiredType) throws InstantiationException {
        // Validate the loaded class is a subclass of the right type
        if (!requiredType.isAssignableFrom(clazz)) {
            throw new InstantiationException("Class " + clazz + " is not assignable to " + requiredType);
        }
    }
}
