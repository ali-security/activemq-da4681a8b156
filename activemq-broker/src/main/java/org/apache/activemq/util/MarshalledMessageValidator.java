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
package org.apache.activemq.util;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.zip.InflaterInputStream;

import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.Message;

/**
 * Validates the marshalled properties and body of a {@link Message} received by the broker
 * before anything unmarshals them.
 * <p>
 * The primitive map, list, string and byte array encodings written by {@link MarshallingSupport}
 * carry their own entry counts and byte lengths, and unmarshalling them allocates collections and
 * buffers sized from those values. A crafted message can declare counts and lengths far larger
 * than the data it actually carries, which makes whoever unmarshals it (selector evaluation,
 * protocol conversion, browsing, a consumer) allocate excessive amounts of memory, or it can nest
 * maps and lists deep enough to exhaust the stack.
 * <p>
 * This walks the encoded data without allocating anything sized from the declared values and
 * rejects the message when a declared count or length is larger than the data remaining in the
 * buffer, when maps and lists are nested more than {@link #MAX_DEPTH} levels deep, or when the
 * encoding is otherwise unreadable.
 * <p>
 * A compressed body is unmarshalled from its inflated data, so the declared counts and lengths
 * of a compressed map, text or stream body are checked against the inflated data, and the
 * declared length of a compressed bytes body against the data it inflates to. The body is
 * inflated through a fixed size buffer without keeping the inflated data, and it is rejected
 * when it is not valid compressed data or inflates to more than the maximum inflated body size,
 * {@link #DEFAULT_MAX_INFLATED_BODY_SIZE} bytes unless overridden with the
 * {@value #MAX_INFLATED_BODY_SIZE_PROPERTY} system property.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-53917">CVE-2026-53917</a>
 */
public final class MarshalledMessageValidator {

    /**
     * Maximum nesting depth of maps and lists, the top level map or stream being depth 0.
     */
    public static final int MAX_DEPTH = Byte.MAX_VALUE;

    /**
     * System property that overrides the maximum number of bytes the body of a compressed
     * message may inflate to.
     */
    public static final String MAX_INFLATED_BODY_SIZE_PROPERTY = "org.apache.activemq.MAX_INFLATED_BODY_SIZE";

    /**
     * Default maximum number of bytes the body of a compressed message may inflate to.
     */
    public static final int DEFAULT_MAX_INFLATED_BODY_SIZE = 100 * 1024 * 1024;

    private static final int MAX_INFLATED_BODY_SIZE =
            Integer.getInteger(MAX_INFLATED_BODY_SIZE_PROPERTY, DEFAULT_MAX_INFLATED_BODY_SIZE);

    private static final String REMAINING_ERROR = "Read is greater than remaining available data in the stream";

    // The smallest possible encoded map entry is an empty key (unsigned short length)
    // followed by a NULL type byte and the smallest list element is a NULL type byte.
    // A declared number of entries can never be larger than the remaining bytes allow.
    private static final int MIN_MAP_ENTRY_SIZE = 3;
    private static final int MIN_LIST_ELEMENT_SIZE = 1;

    // Size of the buffer compressed bodies are inflated through
    private static final int INFLATE_BUFFER_SIZE = 8 * 1024;

    private MarshalledMessageValidator() {
    }

    /**
     * Validates the marshalled properties and, for map, text and stream messages, the
     * marshalled body of the given message, and the declared length of a compressed
     * bytes message body.
     *
     * @param message the message to validate
     * @throws MessageFormatException if the marshalled data is malformed or declares sizes
     *         larger than the data it contains
     */
    public static void validate(Message message) throws MessageFormatException {
        validate(message, MAX_INFLATED_BODY_SIZE);
    }

    static void validate(Message message, int maxInflatedBodySize) throws MessageFormatException {
        if (message == null) {
            return;
        }

        try {
            DataInputStream properties = createInput(message.getMarshalledProperties());
            if (properties != null) {
                validatePrimitiveMap(properties, 0);
            }

            ByteSequence content = message.getContent();
            if (!hasData(content)) {
                return;
            }

            if (message instanceof ActiveMQMapMessage || message instanceof ActiveMQTextMessage
                    || message instanceof ActiveMQStreamMessage) {
                DataInputStream body = message.isCompressed() ?
                        createInflatedInput(content, maxInflatedBodySize) : createInput(content);
                if (body == null) {
                    return;
                }
                try {
                    if (message instanceof ActiveMQMapMessage) {
                        validatePrimitiveMap(body, 0);
                    } else if (message instanceof ActiveMQTextMessage) {
                        validateText(body);
                    } else {
                        validateStream(body);
                    }
                } finally {
                    // releases the inflater of a compressed body
                    body.close();
                }
            } else if (message instanceof ActiveMQBytesMessage && message.isCompressed()) {
                validateCompressedBytes(content, maxInflatedBodySize);
            }
        } catch (IOException e) {
            throw JMSExceptionSupport.createMessageFormatException(e);
        }
    }

    private static boolean hasData(ByteSequence sequence) {
        // an empty buffer does not declare any sizes so there is nothing to validate
        return sequence != null && sequence.getData() != null && sequence.getLength() > 0;
    }

    private static DataInputStream createInput(ByteSequence sequence) {
        if (!hasData(sequence)) {
            return null;
        }
        // available() of a ByteArrayInputStream is the exact number of remaining bytes
        return new DataInputStream(createRawInput(sequence));
    }

    private static InputStream createRawInput(ByteSequence sequence) {
        return new ByteArrayInputStream(sequence.getData(), sequence.getOffset(), sequence.getLength());
    }

    // A compressed map, text or stream body is the zlib compressed marshalled body. The
    // first pass counts the inflated bytes, the second one inflates the body again through
    // a stream whose available() is the number of inflated bytes remaining to be read.
    private static DataInputStream createInflatedInput(ByteSequence content, int maxInflatedBodySize) throws IOException {
        long inflatedSize = inflate(createRawInput(content), maxInflatedBodySize, -1);
        if (inflatedSize == 0) {
            // nothing was compressed so there are no sizes to validate
            return null;
        }
        InputStream inflated = new BufferedInputStream(new InflaterInputStream(createRawInput(content)), INFLATE_BUFFER_SIZE);
        return new DataInputStream(new KnownLengthInputStream(inflated, inflatedSize));
    }

    // A compressed bytes body is the big endian int length of the uncompressed body followed by
    // the zlib compressed body, reading it allocates a buffer of the declared length
    private static void validateCompressedBytes(ByteSequence content, int maxInflatedBodySize) throws IOException {
        DataInputStream in = createInput(content);
        int length = in.readInt();
        if (length < 0) {
            throw new IOException("Invalid compressed message body length: " + length);
        }
        validateInflatedSize(length, maxInflatedBodySize);
        if (length > 0 && inflate(in, maxInflatedBodySize, length) < length) {
            throw new IOException(REMAINING_ERROR);
        }
    }

    // Inflates the given zlib compressed data, without keeping the inflated data, and returns the
    // number of inflated bytes. Stops once limit bytes were inflated when limit is not negative.
    private static long inflate(InputStream compressed, int maxInflatedBodySize, long limit) throws IOException {
        InputStream in = new InflaterInputStream(compressed);
        try {
            byte[] buffer = new byte[INFLATE_BUFFER_SIZE];
            long total = 0;
            while (limit < 0 || total < limit) {
                int length = limit < 0 ? buffer.length : (int) Math.min(buffer.length, limit - total);
                int read = in.read(buffer, 0, length);
                if (read == -1) {
                    break;
                }
                total += read;
                validateInflatedSize(total, maxInflatedBodySize);
            }
            return total;
        } finally {
            in.close();
        }
    }

    private static void validateInflatedSize(long size, int maxInflatedBodySize) throws IOException {
        if (size > maxInflatedBodySize) {
            throw new IOException("Inflated message body is larger than the allowed size: " + maxInflatedBodySize);
        }
    }

    // Body of an ActiveMQTextMessage, an int length (-1 for null) followed by the UTF-8 bytes
    private static void validateText(DataInputStream in) throws IOException {
        validateRemaining(in, in.readInt());
    }

    // Body of an ActiveMQStreamMessage, a sequence of type tagged primitives up to the end of the data
    private static void validateStream(DataInputStream in) throws IOException {
        while (in.available() > 0) {
            validatePrimitive(in, 1);
        }
    }

    private static void validatePrimitiveMap(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        if (size < 0) {
            // a negative size is a null map
            return;
        }
        validateCount(in, size, MIN_MAP_ENTRY_SIZE);

        for (int i = 0; i < size; i++) {
            skip(in, validateRemaining(in, in.readUnsignedShort()));
            validatePrimitive(in, depth + 1);
        }
    }

    private static void validatePrimitiveList(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        validateCount(in, size, MIN_LIST_ELEMENT_SIZE);

        for (int i = 0; i < size; i++) {
            validatePrimitive(in, depth + 1);
        }
    }

    private static void validatePrimitive(DataInputStream in, int depth) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BOOLEAN_TYPE:
        case MarshallingSupport.BYTE_TYPE:
            skip(in, 1);
            break;
        case MarshallingSupport.CHAR_TYPE:
        case MarshallingSupport.SHORT_TYPE:
            skip(in, 2);
            break;
        case MarshallingSupport.INTEGER_TYPE:
        case MarshallingSupport.FLOAT_TYPE:
            skip(in, 4);
            break;
        case MarshallingSupport.LONG_TYPE:
        case MarshallingSupport.DOUBLE_TYPE:
            skip(in, 8);
            break;
        case MarshallingSupport.STRING_TYPE:
            skip(in, validateRemaining(in, in.readUnsignedShort()));
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
        case MarshallingSupport.BIG_STRING_TYPE:
            skip(in, validateRemaining(in, in.readInt()));
            break;
        case MarshallingSupport.MAP_TYPE:
            validatePrimitiveMap(in, depth);
            break;
        case MarshallingSupport.LIST_TYPE:
            validatePrimitiveList(in, depth);
            break;
        default:
            throw new IOException("Unknown primitive type: " + type);
        }
    }

    private static void validateCount(DataInputStream in, int count, int minElementSize) throws IOException {
        if ((long) count * minElementSize > in.available()) {
            throw new IOException(REMAINING_ERROR);
        }
    }

    private static int validateRemaining(DataInputStream in, int size) throws IOException {
        // The size should never be more than what is remaining to read
        if (size > in.available()) {
            throw new IOException(REMAINING_ERROR);
        }
        return size;
    }

    private static void validateDepth(int depth) throws IOException {
        if (depth > MAX_DEPTH) {
            throw new IOException("Max unmarshaling depth: " + MAX_DEPTH + " exceeded, depth: " + depth);
        }
    }

    private static void skip(DataInputStream in, int length) throws IOException {
        if (length > 0 && in.skipBytes(length) != length) {
            throw new EOFException("Unexpected end of marshalled data");
        }
    }

    /**
     * Stream over the inflated body of a compressed message whose {@link #available()} is the
     * exact number of inflated bytes not read yet, the size of the inflated body being known.
     */
    private static final class KnownLengthInputStream extends FilterInputStream {

        private long remaining;

        KnownLengthInputStream(InputStream in, long length) {
            super(in);
            this.remaining = length;
        }

        @Override
        public int available() {
            return (int) Math.min(Math.max(remaining, 0), Integer.MAX_VALUE);
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value != -1) {
                remaining--;
            }
            return value;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int read = super.read(b, off, len);
            if (read > 0) {
                remaining -= read;
            }
            return read;
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = super.skip(n);
            if (skipped > 0) {
                remaining -= skipped;
            }
            return skipped;
        }

        @Override
        public boolean markSupported() {
            return false;
        }

        @Override
        public synchronized void mark(int readlimit) {
        }

        @Override
        public synchronized void reset() throws IOException {
            throw new IOException("mark/reset not supported");
        }
    }
}
