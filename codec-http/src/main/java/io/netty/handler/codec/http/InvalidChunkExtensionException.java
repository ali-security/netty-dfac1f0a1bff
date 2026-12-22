/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import io.netty.handler.codec.CorruptedFrameException;

/**
 * An exception thrown when chunk extensions in an HTTP chunked transfer encoding
 * message are invalid per RFC 9112 section 7.1.
 */
public final class InvalidChunkExtensionException extends CorruptedFrameException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates a new instance.
     */
    public InvalidChunkExtensionException() {
        super("Line Feed must be preceded by Carriage Return when terminating HTTP chunk header lines");
    }

    /**
     * Creates a new instance.
     */
    public InvalidChunkExtensionException(String message) {
        super(message);
    }

    /**
     * Creates a new instance.
     */
    public InvalidChunkExtensionException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Creates a new instance.
     */
    public InvalidChunkExtensionException(Throwable cause) {
        super(cause);
    }
}
