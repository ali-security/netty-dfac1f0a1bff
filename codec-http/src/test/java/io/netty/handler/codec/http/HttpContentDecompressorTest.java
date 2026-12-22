/*
 * Copyright 2019 The Netty Project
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

import com.aayushatharva.brotli4j.encoder.BrotliOutputStream;
import com.aayushatharva.brotli4j.encoder.Encoder;
import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledDirectByteBuf;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.SnappyFrameEncoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.handler.codec.compression.Zstd;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.Inflater;
import java.util.zip.InflaterInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HttpContentDecompressorTest {

    /**
     * Size of the plaintext (all zeros) hidden inside the bodies of the streaming tests. Holding its whole
     * expansion at once would exceed {@link #STREAMED_MEMORY_BOUND} many times over.
     */
    private static final int STREAMED_BODY_SIZE = 16 * 1024 * 1024;

    /**
     * Upper bound for the bytes that may be in use at once while a body is decompressed and streamed.
     */
    private static final long STREAMED_MEMORY_BOUND = 1024 * 1024;

    // See https://github.com/netty/netty/issues/8915.
    @Test
    public void testInvokeReadWhenNotProduceMessage() {
        final AtomicInteger readCalled = new AtomicInteger();
        EmbeddedChannel channel = new EmbeddedChannel(new ChannelOutboundHandlerAdapter() {
            @Override
            public void read(ChannelHandlerContext ctx) {
                readCalled.incrementAndGet();
                ctx.read();
            }
        }, new HttpContentDecompressor(), new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                ctx.fireChannelRead(msg);
                ctx.read();
            }
        });

        channel.config().setAutoRead(false);

        readCalled.set(0);
        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_ENCODING, "gzip");
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json;charset=UTF-8");
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);

        assertTrue(channel.writeInbound(response));

        // we triggered read explicitly
        assertEquals(1, readCalled.get());

        assertTrue(channel.readInbound() instanceof HttpResponse);

        assertFalse(channel.writeInbound(new DefaultHttpContent(Unpooled.EMPTY_BUFFER)));

        // read was triggered by the HttpContentDecompressor itself as it did not produce any message to the next
        // inbound handler.
        assertEquals(2, readCalled.get());
        assertFalse(channel.finishAndReleaseAll());
    }

    static String[] encodings() {
        List<String> encodings = new ArrayList<String>();
        encodings.add("gzip");
        encodings.add("deflate");
        if (Brotli.isAvailable()) {
            encodings.add("br");
        }
        if (Zstd.isAvailable()) {
            encodings.add("zstd");
        }
        encodings.add("snappy");
        return encodings.toArray(new String[0]);
    }

    // See CVE-2025-58057.
    @ParameterizedTest
    @MethodSource("encodings")
    public void testZipBomb(String encoding) {
        int chunkSize = 1024 * 1024;
        int numberOfChunks = 64;
        // Less than the decompressed size, so the decompressed content must not be held until the whole input
        // is decompressed.
        int memoryLimit = chunkSize * 32;

        // HttpContentCompressor() enables all the supported encodings.
        EmbeddedChannel compressionChannel = new EmbeddedChannel(new HttpContentCompressor());
        DefaultFullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
        req.headers().set(HttpHeaderNames.ACCEPT_ENCODING, encoding);
        compressionChannel.writeInbound(req);

        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        compressionChannel.writeOutbound(response);

        for (int i = 0; i < numberOfChunks; i++) {
            ByteBuf buffer = compressionChannel.alloc().buffer(chunkSize);
            buffer.writeZero(chunkSize);
            compressionChannel.writeOutbound(new DefaultHttpContent(buffer));
        }
        compressionChannel.writeOutbound(LastHttpContent.EMPTY_LAST_CONTENT);
        compressionChannel.finish();
        compressionChannel.releaseInbound();

        ByteBuf compressed = compressionChannel.alloc().buffer();
        HttpMessage message = null;
        while (true) {
            HttpObject obj = compressionChannel.readOutbound();
            if (obj == null) {
                break;
            }
            if (obj instanceof HttpMessage) {
                message = (HttpMessage) obj;
            }
            if (obj instanceof HttpContent) {
                HttpContent content = (HttpContent) obj;
                compressed.writeBytes(content.content());
                content.release();
            }
        }
        assertEquals(encoding, message.headers().get(HttpHeaderNames.CONTENT_ENCODING));

        PooledByteBufAllocator allocator = new PooledByteBufAllocator(false);

        ZipBombIncomingHandler incomingHandler = new ZipBombIncomingHandler(memoryLimit);
        EmbeddedChannel decompressChannel = new EmbeddedChannel(new HttpContentDecompressor(false), incomingHandler);
        decompressChannel.config().setAllocator(allocator);
        decompressChannel.writeInbound(message);
        decompressChannel.writeInbound(new DefaultLastHttpContent(compressed));

        assertEquals((long) chunkSize * numberOfChunks, incomingHandler.total);
    }

    @Test
    public void testBrotliDecodingHonorsMaxAllocationAsOutputCap() throws Exception {
        Assumptions.assumeTrue(Brotli.isAvailable(),
                "brotli4j native library not available on this platform");

        // 128KB of moderately compressible bytes so the decompressed size
        // definitely exceeds BrotliDecoder's 64KB default output cap and any
        // small maxAllocation we might set below.
        byte[] payload = new byte[128 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        ByteArrayOutputStream compressedOut = new ByteArrayOutputStream();
        BrotliOutputStream brotliOs = new BrotliOutputStream(compressedOut);
        brotliOs.write(payload);
        brotliOs.close();
        byte[] compressed = compressedOut.toByteArray();

        // Deliberately use a tiny maxAllocation. Before the fix this configured
        // BrotliDecoder.inputBufferSize = 64, effectively breaking the decoder
        // for realistic payloads; after the fix it configures outputBufferSize.
        EmbeddedChannel channel = new EmbeddedChannel(new HttpContentDecompressor(64));
        try {
            HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
            response.headers().set(HttpHeaderNames.CONTENT_ENCODING, HttpHeaderValues.BR);
            response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
            assertTrue(channel.writeInbound(response));
            assertTrue(channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(compressed))));
            assertTrue(channel.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT));

            // Drain and concatenate every decompressed HttpContent chunk.
            byte[] decompressed = new byte[0];
            int contentChunks = 0;
            Object msg;
            while ((msg = channel.readInbound()) != null) {
                try {
                    if (msg instanceof HttpContent) {
                        ByteBuf buf = ((HttpContent) msg).content();
                        if (buf.readableBytes() > 0) {
                            contentChunks++;
                            int len = decompressed.length;
                            decompressed = Arrays.copyOf(decompressed, len + buf.readableBytes());
                            buf.readBytes(decompressed, len, buf.readableBytes());
                        }
                    }
                } finally {
                    ReferenceCountUtil.release(msg);
                }
            }

            assertThat(decompressed)
                    .as("decompressed bytes must match original payload")
                    .isEqualTo(payload);

            // Regression signal: with maxAllocation=64 correctly routed to
            // BrotliDecoder.outputBufferSize, a 128KB payload must be forwarded
            // in many small chunks. Under the previous (buggy) wiring the same
            // maxAllocation would be applied to inputBufferSize while
            // outputBufferSize stayed at BrotliDecoder's 64KB default, so only
            // a handful of large chunks would be emitted.
            assertThat(contentChunks)
                    .as("expected many small chunks when maxAllocation=64 caps output size")
                    .isGreaterThan(100);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    // See CVE-2025-58057: the content is not limited, but it must still be forwarded in bounded buffers as soon as
    // it is decompressed, instead of being held until the whole input chunk is done.
    @ParameterizedTest
    @MethodSource("encodings")
    public void testUnlimitedDecompressionIsStreamed(String encoding) throws Exception {
        byte[] body = compressZeros(encoding, STREAMED_BODY_SIZE);
        assertDecompressionIsStreamed(new HttpContentDecompressor(), encoding, body);
        assertDecompressionIsStreamed(new HttpContentDecompressor(true), encoding, body);
        // A limit that is not exceeded must not make the decoders buffer the content either.
        assertDecompressionIsStreamed(new HttpContentDecompressor(STREAMED_BODY_SIZE), encoding, body);
    }

    // See CVE-2025-58057: the JZlib based decoder, used if -Dio.netty.noJdkZlibDecoder=true, is streamed as well.
    @Test
    public void testUnlimitedJZlibDecompressionIsStreamed() throws Exception {
        assertDecompressionIsStreamed(new JZlibContentDecompressor(), "gzip",
                compressZeros("gzip", STREAMED_BODY_SIZE));
        assertDecompressionIsStreamed(new JZlibContentDecompressor(), "deflate",
                compressZeros("deflate", STREAMED_BODY_SIZE));
    }

    // See CVE-2025-58057: every output buffer is sized from the number of remaining input bytes. That is generous at
    // ordinary compression ratios, but at a high ratio the inflater can pull the last input byte into its internal
    // state while it still holds decoded data. The tail must not stay inside the inflater and be dropped together
    // with the input, without any exception, so that a peer simply sees a short body.
    @ParameterizedTest
    @MethodSource("highlyCompressibleStreams")
    public void testHighlyCompressibleStreamIsFullyDecoded(ZlibWrapper wrapper, int size, int chunkSize)
            throws Exception {
        byte[] data = new byte[size];
        Arrays.fill(data, (byte) 'a');
        byte[] compressed = jdkCompress(wrapper, data);

        // Cross-check the fixture with the JDK itself, so a failure below cannot be blamed on it.
        assertArrayEquals(data, jdkDecompress(wrapper, compressed));

        // 'deflate' is decoded leniently (ZlibWrapper.ZLIB_OR_NONE), so it covers the raw (NONE) streams as well.
        String contentEncoding = wrapper == ZlibWrapper.GZIP ? "gzip" : "deflate";
        assertArrayEquals(data, decompressInChunks(new HttpContentDecompressor(), contentEncoding, compressed,
                chunkSize), "JDK based decoder: " + wrapper + ", " + size + " bytes in chunks of " + chunkSize);
        assertArrayEquals(data, decompressInChunks(new JZlibContentDecompressor(), contentEncoding, compressed,
                chunkSize), "JZlib based decoder: " + wrapper + ", " + size + " bytes in chunks of " + chunkSize);
    }

    static Object[][] highlyCompressibleStreams() {
        // The two payload shapes reach the two places a buffer is taken. 65537 bytes written in one go
        // crosses the threshold at which the decoder forwards the buffer downstream and then allocates a
        // fresh one; 33333 bytes arriving in 7-byte reads stays under that threshold but starts every
        // decode(...) call with a fresh buffer. Only ZlibWrapper.NONE actually lost bytes before the fix,
        // because the ZLIB and GZIP trailers keep bytes in the input buffer while output is still pending.
        return new Object[][] {
                { ZlibWrapper.NONE, 65537, Integer.MAX_VALUE },
                { ZlibWrapper.NONE, 33333, 7 },
                { ZlibWrapper.ZLIB, 65537, Integer.MAX_VALUE },
                { ZlibWrapper.ZLIB, 33333, 7 },
                { ZlibWrapper.GZIP, 65537, Integer.MAX_VALUE },
                { ZlibWrapper.GZIP, 33333, 7 },
        };
    }

    /**
     * Decompresses {@code compressedBody}, delivered as a single {@link LastHttpContent}, and asserts that its
     * expansion was forwarded in bounded buffers as it was produced, so only a fraction of it was ever in use at once.
     */
    private static void assertDecompressionIsStreamed(HttpContentDecoder decompressor, String contentEncoding,
                                                      byte[] compressedBody) {
        CountingAllocator allocator = new CountingAllocator();
        StreamedContentHandler handler = new StreamedContentHandler();
        EmbeddedChannel channel = new EmbeddedChannel(decompressor, handler);
        channel.config().setAllocator(allocator);

        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_ENCODING, contentEncoding);
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        channel.writeInbound(response);
        channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(compressedBody)));
        assertFalse(channel.finishAndReleaseAll());

        assertNull(handler.contentEncoding, "Content-Encoding: " + contentEncoding + " was not decompressed");
        assertTrue(handler.lastContentReceived, "LastHttpContent for Content-Encoding: " + contentEncoding);
        assertEquals(STREAMED_BODY_SIZE, handler.total, "decompressed bytes for Content-Encoding: " + contentEncoding);
        assertTrue(handler.maxContentSize <= HttpDecompressionOutput.MAX_BUFFER_SIZE,
                "decompressed buffer of " + handler.maxContentSize + " bytes for Content-Encoding: " +
                        contentEncoding);
        // Each buffer is released by the next handler before the next one is decompressed, so only a fraction of
        // the decompressed content is ever in use at once.
        assertTrue(allocator.peakUsedBytes() < STREAMED_MEMORY_BOUND,
                allocator.peakUsedBytes() + " bytes in use at once for Content-Encoding: " + contentEncoding);
    }

    /**
     * Feeds {@code compressedBody} in chunks of at most {@code chunkSize} bytes (the last one being a
     * {@link LastHttpContent}) and returns all the decompressed bytes.
     */
    private static byte[] decompressInChunks(HttpContentDecompressor decompressor, String contentEncoding,
                                             byte[] compressedBody, int chunkSize) throws IOException {
        EmbeddedChannel channel = newDecompressorChannel(decompressor, contentEncoding);
        ByteArrayOutputStream decoded = new ByteArrayOutputStream();
        boolean lastContentReceived = false;
        int offset = 0;
        do {
            int length = Math.min(chunkSize, compressedBody.length - offset);
            ByteBuf chunk = Unpooled.copiedBuffer(compressedBody, offset, length);
            offset += length;
            HttpContent content = offset < compressedBody.length ?
                    new DefaultHttpContent(chunk) : new DefaultLastHttpContent(chunk);
            channel.writeInbound(content);
            for (;;) {
                Object msg = channel.readInbound();
                if (msg == null) {
                    break;
                }
                try {
                    if (msg instanceof HttpContent) {
                        ByteBuf buf = ((HttpContent) msg).content();
                        buf.readBytes(decoded, buf.readableBytes());
                        if (msg instanceof LastHttpContent) {
                            lastContentReceived = true;
                        }
                    }
                } finally {
                    ReferenceCountUtil.release(msg);
                }
            }
        } while (offset < compressedBody.length);
        assertFalse(channel.finishAndReleaseAll());
        assertTrue(lastContentReceived, "LastHttpContent for Content-Encoding: " + contentEncoding);
        return decoded.toByteArray();
    }

    private static byte[] jdkCompress(ZlibWrapper wrapper, byte[] data) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DeflaterOutputStream deflaterOut;
        if (wrapper == ZlibWrapper.GZIP) {
            deflaterOut = new GZIPOutputStream(bytesOut);
        } else {
            deflaterOut = new DeflaterOutputStream(bytesOut,
                    new Deflater(Deflater.BEST_COMPRESSION, wrapper == ZlibWrapper.NONE));
        }
        try {
            deflaterOut.write(data);
        } finally {
            deflaterOut.close();
        }
        return bytesOut.toByteArray();
    }

    private static byte[] jdkDecompress(ZlibWrapper wrapper, byte[] compressed) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        InflaterInputStream in;
        if (wrapper == ZlibWrapper.GZIP) {
            in = new GZIPInputStream(new ByteArrayInputStream(compressed));
        } else {
            in = new InflaterInputStream(new ByteArrayInputStream(compressed),
                    new Inflater(wrapper == ZlibWrapper.NONE));
        }
        try {
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
        } finally {
            in.close();
        }
        return out.toByteArray();
    }

    private static EmbeddedChannel newDecompressorChannel(HttpContentDecompressor decompressor,
                                                          String contentEncoding) {
        EmbeddedChannel channel = new EmbeddedChannel(decompressor);
        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_ENCODING, contentEncoding);
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        assertTrue(channel.writeInbound(response));
        Object decoded = channel.readInbound();
        assertTrue(decoded instanceof HttpResponse);
        assertNull(((HttpResponse) decoded).headers().get(HttpHeaderNames.CONTENT_ENCODING),
                "Content-Encoding: " + contentEncoding + " was not handled by the decompressor");
        return channel;
    }

    private static byte[] compressZeros(String contentEncoding, int size) throws IOException {
        byte[] plaintext = new byte[size];
        if ("gzip".equals(contentEncoding)) {
            return zlibCompress(ZlibWrapper.GZIP, plaintext);
        }
        if ("deflate".equals(contentEncoding)) {
            return zlibCompress(ZlibWrapper.ZLIB, plaintext);
        }
        if ("br".equals(contentEncoding)) {
            // The default quality is very slow for bodies of several MiB.
            return brotliCompress(plaintext, new Encoder.Parameters().setQuality(4));
        }
        if ("zstd".equals(contentEncoding)) {
            return zstdCompress(plaintext);
        }
        if ("snappy".equals(contentEncoding)) {
            return snappyCompress(plaintext);
        }
        throw new IllegalArgumentException(contentEncoding);
    }

    private static byte[] zlibCompress(ZlibWrapper wrapper, byte[] plaintext) {
        return compress(ZlibCodecFactory.newZlibEncoder(wrapper), plaintext);
    }

    private static byte[] snappyCompress(byte[] plaintext) {
        return compress(new SnappyFrameEncoder(), plaintext);
    }

    private static byte[] zstdCompress(byte[] plaintext) {
        return com.github.luben.zstd.Zstd.compress(plaintext);
    }

    private static byte[] brotliCompress(byte[] plaintext, Encoder.Parameters parameters) throws IOException {
        ByteArrayOutputStream os = new ByteArrayOutputStream();
        BrotliOutputStream brotliOs = new BrotliOutputStream(os, parameters);
        try {
            brotliOs.write(plaintext);
            brotliOs.flush();
        } finally {
            brotliOs.close();
        }
        return os.toByteArray();
    }

    private static byte[] compress(ChannelHandler encoder, byte[] plaintext) {
        EmbeddedChannel channel = new EmbeddedChannel(encoder);
        ByteBuf compressed = Unpooled.buffer();
        try {
            channel.writeOutbound(Unpooled.wrappedBuffer(plaintext));
            channel.finish();
            for (;;) {
                ByteBuf buf = channel.readOutbound();
                if (buf == null) {
                    break;
                }
                compressed.writeBytes(buf);
                buf.release();
            }
            byte[] result = new byte[compressed.readableBytes()];
            compressed.readBytes(result);
            return result;
        } finally {
            compressed.release();
            channel.finishAndReleaseAll();
        }
    }

    private static final class ZipBombIncomingHandler extends ChannelInboundHandlerAdapter {
        final int memoryLimit;
        long total;

        ZipBombIncomingHandler(int memoryLimit) {
            this.memoryLimit = memoryLimit;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            PooledByteBufAllocator allocator = (PooledByteBufAllocator) ctx.alloc();
            assertTrue(allocator.metric().usedHeapMemory() < memoryLimit);
            assertTrue(allocator.metric().usedDirectMemory() < memoryLimit);

            if (msg instanceof HttpContent) {
                HttpContent buf = (HttpContent) msg;
                total += buf.content().readableBytes();
                buf.release();
            }
        }
    }

    /**
     * Consumes the decompressed content right away, like an application that streams it somewhere else.
     */
    private static final class StreamedContentHandler extends ChannelInboundHandlerAdapter {
        String contentEncoding;
        long total;
        int maxContentSize;
        boolean lastContentReceived;

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            if (msg instanceof HttpMessage) {
                contentEncoding = ((HttpMessage) msg).headers().get(HttpHeaderNames.CONTENT_ENCODING);
            }
            if (msg instanceof HttpContent) {
                int size = ((HttpContent) msg).content().readableBytes();
                total += size;
                maxContentSize = Math.max(maxContentSize, size);
                if (msg instanceof LastHttpContent) {
                    lastContentReceived = true;
                }
            }
            ReferenceCountUtil.release(msg);
        }
    }

    /**
     * {@link HttpContentDecompressor} as used if {@code -Dio.netty.noJdkZlibDecoder=true}: {@code gzip} and
     * {@code deflate} are decoded with JZlib.
     */
    private static final class JZlibContentDecompressor extends HttpContentDecompressor {
        @Override
        protected EmbeddedChannel newContentDecoder(String contentEncoding) throws Exception {
            final ZlibWrapper wrapper;
            if (HttpHeaderValues.GZIP.contentEqualsIgnoreCase(contentEncoding)) {
                wrapper = ZlibWrapper.GZIP;
            } else if (HttpHeaderValues.DEFLATE.contentEqualsIgnoreCase(contentEncoding)) {
                wrapper = ZlibWrapper.ZLIB_OR_NONE;
            } else {
                return super.newContentDecoder(contentEncoding);
            }
            return new EmbeddedChannel(ctx.channel().id(), ctx.channel().metadata().hasDisconnect(),
                    ctx.channel().config(), new HttpJZlibDecoder(wrapper));
        }
    }

    /**
     * Tracks the bytes of the buffers it creates that are in use, including when a buffer grows.
     */
    private static final class CountingAllocator extends AbstractByteBufAllocator {
        private final AtomicLong usedBytes = new AtomicLong();
        private final AtomicLong peakUsedBytes = new AtomicLong();

        CountingAllocator() {
            super(false);
        }

        /**
         * Returns the maximum number of bytes of the buffers it created that were not released at the same time.
         */
        long peakUsedBytes() {
            return peakUsedBytes.get();
        }

        private void allocated(int bytes) {
            long used = usedBytes.addAndGet(bytes);
            for (;;) {
                long peak = peakUsedBytes.get();
                if (used <= peak || peakUsedBytes.compareAndSet(peak, used)) {
                    break;
                }
            }
        }

        private void freed(int bytes) {
            usedBytes.addAndGet(-bytes);
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            return new UnpooledHeapByteBuf(this, initialCapacity, maxCapacity) {
                @Override
                protected byte[] allocateArray(int initialCapacity) {
                    allocated(initialCapacity);
                    return super.allocateArray(initialCapacity);
                }

                @Override
                protected void freeArray(byte[] array) {
                    freed(array.length);
                    super.freeArray(array);
                }
            };
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            return new UnpooledDirectByteBuf(this, initialCapacity, maxCapacity) {
                @Override
                protected ByteBuffer allocateDirect(int initialCapacity) {
                    allocated(initialCapacity);
                    return super.allocateDirect(initialCapacity);
                }

                @Override
                protected void freeDirect(ByteBuffer buffer) {
                    freed(buffer.capacity());
                    super.freeDirect(buffer);
                }
            };
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }
}
