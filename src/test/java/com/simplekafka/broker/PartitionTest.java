package com.simplekafka.broker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for {@link Partition}, focused on segment rollover during
 * reads.
 *
 * Segments roll over every 1MB (Partition.DEFAULT_SEGMENT_SIZE). A previous
 * version of {@link Partition#readMessages(long, int)} opened the next
 * segment's file/channel into separate local variables when crossing a
 * segment boundary, but kept reading from the old, already-closed channel.
 * That meant every fetch spanning more than one segment -- which, given the
 * 1MB segment size, is the common case rather than an edge case -- threw
 * ClosedChannelException, silently returned a truncated message list, and
 * leaked the newly opened (and never closed) RandomAccessFile/FileChannel
 * for the next segment.
 */
class PartitionTest {

    @Test
    void readMessages_spansMultipleSegments(@TempDir Path tempDir) {
        Partition partition = new Partition(0, 1, new ArrayList<>(), tempDir.toString());

        int numMessages = 2500; // 1000-byte payloads -> forces 3 segments (1MB each)
        byte[][] payloads = new byte[numMessages][];
        for (int i = 0; i < numMessages; i++) {
            byte[] payload = new byte[1000];
            Arrays.fill(payload, (byte) (i % 128));
            payloads[i] = payload;
            long offset = partition.append(payload);
            assertEquals(i, offset, "append() should return sequentially increasing offsets");
        }

        List<byte[]> messages = partition.readMessages(0, 50 * 1024 * 1024);

        assertEquals(numMessages, messages.size(),
                "readMessages() must return every message across all segments, not just the first segment");
        for (int i = 0; i < numMessages; i++) {
            assertArrayEquals(payloads[i], messages.get(i), "message content mismatch at offset " + i);
        }

        partition.close();
    }

    @Test
    void readMessages_pagesWithinASegment(@TempDir Path tempDir) {
        Partition partition = new Partition(0, 1, new ArrayList<>(), tempDir.toString());

        int numMessages = 50;
        byte[][] payloads = new byte[numMessages][];
        for (int i = 0; i < numMessages; i++) {
            byte[] payload = new byte[1000];
            Arrays.fill(payload, (byte) i);
            payloads[i] = payload;
            partition.append(payload);
        }

        // Small maxBytes should return a prefix, not the whole log.
        List<byte[]> page = partition.readMessages(10, 5000);
        assertTrue(page.size() > 0 && page.size() < numMessages, "expected a partial page, got " + page.size());
        for (int i = 0; i < page.size(); i++) {
            assertArrayEquals(payloads[10 + i], page.get(i));
        }

        partition.close();
    }

    @Test
    void readMessages_startingExactlyAtSegmentBoundary(@TempDir Path tempDir) {
        Partition partition = new Partition(0, 1, new ArrayList<>(), tempDir.toString());

        int numMessages = 2500;
        for (int i = 0; i < numMessages; i++) {
            byte[] payload = new byte[1000];
            Arrays.fill(payload, (byte) (i % 128));
            partition.append(payload);
        }

        // 1045 is the first offset of the second segment for this message size
        // (see Partition.DEFAULT_SEGMENT_SIZE / message framing overhead).
        long boundaryOffset = 1045;
        List<byte[]> messages = partition.readMessages(boundaryOffset, 50 * 1024 * 1024);
        assertEquals(numMessages - boundaryOffset, messages.size());

        partition.close();
    }
}
