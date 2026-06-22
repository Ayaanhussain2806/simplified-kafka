package com.simplekafka.broker;

import java.io.*;
import java.nio.*;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Logger;

public class Partition {

    private static final Logger LOGGER = Logger.getLogger(Partition.class.getName());
    private static final int OFFSET_SIZE = 8;
    private static final int LENGTH_SIZE = 4;
    private static final int HEADER_SIZE = OFFSET_SIZE + LENGTH_SIZE;

    private final int id;
    private int leader;
    private List<Integer> followers;
    private final String directory;
    private final FileChannel fileChannel;
    private final AtomicLong nextOffset = new AtomicLong(0);
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    // ── Constructor matching SimpleKafkaBroker ───────────────────────
    public Partition(int id, int leader, List<Integer> followers, String directory)
            throws IOException {
        this.id        = id;
        this.leader    = leader;
        this.followers = new ArrayList<>(followers);
        this.directory = directory;

        // Create directory if it doesn't exist
        new File(directory).mkdirs();

        Path logFile = Paths.get(directory, "partition.log");
        this.fileChannel = FileChannel.open(logFile,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE,
                StandardOpenOption.CREATE

        );

        recoverNextOffset();
        LOGGER.info("Partition " + id + " opened, nextOffset=" + nextOffset.get());
    }

    // ── WRITE: append message, return offset ─────────────────────────
    public long append(byte[] message) throws IOException {
        lock.writeLock().lock();
        try {
            long offset = nextOffset.getAndIncrement();

            ByteBuffer record = ByteBuffer.allocate(HEADER_SIZE + message.length);
            record.putLong(offset);
            record.putInt(message.length);
            record.put(message);
            record.flip();

            fileChannel.position(fileChannel.size());
            while (record.hasRemaining()) {
                fileChannel.write(record);
            }
            fileChannel.force(false);

            return offset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ── READ: fetch messages from offset ─────────────────────────────
    public List<byte[]> readMessages(long startOffset, int maxBytes) throws IOException {
        lock.readLock().lock();
        try {
            List<byte[]> messages = new ArrayList<>();
            long position = 0;
            long fileSize = fileChannel.size();
            int bytesRead = 0;

            while (position < fileSize && bytesRead < maxBytes) {
                ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
                int read = fileChannel.read(header, position);
                if (read < HEADER_SIZE) break;

                header.flip();
                long recordOffset = header.getLong();
                int  messageLen   = header.getInt();

                if (recordOffset >= startOffset) {
                    ByteBuffer msgBuf = ByteBuffer.allocate(messageLen);
                    fileChannel.read(msgBuf, position + HEADER_SIZE);
                    msgBuf.flip();

                    byte[] msg = new byte[messageLen];
                    msgBuf.get(msg);
                    messages.add(msg);
                    bytesRead += messageLen;
                }

                position += HEADER_SIZE + messageLen;
            }

            return messages;
        } finally {
            lock.readLock().unlock();
        }
    }

    // ── End offset (used by broker to check if fetch is valid) ───────
    public long getLogEndOffset() {
        return nextOffset.get();
    }

    // ── Recover offset from existing log file on startup ─────────────
    private void recoverNextOffset() throws IOException {
        long fileSize = fileChannel.size();
        if (fileSize == 0) return;

        long position  = 0;
        long maxOffset = -1;

        while (position < fileSize) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            int read = fileChannel.read(header, position);
            if (read < HEADER_SIZE) break;

            header.flip();
            long offset    = header.getLong();
            int  msgLength = header.getInt();

            if (offset > maxOffset) maxOffset = offset;
            position += HEADER_SIZE + msgLength;
        }

        nextOffset.set(maxOffset + 1);
    }

    // ── Getters and setters needed by SimpleKafkaBroker ─────────────
    public int getId()                   { return id; }
    public int getLeader()               { return leader; }
    public List<Integer> getFollowers()  { return followers; }
    public String getDirectory()         { return directory; }

    public void setLeader(int leader)              { this.leader = leader; }
    public void setFollowers(List<Integer> followers) { this.followers = followers; }

    public void close() throws IOException {
        fileChannel.close();
    }
}