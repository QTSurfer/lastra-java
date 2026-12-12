package com.wualabs.qtsurfer.lastra;

import com.wualabs.qtsurfer.alp.AlpDecompressor;
import com.wualabs.qtsurfer.lastra.codec.DeltaVarintCodec;
import com.wualabs.qtsurfer.lastra.codec.GorillaCodec;
import com.wualabs.qtsurfer.lastra.codec.PongoCodec;
import com.wualabs.qtsurfer.lastra.codec.RawCodec;
import com.wualabs.qtsurfer.lastra.codec.VarlenCodec;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.zip.CRC32;

/**
 * Reads Lastra files. Supports selective column reading via footer offsets.
 *
 * <p>Usage:
 * <pre>
 * LastraReader reader = LastraReader.from(inputStream);
 * long[] ts = reader.readSeriesLong("ts");
 * double[] close = reader.readSeriesDouble("close");
 * byte[][] signals = reader.readEventBinary("data");
 * </pre>
 */
public class LastraReader {

    private final ByteBuffer buf;
    private final int flags;
    private final int seriesRowCount;
    private final int eventsRowCount;
    private final List<ColumnDescriptor> seriesColumns;
    private final List<ColumnDescriptor> eventColumns;
    private final int dataOffset;
    private final int[] seriesOffsets;
    private final int[] eventOffsets;

    // Cached column data regions (offset + length in buf)
    private final int[] seriesDataPos;
    private final int[] seriesDataLen;
    private final int[] eventDataPos;
    private final int[] eventDataLen;

    // Per-column CRC32 checksums (empty if file has no checksums)
    private final int[] seriesCrcs;
    private final int[] eventCrcs;
    private final boolean hasChecksums;

    // Row groups (empty if single implicit RG)
    private final List<RowGroupStats> rowGroupStatsList;
    private final List<int[]> rgColPos;  // per-RG: position of each column's data
    private final List<int[]> rgColLen;  // per-RG: length of each column's compressed data
    private final List<int[]> rgColCrcs; // per-RG: CRC per column

    private static final int HEADER_SIZE = 22;

    private LastraReader(byte[] data, int maxRows) {
        if (data.length < HEADER_SIZE) {
            throw corrupt("the file is " + data.length + " bytes, shorter than the "
                    + HEADER_SIZE + "-byte header");
        }
        this.buf = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);

        // Header
        int magic = buf.getInt();
        if (magic != Lastra.MAGIC) {
            throw new IllegalArgumentException(
                    String.format("Not a Lastra file (magic: 0x%08X)", magic));
        }
        int version = buf.getShort() & 0xFFFF;
        if (version > Lastra.VERSION) {
            throw new IllegalArgumentException("Unsupported Lastra version: " + version);
        }
        this.flags = buf.getShort() & 0xFFFF;
        this.seriesRowCount = buf.getInt();
        int seriesColCount = buf.getInt();
        int declaredEventsRows = buf.getInt();
        int eventColCount = buf.getShort() & 0xFFFF;

        // The event counts only mean something when the events flag is set (FORMAT.md, "Header").
        boolean hasEvents = (flags & Lastra.FLAG_HAS_EVENTS) != 0;
        this.eventsRowCount = hasEvents ? declaredEventsRows : 0;
        if ((flags & Lastra.FLAG_HAS_FOOTER) == 0) {
            throw corrupt("the footer flag is not set; no writer produces such a file and the "
                    + "column offsets cannot be found without a footer");
        }
        if (seriesRowCount < 0 || eventsRowCount < 0) {
            throw corrupt("a row count above " + Integer.MAX_VALUE
                    + " is not supported by this reader");
        }
        if (seriesRowCount > maxRows || eventsRowCount > maxRows) {
            throw new IllegalArgumentException(
                    "The file declares " + Math.max(seriesRowCount, eventsRowCount)
                            + " rows, above the limit of " + maxRows);
        }
        long descriptorRoom = (data.length - HEADER_SIZE) / 4L; // a descriptor is at least 4 bytes
        if (seriesColCount < 0 || seriesColCount > descriptorRoom
                || (hasEvents && eventColCount > descriptorRoom)) {
            throw corrupt("it declares more columns than the file can hold");
        }

        // Column descriptors
        this.seriesColumns = readColumnDescriptors(seriesColCount);
        this.eventColumns = hasEvents ? readColumnDescriptors(eventColCount) : Collections.emptyList();

        // Data section starts here
        this.dataOffset = buf.position();

        // Read footer
        boolean hasFooter = (flags & Lastra.FLAG_HAS_FOOTER) != 0;
        this.hasChecksums = (flags & Lastra.FLAG_HAS_CHECKSUMS) != 0;
        boolean hasRowGroups = (flags & Lastra.FLAG_HAS_ROW_GROUPS) != 0;

        this.rowGroupStatsList = new ArrayList<>();
        this.rgColPos = new ArrayList<>();
        this.rgColLen = new ArrayList<>();
        this.rgColCrcs = new ArrayList<>();

        int[] sOffsets = new int[0];
        int[] eOffsets = new int[0];
        int[] sCrcs = new int[0];
        int[] eCrcs = new int[0];
        int[] sDataPos = new int[0];
        int[] sDataLen = new int[0];
        int[] eDataPos = new int[0];
        int[] eDataLen = new int[0];

        if (hasFooter) {
            // Trailer detection. Two layouts coexist in the wild:
            //   * pre-size-hint (lastra-java tag 0.8.0 and lastra-convert ≤ 0.12.0):
            //     last 4 bytes are FOOTER_MAGIC and that's it
            //   * with size hint (current writer): last 8 bytes are
            //     [FOOTER_MAGIC][footerSize LE], so HTTP-Range clients can grab
            //     the footer in a second request.
            // We try the modern layout first, then fall back to the legacy one.
            int trailerSize;
            boolean hasFooterSizeHint = false;
            if (data.length >= 8 && getIntLE(data, data.length - 8) == Lastra.FOOTER_MAGIC) {
                hasFooterSizeHint = true;
                trailerSize = 8;
            } else if (data.length >= 4 && getIntLE(data, data.length - 4) == Lastra.FOOTER_MAGIC) {
                trailerSize = 4;
            } else {
                throw corrupt("the footer trailer is missing (the file is truncated or not finished)");
            }
            int trailerStart = data.length - trailerSize;
            if (trailerStart < dataOffset) {
                throw corrupt("the footer trailer overlaps the column descriptors");
            }
            int eventCols = eventColumns.size();

            if (hasRowGroups) {
                // Two paths to locate the footer depending on whether the writer
                // emitted a size hint:
                //   * With hint:  footerPos = length - 8 - footerSize (cheap, exact)
                //   * Without:    forward-scan data section group-by-group; the
                //                 first byte that isn't a column-length prefix is
                //                 the start of the footer. Used by lastra-java
                //                 ≤ 0.8.0 / lastra-convert files in production.
                int footerPos;
                int rgCount;
                boolean eventEntries = true;

                if (hasFooterSizeHint) {
                    long footerSize = getIntLE(data, data.length - 4) & 0xFFFFFFFFL;
                    if (footerSize < 4 || footerSize > trailerStart - dataOffset) {
                        throw corrupt("the footer size " + footerSize + " does not fit the file");
                    }
                    footerPos = (int) (trailerStart - footerSize);
                    rgCount = getIntLE(data, footerPos);
                    if (rgCount < 1) {
                        throw corrupt("the file has the row-groups flag but declares "
                                + rgCount + " row groups");
                    }
                    long withEvents = footerSizeFor(rgCount, seriesColCount, eventCols, hasChecksums);
                    long withoutEvents = footerSizeFor(rgCount, seriesColCount, 0, hasChecksums);
                    if (footerSize == withEvents) {
                        // the layout of FORMAT.md
                    } else if (eventCols > 0 && footerSize == withoutEvents) {
                        // Written by lastra-java 0.8.1 to 0.8.6, which left the event entries
                        // out of the footer when a file had events and several row groups.
                        eventEntries = false;
                    } else {
                        throw corrupt("the footer is " + footerSize + " bytes but " + rgCount
                                + " row groups imply " + withEvents);
                    }
                } else {
                    int[] scanResult = scanRowGroupsForFooter(data, dataOffset, seriesColCount,
                            eventCols, hasChecksums, trailerSize);
                    footerPos = scanResult[0];
                    rgCount = scanResult[1];
                }

                // Parse footer: [rgCount][rg stats...][rg CRCs...][event offsets][event CRCs]
                int fp = footerPos + 4; // skip rgCount we already read

                long rowSum = 0;
                for (int i = 0; i < rgCount; i++) {
                    int rgOffset = getIntLE(data, fp); fp += 4;
                    int rgRows = getIntLE(data, fp); fp += 4;
                    long rgTsMin = getLongLE(data, fp); fp += 8;
                    long rgTsMax = getLongLE(data, fp); fp += 8;
                    if (rgRows < 0) {
                        throw corrupt("row group " + i + " declares " + rgRows + " rows");
                    }
                    rowSum += rgRows;
                    rowGroupStatsList.add(new RowGroupStats(rgRows, rgOffset, rgTsMin, rgTsMax));
                }
                if (rowSum != seriesRowCount) {
                    throw corrupt("the row groups hold " + rowSum + " rows but the header declares "
                            + seriesRowCount);
                }

                if (hasChecksums) {
                    for (int i = 0; i < rgCount; i++) {
                        int[] crcs = new int[seriesColCount];
                        for (int c = 0; c < seriesColCount; c++) {
                            crcs[c] = getIntLE(data, fp); fp += 4;
                        }
                        rgColCrcs.add(crcs);
                    }
                }

                eOffsets = new int[eventCols];
                // No event checksums to verify when the writer left the entries out.
                eCrcs = new int[hasChecksums && !eventEntries ? 0 : eventCols];
                if (eventEntries) {
                    for (int i = 0; i < eventCols; i++) { eOffsets[i] = getIntLE(data, fp); fp += 4; }
                    if (hasChecksums) {
                        for (int i = 0; i < eventCols; i++) { eCrcs[i] = getIntLE(data, fp); fp += 4; }
                    }
                }

                // Scan RG data forward using rgCount from footer
                int scanPos = dataOffset;
                for (int rg = 0; rg < rgCount; rg++) {
                    int[] colPos = new int[seriesColCount];
                    int[] colLen = new int[seriesColCount];
                    for (int c = 0; c < seriesColCount; c++) {
                        int len = frameLength(data, scanPos, footerPos, "a column of row group " + rg);
                        colPos[c] = scanPos + 4;
                        colLen[c] = len;
                        scanPos += 4 + len;
                    }
                    rgColPos.add(colPos);
                    rgColLen.add(colLen);
                }

                // Events data
                eDataPos = new int[eventCols];
                eDataLen = new int[eventCols];
                for (int i = 0; i < eventCols; i++) {
                    int len = frameLength(data, scanPos, footerPos, "event column " + i);
                    eDataPos[i] = scanPos + 4;
                    eDataLen[i] = len;
                    scanPos += 4 + len;
                }
                if (scanPos != footerPos) {
                    throw corrupt("the column data ends at byte " + scanPos
                            + " but the footer starts at byte " + footerPos);
                }

            } else if (seriesRowCount == 0 && seriesColCount > 0 && eventCols == 0
                    && dataOffset + trailerSize == data.length
                    && (!hasFooterSizeHint || getIntLE(data, data.length - 4) == 0)) {
                // A series with columns and no rows, as older writers left it: no column data and
                // no footer entries at all. Read it as empty columns.
                sDataPos = new int[seriesColCount];
                sDataLen = new int[seriesColCount];
                Arrays.fill(sDataPos, dataOffset);
                sOffsets = new int[seriesColCount];

            } else {
                // No row groups: original flat format
                int totalCols = seriesColCount + eventCols;
                long footerLen = (long) totalCols * 4L * (hasChecksums ? 2 : 1);
                if (hasFooterSizeHint) {
                    long footerSize = getIntLE(data, data.length - 4) & 0xFFFFFFFFL;
                    if (footerSize != footerLen) {
                        throw corrupt("the footer is " + footerSize + " bytes but "
                                + totalCols + " columns imply " + footerLen);
                    }
                }
                // Footer ends before the trailer (LAS! + footerSize = 8 bytes, or just LAS! = 4 bytes)
                long footerStartLong = trailerStart - footerLen;
                if (footerStartLong < dataOffset) {
                    throw corrupt("the footer of " + footerLen + " bytes does not fit the file");
                }
                int footerStart = (int) footerStartLong;
                ByteBuffer footer = ByteBuffer.wrap(data, footerStart, (int) footerLen)
                        .order(ByteOrder.LITTLE_ENDIAN);

                sOffsets = new int[seriesColCount];
                for (int i = 0; i < seriesColCount; i++) {
                    sOffsets[i] = footer.getInt();
                }
                eOffsets = new int[eventCols];
                for (int i = 0; i < eventCols; i++) {
                    eOffsets[i] = footer.getInt();
                }

                if (hasChecksums) {
                    sCrcs = new int[seriesColCount];
                    for (int i = 0; i < seriesColCount; i++) {
                        sCrcs[i] = footer.getInt();
                    }
                    eCrcs = new int[eventCols];
                    for (int i = 0; i < eventCols; i++) {
                        eCrcs[i] = footer.getInt();
                    }
                }

                // Precompute column data positions by scanning length prefixes
                sDataPos = new int[seriesColCount];
                sDataLen = new int[seriesColCount];
                int pos = dataOffset;
                for (int i = 0; i < seriesColCount; i++) {
                    int len = frameLength(data, pos, footerStart, "series column " + i);
                    sDataPos[i] = pos + 4;
                    sDataLen[i] = len;
                    pos += 4 + len;
                }
                eDataPos = new int[eventCols];
                eDataLen = new int[eventCols];
                for (int i = 0; i < eventCols; i++) {
                    int len = frameLength(data, pos, footerStart, "event column " + i);
                    eDataPos[i] = pos + 4;
                    eDataLen[i] = len;
                    pos += 4 + len;
                }
                if (pos != footerStart) {
                    throw corrupt("the column data ends at byte " + pos
                            + " but the footer starts at byte " + footerStart);
                }
            }
        }

        this.seriesOffsets = sOffsets;
        this.eventOffsets = eOffsets;
        this.seriesCrcs = sCrcs;
        this.eventCrcs = eCrcs;
        this.seriesDataPos = sDataPos;
        this.seriesDataLen = sDataLen;
        this.eventDataPos = eDataPos;
        this.eventDataLen = eDataLen;
    }

    private static final int READ_BUFFER_SIZE = 32 * 1024; // 32 KB

    /**
     * Read a Lastra file from an InputStream using a 32 KB read buffer.
     * Prefer {@link #from(byte[])} or {@link #from(java.nio.ByteBuffer)} when
     * the data is already in memory to avoid copying.
     */
    public static LastraReader from(InputStream in) throws IOException {
        return from(in, Integer.MAX_VALUE);
    }

    /**
     * Same as {@link #from(InputStream)}, refusing a file that declares more than {@code maxRows}
     * rows in its series or its events. Use it for files that come from outside: the header alone
     * decides how much memory a read allocates.
     */
    public static LastraReader from(InputStream in, int maxRows) throws IOException {
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        byte[] readBuf = new byte[READ_BUFFER_SIZE];
        int n;
        while ((n = in.read(readBuf)) != -1) {
            baos.write(readBuf, 0, n);
        }
        return open(baos.toByteArray(), maxRows);
    }

    /**
     * Read a Lastra file from a byte array (zero-copy).
     */
    public static LastraReader from(byte[] data) {
        return open(data, Integer.MAX_VALUE);
    }

    /**
     * Same as {@link #from(byte[])}, refusing a file that declares more than {@code maxRows}
     * rows in its series or its events.
     */
    public static LastraReader from(byte[] data, int maxRows) {
        return open(data, maxRows);
    }

    /**
     * Read a Lastra file from a ByteBuffer (zero-copy if backed by array).
     */
    public static LastraReader from(java.nio.ByteBuffer buffer) {
        return from(buffer, Integer.MAX_VALUE);
    }

    /**
     * Same as {@link #from(java.nio.ByteBuffer)}, refusing a file that declares more than
     * {@code maxRows} rows in its series or its events.
     */
    public static LastraReader from(java.nio.ByteBuffer buffer, int maxRows) {
        if (buffer.hasArray() && buffer.arrayOffset() == 0 && buffer.remaining() == buffer.array().length) {
            return open(buffer.array(), maxRows);
        }
        byte[] data = new byte[buffer.remaining()];
        buffer.get(data);
        return open(data, maxRows);
    }

    /**
     * Parses a file. Whatever goes wrong on a malformed file surfaces as an
     * {@link IllegalArgumentException} that says what is wrong, never as an index or buffer error.
     */
    private static LastraReader open(byte[] data, int maxRows) {
        try {
            return new LastraReader(data, maxRows);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Corrupt Lastra file: " + e, e);
        }
    }

    private static IllegalArgumentException corrupt(String what) {
        return new IllegalArgumentException("Corrupt Lastra file: " + what);
    }

    /**
     * Length of the column framed at {@code pos} (a 4-byte length prefix and that many bytes),
     * checked to end at or before {@code limit}.
     */
    private static int frameLength(byte[] data, int pos, int limit, String what) {
        if ((long) pos + 4 > limit) {
            throw corrupt(what + " starts at byte " + pos + ", past the end of the data");
        }
        int len = getIntLE(data, pos);
        if (len < 0 || (long) pos + 4 + len > limit) {
            throw corrupt(what + " declares " + (len & 0xFFFFFFFFL) + " bytes at byte " + pos
                    + ", more than the data that is left");
        }
        return len;
    }

    /** The bit set in the header {@code flags} of this file. */
    public int flags() { return flags; }

    /**
     * Returns the footer size in bytes (from the footer size hint).
     * Useful for HTTP Range request planning: fetch last 8 bytes to get LAS! + footerSize,
     * then fetch footerSize bytes to parse row group stats before fetching data.
     *
     * @param trailer the last 8 bytes of the file
     * @return footer size, or -1 if not a valid Lastra trailer
     */
    public static int readFooterSize(byte[] trailer) {
        if (trailer.length < 8) return -1;
        int magic = getIntLE(trailer, trailer.length - 8);
        if (magic != Lastra.FOOTER_MAGIC) return -1;
        return getIntLE(trailer, trailer.length - 4);
    }

    public int seriesRowCount() { return seriesRowCount; }
    public int eventsRowCount() { return eventsRowCount; }
    public List<ColumnDescriptor> seriesColumns() { return seriesColumns; }
    public List<ColumnDescriptor> eventColumns() { return eventColumns; }

    public ColumnDescriptor getSeriesColumn(String name) {
        return findColumn(seriesColumns, name);
    }

    public ColumnDescriptor getEventColumn(String name) {
        return findColumn(eventColumns, name);
    }

    /** Returns true if this file contains per-column CRC32 checksums. */
    public boolean hasChecksums() { return hasChecksums; }

    // --- Row group access ---

    /** Number of row groups (1 for files without explicit row groups). */
    public int rowGroupCount() {
        return rowGroupStatsList.isEmpty() ? 1 : rowGroupStatsList.size();
    }

    /** Statistics for a specific row group. Returns null for single-RG files. */
    public RowGroupStats rowGroupStats(int rgIndex) {
        if (rgIndex < 0 || rgIndex >= rowGroupStatsList.size()) return null;
        return rowGroupStatsList.get(rgIndex);
    }

    /** All row group statistics. Empty list for single-RG files. */
    public List<RowGroupStats> rowGroupStats() {
        return Collections.unmodifiableList(rowGroupStatsList);
    }

    /** Read a LONG column from a specific row group. */
    public long[] readRowGroupLong(int rgIndex, String name) {
        if (rowGroupStatsList.isEmpty()) {
            checkFlatRowGroupIndex(rgIndex);
            return readSeriesLong(name);
        }
        checkRowGroupIndex(rgIndex);
        int colIdx = findColumnIndex(seriesColumns, name);
        byte[] colData = extractRgColumn(rgIndex, colIdx, name);
        return decodeLongColumn(colData, rowGroupStatsList.get(rgIndex).rowCount(),
                seriesColumns.get(colIdx).codec(), name);
    }

    /** Read a DOUBLE column from a specific row group. */
    public double[] readRowGroupDouble(int rgIndex, String name) {
        if (rowGroupStatsList.isEmpty()) {
            checkFlatRowGroupIndex(rgIndex);
            return readSeriesDouble(name);
        }
        checkRowGroupIndex(rgIndex);
        int colIdx = findColumnIndex(seriesColumns, name);
        byte[] colData = extractRgColumn(rgIndex, colIdx, name);
        return decodeDoubleColumn(colData, rowGroupStatsList.get(rgIndex).rowCount(),
                seriesColumns.get(colIdx).codec(), name);
    }

    /** Read a BINARY column from a specific row group. */
    public byte[][] readRowGroupBinary(int rgIndex, String name) {
        if (rowGroupStatsList.isEmpty()) {
            checkFlatRowGroupIndex(rgIndex);
            return readSeriesBinary(name);
        }
        checkRowGroupIndex(rgIndex);
        int colIdx = findColumnIndex(seriesColumns, name);
        byte[] colData = extractRgColumn(rgIndex, colIdx, name);
        return decodeBinaryColumn(colData, rowGroupStatsList.get(rgIndex).rowCount(), name);
    }

    // --- Streaming row-group iterator (memory-bounded converter path) ---

    /**
     * Iterate over the file's row groups one at a time. Each {@link RowGroup} decodes
     * its columns lazily on first access; the iterator nulls out the previous group's
     * decoded arrays when advancing, so the caller's heap residency stays bounded to
     * a single row group's worth of decompressed data plus codec scratch buffers.
     *
     * <p>For files without explicit row groups (legacy flat layout), this returns
     * a single-element iterator that emits the whole file as one synthetic row group.
     * In that path the file's full columns are still loaded into heap on access
     * (there is no smaller unit to stream), but the API shape stays uniform for
     * downstream converters.
     *
     * <p>The returned row groups MUST NOT be retained across iterator steps — call
     * {@link Iterator#next()} only after fully consuming the previous group.
     *
     * @return iterator over row groups in file order
     */
    public Iterator<RowGroup> readRowGroups() {
        if (rowGroupStatsList.isEmpty()) {
            return new SingleRowGroupIterator();
        }
        return new MultiRowGroupIterator();
    }

    /** Decode one column from one row group into a fresh long[]. Package-private for {@link RowGroup}. */
    long[] decodeRowGroupLong(int rgIndex, int colIdx) {
        if (rowGroupStatsList.isEmpty()) {
            // Synthetic single-RG path. Reuse the existing full-file decoder.
            String name = seriesColumns.get(colIdx).name();
            return readSeriesLong(name);
        }
        String name = seriesColumns.get(colIdx).name();
        byte[] colData = extractRgColumn(rgIndex, colIdx, name);
        return decodeLongColumn(colData, rowGroupStatsList.get(rgIndex).rowCount(),
                seriesColumns.get(colIdx).codec(), name);
    }

    /** Decode one column from one row group into a fresh double[]. Package-private for {@link RowGroup}. */
    double[] decodeRowGroupDouble(int rgIndex, int colIdx) {
        if (rowGroupStatsList.isEmpty()) {
            String name = seriesColumns.get(colIdx).name();
            return readSeriesDouble(name);
        }
        String name = seriesColumns.get(colIdx).name();
        byte[] colData = extractRgColumn(rgIndex, colIdx, name);
        return decodeDoubleColumn(colData, rowGroupStatsList.get(rgIndex).rowCount(),
                seriesColumns.get(colIdx).codec(), name);
    }

    /** Decode one column from one row group into a fresh byte[][]. Package-private for {@link RowGroup}. */
    byte[][] decodeRowGroupBinary(int rgIndex, int colIdx) {
        if (rowGroupStatsList.isEmpty()) {
            String name = seriesColumns.get(colIdx).name();
            return readSeriesBinary(name);
        }
        String name = seriesColumns.get(colIdx).name();
        byte[] colData = extractRgColumn(rgIndex, colIdx, name);
        return decodeBinaryColumn(colData, rowGroupStatsList.get(rgIndex).rowCount(), name);
    }

    /** Iterator for files with explicit row groups — releases each RG's decoded data on advance. */
    private final class MultiRowGroupIterator implements Iterator<RowGroup> {
        private int next = 0;
        private RowGroup current;

        @Override
        public boolean hasNext() {
            return next < rowGroupStatsList.size();
        }

        @Override
        public RowGroup next() {
            if (!hasNext()) throw new NoSuchElementException();
            if (current != null) current.clear();
            RowGroupStats stats = rowGroupStatsList.get(next);
            current = new RowGroup(LastraReader.this, next, stats.rowCount(),
                    stats.tsMin(), stats.tsMax(), seriesColumns.size());
            next++;
            return current;
        }
    }

    /** Iterator for the flat (no row-groups) layout — emits one synthetic row group. */
    private final class SingleRowGroupIterator implements Iterator<RowGroup> {
        private boolean consumed = false;
        private RowGroup current;

        @Override
        public boolean hasNext() {
            return !consumed;
        }

        @Override
        public RowGroup next() {
            if (consumed) throw new NoSuchElementException();
            consumed = true;
            // Stats unknown without a footer-with-row-groups; pass min/max as Long.MIN/MAX
            // so consumers that gate on them treat the whole file as overlapping any query.
            current = new RowGroup(LastraReader.this, 0, seriesRowCount,
                    Long.MIN_VALUE, Long.MAX_VALUE, seriesColumns.size());
            return current;
        }
    }

    private byte[] extractRgColumn(int rgIndex, int colIdx, String name) {
        int pos = rgColPos.get(rgIndex)[colIdx];
        int len = rgColLen.get(rgIndex)[colIdx];
        byte[] data = new byte[len];
        System.arraycopy(buf.array(), pos, data, 0, len);
        if (hasChecksums && rgIndex < rgColCrcs.size()) {
            int expected = rgColCrcs.get(rgIndex)[colIdx];
            CRC32 crc = new CRC32();
            crc.update(data);
            int actual = (int) crc.getValue();
            if (actual != expected) {
                throw new IllegalStateException(String.format(
                        "CRC32 mismatch on RG %d column '%s': expected 0x%08X, got 0x%08X",
                        rgIndex, name, expected, actual));
            }
        }
        return data;
    }

    // --- Series column readers (read all row groups concatenated) ---

    public long[] readSeriesLong(String name) {
        if (!rowGroupStatsList.isEmpty()) {
            long[] result = new long[seriesRowCount];
            int offset = 0;
            for (int rg = 0; rg < rowGroupStatsList.size(); rg++) {
                long[] chunk = readRowGroupLong(rg, name);
                System.arraycopy(chunk, 0, result, offset, chunk.length);
                offset += chunk.length;
            }
            return result;
        }
        int idx = findColumnIndex(seriesColumns, name);
        byte[] colData = extractAndVerify(seriesDataPos[idx], seriesDataLen[idx], seriesCrcs, idx, name);
        return decodeLongColumn(colData, seriesRowCount, seriesColumns.get(idx).codec(), name);
    }

    public double[] readSeriesDouble(String name) {
        if (!rowGroupStatsList.isEmpty()) {
            double[] result = new double[seriesRowCount];
            int offset = 0;
            for (int rg = 0; rg < rowGroupStatsList.size(); rg++) {
                double[] chunk = readRowGroupDouble(rg, name);
                System.arraycopy(chunk, 0, result, offset, chunk.length);
                offset += chunk.length;
            }
            return result;
        }
        int idx = findColumnIndex(seriesColumns, name);
        byte[] colData = extractAndVerify(seriesDataPos[idx], seriesDataLen[idx], seriesCrcs, idx, name);
        return decodeDoubleColumn(colData, seriesRowCount, seriesColumns.get(idx).codec(), name);
    }

    public byte[][] readSeriesBinary(String name) {
        if (!rowGroupStatsList.isEmpty()) {
            byte[][] result = new byte[seriesRowCount][];
            int offset = 0;
            for (int rg = 0; rg < rowGroupStatsList.size(); rg++) {
                byte[][] chunk = readRowGroupBinary(rg, name);
                System.arraycopy(chunk, 0, result, offset, chunk.length);
                offset += chunk.length;
            }
            return result;
        }
        int idx = findColumnIndex(seriesColumns, name);
        byte[] colData = extractAndVerify(seriesDataPos[idx], seriesDataLen[idx], seriesCrcs, idx, name);
        return decodeBinaryColumn(colData, seriesRowCount, name);
    }

    // --- Event column readers ---

    public long[] readEventLong(String name) {
        int idx = findColumnIndex(eventColumns, name);
        byte[] colData = extractAndVerify(eventDataPos[idx], eventDataLen[idx], eventCrcs, idx, name);
        return decodeLongColumn(colData, eventsRowCount, eventColumns.get(idx).codec(), name);
    }

    public double[] readEventDouble(String name) {
        int idx = findColumnIndex(eventColumns, name);
        byte[] colData = extractAndVerify(eventDataPos[idx], eventDataLen[idx], eventCrcs, idx, name);
        return decodeDoubleColumn(colData, eventsRowCount, eventColumns.get(idx).codec(), name);
    }

    public byte[][] readEventBinary(String name) {
        int idx = findColumnIndex(eventColumns, name);
        byte[] colData = extractAndVerify(eventDataPos[idx], eventDataLen[idx], eventCrcs, idx, name);
        return decodeBinaryColumn(colData, eventsRowCount, name);
    }

    // --- Decoders ---

    private long[] decodeLongColumn(byte[] data, int count, Lastra.Codec codec, String column) {
        if (count == 0) return new long[0];
        long[] values;
        try {
            switch (codec) {
                case DELTA_VARINT: values = DeltaVarintCodec.decode(data, count); break;
                case RAW: values = RawCodec.decodeLongs(data, count); break;
                default: throw new IllegalArgumentException("Unsupported codec for LONG: " + codec);
            }
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            throw corrupt("column '" + column + "' cannot be decoded (" + e + ")");
        }
        checkDecoded(column, values.length, count);
        return values;
    }

    private double[] decodeDoubleColumn(byte[] data, int count, Lastra.Codec codec, String column) {
        if (count == 0) return new double[0];
        double[] values;
        try {
            switch (codec) {
                case ALP: values = new AlpDecompressor().decompress(data); break;
                case GORILLA: values = GorillaCodec.decode(data, count); break;
                case PONGO: values = PongoCodec.decode(data, count); break;
                case RAW: values = RawCodec.decodeDoubles(data, count); break;
                default: throw new IllegalArgumentException("Unsupported codec for DOUBLE: " + codec);
            }
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            throw corrupt("column '" + column + "' cannot be decoded (" + e + ")");
        }
        checkDecoded(column, values.length, count);
        return values;
    }

    private byte[][] decodeBinaryColumn(byte[] data, int count, String column) {
        if (count == 0) return new byte[0][];
        byte[][] values;
        try {
            values = VarlenCodec.decode(data, count);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            throw corrupt("column '" + column + "' cannot be decoded (" + e + ")");
        }
        checkDecoded(column, values.length, count);
        return values;
    }

    private static void checkDecoded(String column, int actual, int expected) {
        if (actual != expected) {
            throw corrupt("column '" + column + "' decodes to " + actual
                    + " values but " + expected + " were declared");
        }
    }

    private void checkRowGroupIndex(int rgIndex) {
        if (rgIndex < 0 || rgIndex >= rowGroupStatsList.size()) {
            throw new IllegalArgumentException("Row group " + rgIndex + " does not exist; the file has "
                    + rowGroupStatsList.size());
        }
    }

    /** A file without row groups is read as one group, number 0. */
    private static void checkFlatRowGroupIndex(int rgIndex) {
        if (rgIndex != 0) {
            throw new IllegalArgumentException("Row group " + rgIndex
                    + " does not exist; the file has 1 (it is stored without row groups)");
        }
    }

    // --- Helpers ---

    private byte[] extractAndVerify(int pos, int len, int[] crcs, int idx, String colName) {
        byte[] data = new byte[len];
        System.arraycopy(buf.array(), pos, data, 0, len);
        if (hasChecksums && idx < crcs.length) {
            CRC32 crc = new CRC32();
            crc.update(data);
            int actual = (int) crc.getValue();
            if (actual != crcs[idx]) {
                throw new IllegalStateException(String.format(
                        "CRC32 mismatch on column '%s': expected 0x%08X, got 0x%08X",
                        colName, crcs[idx], actual));
            }
        }
        return data;
    }

    private List<ColumnDescriptor> readColumnDescriptors(int count) {
        List<ColumnDescriptor> cols = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (buf.remaining() < 4) {
                throw corrupt("column descriptor " + i + " is cut short");
            }
            int codecId = buf.get() & 0xFF;
            int typeId = buf.get() & 0xFF;
            int colFlags = buf.get() & 0xFF;
            int nameLen = buf.get() & 0xFF;
            if (buf.remaining() < nameLen) {
                throw corrupt("the name of column descriptor " + i + " is cut short");
            }
            byte[] nameBytes = new byte[nameLen];
            buf.get(nameBytes);
            String name = new String(nameBytes, StandardCharsets.UTF_8);
            Map<String, String> metadata = Collections.emptyMap();
            if ((colFlags & 0x02) != 0) {
                if (buf.remaining() < 2) {
                    throw corrupt("the metadata length of column '" + name + "' is cut short");
                }
                int metaLen = buf.getShort() & 0xFFFF;
                if (buf.remaining() < metaLen) {
                    throw corrupt("the metadata of column '" + name + "' is cut short");
                }
                byte[] metaBytes = new byte[metaLen];
                buf.get(metaBytes);
                metadata = MetadataCodec.decode(new String(metaBytes, StandardCharsets.UTF_8));
            }
            Lastra.DataType type = Lastra.DataType.fromId(typeId);
            Lastra.Codec codec = Lastra.Codec.fromId(codecId);
            if (!Lastra.isValidCodec(type, codec)) {
                throw corrupt("column '" + name + "' is " + type + " but its codec is " + codec);
            }
            cols.add(new ColumnDescriptor(name, type, codec, metadata));
        }
        return cols;
    }

    private static int findColumnIndex(List<ColumnDescriptor> columns, String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().equals(name)) return i;
        }
        throw new IllegalArgumentException("Column not found: " + name);
    }

    private static ColumnDescriptor findColumn(List<ColumnDescriptor> columns, String name) {
        return columns.get(findColumnIndex(columns, name));
    }

    /**
     * Locate the row-groups footer in a file that was written without the
     * footer-size-hint trailer (lastra-java ≤ 0.8.0 / lastra-convert ≤ 0.12.0).
     *
     * <p>Strategy: walk groups of {@code seriesColCount} length-prefixed
     * columns forward. After every candidate RG boundary, hypothesise that
     * we're just past the data section and check whether the remaining bytes
     * (events + footer) add up to the expected size for the current
     * {@code rgCount}. Footer size is fully determined by
     * {@code rgCount, seriesColCount, eventColCount, hasChecksums}; events
     * are length-prefixed so their total size is also discoverable. The
     * first match is the answer.
     *
     * @return {@code [footerPos, rgCount]}
     */
    private static int[] scanRowGroupsForFooter(byte[] data, int dataOffset,
                                                 int seriesColCount, int eventColCount,
                                                 boolean hasChecksums, int trailerSize) {
        int trailerEnd = data.length - trailerSize;
        int scan = dataOffset;
        int rgCount = 0;

        while (true) {
            // Hypothesis: we have just finished `rgCount` row groups. Try to
            // consume `eventColCount` length-prefixed event columns; if their
            // bytes plus the implied footer size land exactly on trailerEnd,
            // this is the boundary.
            int eventEnd = scan;
            boolean eventsValid = (eventColCount == 0);
            if (eventColCount > 0) {
                eventsValid = true;
                for (int e = 0; e < eventColCount && eventsValid; e++) {
                    if (eventEnd + 4 > trailerEnd) { eventsValid = false; break; }
                    int len = getIntLE(data, eventEnd);
                    if (len < 0 || eventEnd + 4 + len > trailerEnd) {
                        eventsValid = false; break;
                    }
                    eventEnd += 4 + len;
                }
            }
            if (eventsValid && rgCount > 0) {
                int remaining = trailerEnd - eventEnd;
                long expectedFooter = footerSizeFor(rgCount, seriesColCount,
                        eventColCount, hasChecksums);
                if (remaining == expectedFooter) {
                    return new int[]{eventEnd, rgCount};
                }
            }

            if (scan >= trailerEnd) {
                throw new IllegalArgumentException(
                        "Could not locate row-groups footer: scan ran off the data section");
            }
            // Otherwise, try to consume another row group.
            int next = scan;
            for (int c = 0; c < seriesColCount; c++) {
                if (next + 4 > trailerEnd) {
                    throw new IllegalArgumentException(
                            "Truncated row-group data while scanning for footer");
                }
                int len = getIntLE(data, next);
                if (len < 0 || next + 4 + len > trailerEnd) {
                    throw new IllegalArgumentException(
                            "Invalid column length while scanning for footer at byte "
                                    + next + " (rgCount=" + rgCount + ")");
                }
                next += 4 + len;
            }
            scan = next;
            rgCount++;
            if (rgCount > 1_000_000) {
                throw new IllegalArgumentException("Row-group scan exceeded 1M groups");
            }
        }
    }

    /** Total bytes occupied by the row-groups footer for the given parameters. */
    private static long footerSizeFor(long rgCount, long seriesColCount,
                                       long eventColCount, boolean hasChecksums) {
        long rgStats = rgCount * 24;
        long rgCrcs = hasChecksums ? rgCount * seriesColCount * 4 : 0;
        long eventOffsetsBytes = eventColCount * 4;
        long eventCrcsBytes = hasChecksums ? eventColCount * 4 : 0;
        return 4 + rgStats + rgCrcs + eventOffsetsBytes + eventCrcsBytes;
    }

    private static int getIntLE(byte[] data, int pos) {
        return (data[pos] & 0xFF)
                | ((data[pos + 1] & 0xFF) << 8)
                | ((data[pos + 2] & 0xFF) << 16)
                | ((data[pos + 3] & 0xFF) << 24);
    }

    private static long getLongLE(byte[] data, int pos) {
        return (getIntLE(data, pos) & 0xFFFFFFFFL)
                | ((long) getIntLE(data, pos + 4) << 32);
    }
}
