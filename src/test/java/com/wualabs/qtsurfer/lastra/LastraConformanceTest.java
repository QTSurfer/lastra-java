package com.wualabs.qtsurfer.lastra;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Checks what the writer produces against FORMAT.md, with a parser that shares no code with
 * {@link LastraReader}: header, descriptors, framing, footer layout, offsets, checksums and row
 * group entries are recomputed from the bytes alone. A writer and a reader that agree with each
 * other but not with the document would pass every round-trip test and fail here.
 */
class LastraConformanceTest {

    private static final int MAGIC = 0x4C415354;
    private static final int FOOTER_MAGIC = 0x4C415321;

    static Stream<LastraCorpus.Spec> writtenScenarios() {
        // the scenarios the writer produces itself (derived ones are hand-edited bytes)
        return LastraCorpus.scenarios().stream().filter(s -> s.variant == LastraCorpus.Variant.NONE);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("writtenScenarios")
    void corpusFilesFollowTheDocument(LastraCorpus.Spec spec) throws IOException {
        assertConforms(LastraCorpus.build(spec));
    }

    /** Random shapes: column mixes, sizes around the group boundaries, with and without events. */
    @Test
    void randomShapesFollowTheDocumentAndRoundTrip() throws IOException {
        Random rnd = new Random(20261212L);
        int[] sizes = {0, 1, 2, 3, 7, 100, 999, 1000, 1001, 2047, 2048, 2049, 4095, 4096, 4097, 9000};
        for (int round = 0; round < 80; round++) {
            int rows = sizes[rnd.nextInt(sizes.length)];
            int groupSize = rnd.nextInt(4) == 0 ? LastraWriter.DEFAULT_ROW_GROUP_SIZE : 1 + rnd.nextInt(3000);
            int eventRows = rnd.nextInt(3) == 0 ? 0 : rnd.nextInt(30);
            Shape shape = Shape.random(rnd, rows, eventRows, round % 5 == 0);
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (LastraWriter w = new LastraWriter(bos)) {
                w.setRowGroupSize(groupSize);
                for (Shape.Col c : shape.series) w.addSeriesColumn(c.name, c.type, c.codec);
                for (Shape.Col c : shape.events) w.addEventColumn(c.name, c.type, c.codec);
                if (!shape.series.isEmpty()) w.writeSeries(rows, shape.seriesData());
                if (!shape.events.isEmpty()) w.writeEvents(eventRows, shape.eventData());
            }
            byte[] file = bos.toByteArray();
            String at = "round " + round + " rows=" + rows + " group=" + groupSize + " events=" + eventRows;
            assertConforms(file);

            LastraReader r = LastraReader.from(file);
            assertThat(r.seriesRowCount()).as(at).isEqualTo(shape.series.isEmpty() ? 0 : rows);
            for (Shape.Col c : shape.series) shape.assertSeries(r, c, at);
            boolean hasEvents = !shape.events.isEmpty() && eventRows > 0;
            assertThat(r.eventsRowCount()).as(at).isEqualTo(hasEvents ? eventRows : 0);
            if (hasEvents) for (Shape.Col c : shape.events) shape.assertEvents(r, c, at);
        }
    }

    // ------------------------------------------------------------------------------------------

    /** A random set of columns and the data to write. */
    static final class Shape {
        static final class Col {
            final String name;
            final Lastra.DataType type;
            final Lastra.Codec codec;
            Object data;
            Col(String name, Lastra.DataType type, Lastra.Codec codec) {
                this.name = name; this.type = type; this.codec = codec;
            }
        }

        final List<Col> series = new ArrayList<>();
        final List<Col> events = new ArrayList<>();

        static Shape random(Random rnd, int rows, int eventRows, boolean timestampFirst) {
            Shape s = new Shape();
            int sc = rnd.nextInt(6);
            for (int i = 0; i < sc; i++) {
                s.series.add(randomCol(rnd, "s" + i, rows, timestampFirst && i == 0));
            }
            int ec = rnd.nextInt(4);
            for (int i = 0; i < ec; i++) {
                s.events.add(randomCol(rnd, "e" + i, eventRows, false));
            }
            return s;
        }

        private static Col randomCol(Random rnd, String name, int rows, boolean timestamps) {
            Lastra.DataType type = timestamps ? Lastra.DataType.LONG : Lastra.DataType.values()[rnd.nextInt(3)];
            Lastra.Codec codec;
            switch (type) {
                case LONG:
                    codec = timestamps || rnd.nextBoolean() ? Lastra.Codec.DELTA_VARINT : Lastra.Codec.RAW;
                    break;
                case DOUBLE: {
                    Lastra.Codec[] options = {Lastra.Codec.RAW, Lastra.Codec.ALP, Lastra.Codec.GORILLA, Lastra.Codec.PONGO};
                    codec = options[rnd.nextInt(options.length)];
                    break;
                }
                default: {
                    Lastra.Codec[] options = {Lastra.Codec.VARLEN, Lastra.Codec.VARLEN_ZSTD, Lastra.Codec.VARLEN_GZIP};
                    codec = options[rnd.nextInt(options.length)];
                    break;
                }
            }
            Col c = new Col(name, type, codec);
            switch (type) {
                case LONG: {
                    long[] v = new long[rows];
                    long t = 1_700_000_000_000L + rnd.nextInt(1000);
                    boolean ordered = timestamps || rnd.nextBoolean();
                    for (int i = 0; i < rows; i++) {
                        t += ordered ? 1 + rnd.nextInt(2000) : rnd.nextInt(2_000_000) - 1_000_000;
                        v[i] = t;
                    }
                    c.data = v;
                    break;
                }
                case DOUBLE: {
                    double[] v = new double[rows];
                    for (int i = 0; i < rows; i++) v[i] = (rnd.nextInt(2_000_000) - 1_000_000) / 100.0;
                    c.data = v;
                    break;
                }
                default: {
                    byte[][] v = new byte[rows][];
                    for (int i = 0; i < rows; i++) {
                        int k = rnd.nextInt(10);
                        v[i] = k == 0 ? null : (k == 1 ? new byte[0] : ("v" + rnd.nextInt(5000)).getBytes(StandardCharsets.UTF_8));
                    }
                    c.data = v;
                    break;
                }
            }
            return c;
        }

        Object[] seriesData() { return series.stream().map(c -> c.data).toArray(); }
        Object[] eventData() { return events.stream().map(c -> c.data).toArray(); }

        void assertSeries(LastraReader r, Col c, String at) {
            switch (c.type) {
                case LONG: assertThat(r.readSeriesLong(c.name)).as(at + " " + c.name).isEqualTo(c.data); break;
                case DOUBLE: assertThat(r.readSeriesDouble(c.name)).as(at + " " + c.name).isEqualTo(c.data); break;
                default: assertThat(r.readSeriesBinary(c.name)).as(at + " " + c.name).isEqualTo(c.data); break;
            }
        }

        void assertEvents(LastraReader r, Col c, String at) {
            switch (c.type) {
                case LONG: assertThat(r.readEventLong(c.name)).as(at + " " + c.name).isEqualTo(c.data); break;
                case DOUBLE: assertThat(r.readEventDouble(c.name)).as(at + " " + c.name).isEqualTo(c.data); break;
                default: assertThat(r.readEventBinary(c.name)).as(at + " " + c.name).isEqualTo(c.data); break;
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // The document, as code
    // ------------------------------------------------------------------------------------------

    static void assertConforms(byte[] file) {
        ByteBuffer bb = ByteBuffer.wrap(file).order(ByteOrder.LITTLE_ENDIAN);

        // Header
        assertThat(bb.getInt(0)).as("magic").isEqualTo(MAGIC);
        assertThat(bb.getShort(4) & 0xFFFF).as("version").isEqualTo(1);
        int flags = bb.getShort(6) & 0xFFFF;
        long seriesRows = bb.getInt(8) & 0xFFFFFFFFL;
        int seriesCols = bb.getInt(12);
        long eventRows = bb.getInt(16) & 0xFFFFFFFFL;
        int eventCols = bb.getShort(20) & 0xFFFF;
        boolean hasEvents = (flags & 1) != 0;
        boolean hasFooter = (flags & 2) != 0;
        boolean hasChecksums = (flags & 4) != 0;
        boolean hasRowGroups = (flags & 8) != 0;
        assertThat(flags & 0xFFF0).as("reserved flag bits").isZero();
        assertThat(hasFooter).as("footer flag").isTrue();
        assertThat(hasChecksums).as("checksum flag").isTrue();
        if (!hasEvents) {
            assertThat(eventRows).as("event rows without the events flag").isZero();
            assertThat(eventCols).as("event columns without the events flag").isZero();
            eventCols = 0;
        }

        // Descriptors
        int pos = 22;
        List<String> names = new ArrayList<>();
        List<Integer> types = new ArrayList<>();
        for (int i = 0; i < seriesCols + eventCols; i++) {
            int codec = file[pos] & 0xFF;
            int type = file[pos + 1] & 0xFF;
            int colFlags = file[pos + 2] & 0xFF;
            int nameLen = file[pos + 3] & 0xFF;
            assertThat(colFlags & ~0x02).as("reserved colFlags bits").isZero();
            names.add(new String(file, pos + 4, nameLen, StandardCharsets.UTF_8));
            types.add(type);
            assertThat(validCodec(type, codec)).as("codec " + codec + " for type " + type).isTrue();
            pos += 4 + nameLen;
            if ((colFlags & 0x02) != 0) {
                int metaLen = bb.getShort(pos) & 0xFFFF;
                String json = new String(file, pos + 2, metaLen, StandardCharsets.UTF_8);
                assertThat(json).startsWith("{").endsWith("}");
                pos += 2 + metaLen;
            }
        }
        int dataStart = pos;

        // Trailer
        assertThat(bb.getInt(file.length - 8)).as("footer magic").isEqualTo(FOOTER_MAGIC);
        int footerSize = bb.getInt(file.length - 4);
        int footerStart = file.length - 8 - footerSize;
        assertThat(footerStart).as("footer start").isGreaterThanOrEqualTo(dataStart);

        // Row groups the footer announces
        int rgCount = hasRowGroups ? bb.getInt(footerStart) : 1;
        if (seriesCols == 0) rgCount = 0;
        if (hasRowGroups) assertThat(rgCount).as("row-group count").isGreaterThan(1);

        // Walk the data section by framing alone
        int p = dataStart;
        List<int[]> seriesFrames = new ArrayList<>(); // per column, per group: {offsetFromDataStart, crc}
        int[][][] frames = new int[Math.max(rgCount, 0)][seriesCols][];
        for (int g = 0; g < rgCount; g++) {
            for (int c = 0; c < seriesCols; c++) {
                int len = bb.getInt(p);
                assertThat(len).as("frame length").isGreaterThanOrEqualTo(0);
                frames[g][c] = new int[] {p - dataStart, crc(file, p + 4, len)};
                p += 4 + len;
            }
        }
        int[][] eventFrames = new int[eventCols][];
        for (int c = 0; c < eventCols; c++) {
            int len = bb.getInt(p);
            assertThat(len).as("event frame length").isGreaterThanOrEqualTo(0);
            eventFrames[c] = new int[] {p - dataStart, crc(file, p + 4, len)};
            p += 4 + len;
        }
        assertThat(p).as("the column data ends where the footer starts").isEqualTo(footerStart);

        // Footer
        int fp = footerStart;
        if (hasRowGroups) {
            assertThat(footerSize).as("multi-group footer size")
                    .isEqualTo(4 + 24 * rgCount + 4 * rgCount * seriesCols + 8 * eventCols);
            fp += 4;
            long rowSum = 0;
            int[] groupRows = new int[rgCount];
            long[][] stats = new long[rgCount][2];
            for (int g = 0; g < rgCount; g++) {
                assertThat(bb.getInt(fp)).as("group " + g + " offset").isEqualTo(frames[g][0][0]);
                groupRows[g] = bb.getInt(fp + 4);
                assertThat(groupRows[g]).as("group " + g + " rows").isPositive();
                stats[g][0] = bb.getLong(fp + 8);
                stats[g][1] = bb.getLong(fp + 16);
                rowSum += groupRows[g];
                fp += 24;
            }
            assertThat(rowSum).as("sum of group rows").isEqualTo(seriesRows);
            for (int g = 0; g < rgCount; g++) {
                for (int c = 0; c < seriesCols; c++) {
                    assertThat(bb.getInt(fp)).as("crc of group " + g + " column " + c).isEqualTo(frames[g][c][1]);
                    fp += 4;
                }
            }
            for (int c = 0; c < eventCols; c++) {
                assertThat(bb.getInt(fp)).as("event offset " + c).isEqualTo(eventFrames[c][0]);
                fp += 4;
            }
            for (int c = 0; c < eventCols; c++) {
                assertThat(bb.getInt(fp)).as("event crc " + c).isEqualTo(eventFrames[c][1]);
                fp += 4;
            }
            assertGroupStats(file, flags, names, types, seriesCols, rgCount, groupRows, stats);
        } else {
            assertThat(footerSize).as("flat footer size").isEqualTo(8 * (seriesCols + eventCols));
            // series offsets, event offsets, series CRCs, event CRCs
            for (int c = 0; c < seriesCols; c++) {
                assertThat(bb.getInt(fp)).as("series offset " + c).isEqualTo(frames[0][c][0]);
                fp += 4;
            }
            for (int c = 0; c < eventCols; c++) {
                assertThat(bb.getInt(fp)).as("event offset " + c).isEqualTo(eventFrames[c][0]);
                fp += 4;
            }
            for (int c = 0; c < seriesCols; c++) {
                assertThat(bb.getInt(fp)).as("series crc " + c).isEqualTo(frames[0][c][1]);
                fp += 4;
            }
            for (int c = 0; c < eventCols; c++) {
                assertThat(bb.getInt(fp)).as("event crc " + c).isEqualTo(eventFrames[c][1]);
                fp += 4;
            }
        }
        assertThat(fp).as("the footer is read to its end").isEqualTo(file.length - 8);
        if (seriesCols > 0 && seriesRows == 0) {
            assertThat(hasRowGroups).as("a series without rows is stored flat").isFalse();
        }
        assertThat(seriesFrames).isEmpty();
    }

    /** The statistics of a group are the real minimum and maximum of the first LONG column. */
    private static void assertGroupStats(byte[] file, int flags, List<String> names, List<Integer> types,
                                         int seriesCols, int rgCount, int[] groupRows, long[][] stats) {
        int firstLong = -1;
        for (int c = 0; c < seriesCols; c++) {
            if (types.get(c) == Lastra.DataType.LONG.id) { firstLong = c; break; }
        }
        LastraReader r = LastraReader.from(file);
        for (int g = 0; g < rgCount; g++) {
            long min = Long.MIN_VALUE, max = Long.MAX_VALUE;
            if (firstLong >= 0) {
                long[] v = r.readRowGroupLong(g, names.get(firstLong));
                assertThat(v).hasSize(groupRows[g]);
                min = Arrays.stream(v).min().getAsLong();
                max = Arrays.stream(v).max().getAsLong();
            }
            assertThat(stats[g][0]).as("tsMin of group " + g).isEqualTo(min);
            assertThat(stats[g][1]).as("tsMax of group " + g).isEqualTo(max);
        }
    }

    /** Codec ids per FORMAT.md: 0 RAW, 1 DELTA_VARINT, 2 ALP, 3 VARLEN, 4 VARLEN_ZSTD, 5 VARLEN_GZIP, 6 GORILLA, 7 PONGO. */
    private static boolean validCodec(int type, int codec) {
        switch (type) {
            case 0: return codec == 0 || codec == 1;                          // LONG
            case 1: return codec == 0 || codec == 2 || codec == 6 || codec == 7; // DOUBLE
            case 2: return codec >= 3 && codec <= 5;                           // BINARY
            default: return false;
        }
    }

    private static int crc(byte[] b, int off, int len) {
        CRC32 crc = new CRC32();
        crc.update(b, off, len);
        return (int) crc.getValue();
    }
}
