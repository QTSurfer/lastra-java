package com.wualabs.qtsurfer.lastra;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * What the writer promises beyond a plain round trip: the cases that used to produce files the
 * readers could not open, and the calls it now refuses up front.
 */
class LastraWriterBehaviourTest {

    private static long[] ts(int n, long start) {
        long[] v = new long[n];
        for (int i = 0; i < n; i++) v[i] = start + 1000L * i;
        return v;
    }

    private static double[] px(int n) {
        double[] v = new double[n];
        for (int i = 0; i < n; i++) v[i] = (6_500_000 + (i * 37) % 1000) / 100.0;
        return v;
    }

    private static byte[][] text(int n, String prefix) {
        byte[][] v = new byte[n][];
        for (int i = 0; i < n; i++) v[i] = (prefix + i).getBytes(StandardCharsets.UTF_8);
        return v;
    }

    private static ByteBuffer bytes(byte[] file) {
        return ByteBuffer.wrap(file).order(ByteOrder.LITTLE_ENDIAN);
    }

    // --- Regressions: files the 0.8.1 to 0.8.6 writer produced wrongly ----------------------------

    @Test
    void severalRowGroupsWithEventsReadBackWithEveryChecksumVerified() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.setRowGroupSize(1000);
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addSeriesColumn("px", Lastra.DataType.DOUBLE, Lastra.Codec.ALP);
            w.addEventColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addEventColumn("what", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);
            w.writeSeries(2500, ts(2500, 1_700_000_000_000L), px(2500));
            w.writeEvents(3, ts(3, 1_700_000_000_500L), text(3, "e"));
        }
        byte[] file = bos.toByteArray();
        LastraConformanceTest.assertConforms(file);

        LastraReader r = LastraReader.from(file);
        assertThat(r.rowGroupCount()).isEqualTo(3);
        assertThat(r.readEventLong("ts")).containsExactly(ts(3, 1_700_000_000_500L));
        assertThat(new String(r.readEventBinary("what")[2], StandardCharsets.UTF_8)).isEqualTo("e2");
        assertThat(r.readSeriesLong("ts")).containsExactly(ts(2500, 1_700_000_000_000L));
    }

    @Test
    void eventColumnsWithoutEventsLeaveTheHeaderCountsAtZero() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addEventColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addEventColumn("type", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);
            w.writeSeries(10, ts(10, 0));
        }
        byte[] file = bos.toByteArray();
        ByteBuffer bb = bytes(file);
        assertThat(bb.getShort(6) & Lastra.FLAG_HAS_EVENTS).isZero();
        assertThat(bb.getInt(16)).as("events row count").isZero();
        assertThat(bb.getShort(20)).as("events column count").isZero();
        LastraConformanceTest.assertConforms(file);
        LastraReader r = LastraReader.from(file);
        assertThat(r.eventColumns()).isEmpty();
        assertThat(r.eventsRowCount()).isZero();
    }

    @Test
    void aSeriesWithColumnsAndNoRowsIsAReadableFile() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addSeriesColumn("px", Lastra.DataType.DOUBLE, Lastra.Codec.ALP);
            w.addSeriesColumn("g", Lastra.DataType.DOUBLE, Lastra.Codec.GORILLA);
            w.addSeriesColumn("p", Lastra.DataType.DOUBLE, Lastra.Codec.PONGO);
            w.addSeriesColumn("raw", Lastra.DataType.DOUBLE, Lastra.Codec.RAW);
            w.addSeriesColumn("rl", Lastra.DataType.LONG, Lastra.Codec.RAW);
            w.addSeriesColumn("s", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);
            w.addSeriesColumn("z", Lastra.DataType.BINARY, Lastra.Codec.VARLEN_ZSTD);
            w.addSeriesColumn("gz", Lastra.DataType.BINARY, Lastra.Codec.VARLEN_GZIP);
        }
        byte[] file = bos.toByteArray();
        LastraConformanceTest.assertConforms(file);
        LastraReader r = LastraReader.from(file);
        assertThat(r.seriesRowCount()).isZero();
        assertThat(r.seriesColumns()).hasSize(9);
        assertThat(r.readSeriesLong("ts")).isEmpty();
        assertThat(r.readSeriesDouble("px")).isEmpty();
        assertThat(r.readSeriesDouble("g")).isEmpty();
        assertThat(r.readSeriesDouble("p")).isEmpty();
        assertThat(r.readSeriesBinary("z")).isEmpty();
        assertThat(r.rowGroupCount()).isEqualTo(1);
    }

    @Test
    void aWriterWithNothingWrittenStillMakesAFile() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        new LastraWriter(bos).close();
        LastraReader r = LastraReader.from(bos.toByteArray());
        assertThat(r.seriesColumns()).isEmpty();
        assertThat(r.seriesRowCount()).isZero();
    }

    // --- Statistics -------------------------------------------------------------------------------

    @Test
    void groupStatisticsAreTheRealMinimumAndMaximumWhateverTheOrder() throws IOException {
        long[] t = {50, 10, 90, 30, 70, 20, 80, 40};
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.setRowGroupSize(4);
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.writeSeries(8, (Object) t);
        }
        LastraReader r = LastraReader.from(bos.toByteArray());
        assertThat(r.rowGroupStats(0).tsMin()).isEqualTo(10);
        assertThat(r.rowGroupStats(0).tsMax()).isEqualTo(90);
        assertThat(r.rowGroupStats(1).tsMin()).isEqualTo(20);
        assertThat(r.rowGroupStats(1).tsMax()).isEqualTo(80);
    }

    @Test
    void withoutALongColumnTheStatisticsSayUnknown() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.setRowGroupSize(3);
            w.addSeriesColumn("px", Lastra.DataType.DOUBLE, Lastra.Codec.ALP);
            w.writeSeries(7, (Object) px(7));
        }
        LastraReader r = LastraReader.from(bos.toByteArray());
        assertThat(r.rowGroupCount()).isEqualTo(3);
        for (RowGroupStats s : r.rowGroupStats()) {
            assertThat(s.tsMin()).isEqualTo(Long.MIN_VALUE);
            assertThat(s.tsMax()).isEqualTo(Long.MAX_VALUE);
        }
    }

    // --- Several writes ---------------------------------------------------------------------------

    @Test
    void severalWriteSeriesCallsAppendRows() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.setRowGroupSize(100);
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.writeSeries(150, (Object) ts(150, 0));
            w.writeSeries(120, (Object) ts(120, 1_000_000));
        }
        LastraReader r = LastraReader.from(bos.toByteArray());
        assertThat(r.seriesRowCount()).isEqualTo(270);
        assertThat(r.rowGroupCount()).isEqualTo(4);
        long[] all = r.readSeriesLong("ts");
        assertThat(Arrays.copyOfRange(all, 0, 150)).containsExactly(ts(150, 0));
        assertThat(Arrays.copyOfRange(all, 150, 270)).containsExactly(ts(120, 1_000_000));
    }

    @Test
    void aSecondWriteEventsReplacesTheFirst() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addEventColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addEventColumn("type", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);
            w.writeSeries(5, (Object) ts(5, 0));
            w.writeEvents(4, ts(4, 100), text(4, "first-"));
            w.writeEvents(2, ts(2, 900), text(2, "second-"));
        }
        byte[] file = bos.toByteArray();
        LastraConformanceTest.assertConforms(file);
        LastraReader r = LastraReader.from(file);
        assertThat(r.eventsRowCount()).isEqualTo(2);
        assertThat(r.readEventLong("ts")).containsExactly(900, 1900);
        assertThat(new String(r.readEventBinary("type")[1], StandardCharsets.UTF_8)).isEqualTo("second-1");
    }

    @Test
    void closingTwiceWritesTheFileOnce() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        LastraWriter w = new LastraWriter(bos);
        w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
        w.writeSeries(3, (Object) ts(3, 0));
        w.close();
        int size = bos.size();
        w.close();
        assertThat(bos.size()).isEqualTo(size);
        assertThat(LastraReader.from(bos.toByteArray()).seriesRowCount()).isEqualTo(3);
    }

    // --- Metadata ---------------------------------------------------------------------------------

    @Test
    void metadataKeepsTheCallersOrderAndSurvivesColonsAndUnicodeInValues() throws IOException {
        Map<String, String> meta = new LinkedHashMap<>();
        meta.put("zeta", "last alphabetically; first written");
        meta.put("clock", "2026-12-12T10:00:00+01:00");
        meta.put("name", "ñandú ✓ 日本語");
        meta.put("empty", "");
        meta.put("alpha", "a b  c");
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT, meta);
            w.writeSeries(1, (Object) ts(1, 0));
        }
        byte[] file = bos.toByteArray();
        LastraConformanceTest.assertConforms(file);
        Map<String, String> back = LastraReader.from(file).seriesColumns().get(0).metadata();
        assertThat(back).containsExactlyEntriesOf(meta);
    }

    @Test
    void anEmptyMetadataMapWritesNoMetadataBlock() throws IOException {
        ByteArrayOutputStream withMap = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(withMap)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT, new LinkedHashMap<>());
            w.writeSeries(1, (Object) ts(1, 0));
        }
        ByteArrayOutputStream without = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(without)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.writeSeries(1, (Object) ts(1, 0));
        }
        assertThat(withMap.toByteArray()).isEqualTo(without.toByteArray());
    }

    @Test
    void metadataOutsideTheAllowedSubsetIsRefusedWhenTheColumnIsDeclared() {
        String[][] bad = {
            {"k,x", "v"}, {"k:x", "v"}, {"k\"x", "v"}, {"k\\x", "v"}, {"", "v"}, {"k\nx", "v"},
            {"k", "a,b"}, {"k", "a\"b"}, {"k", "a\\b"}, {"k", "line\nbreak"}, {"k", "tab\there"},
            {"k", "\ud800"}, {"\udfff", "v"}
        };
        for (String[] kv : bad) {
            Map<String, String> meta = new LinkedHashMap<>();
            meta.put(kv[0], kv[1]);
            LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
            assertThatThrownBy(() -> w.addSeriesColumn("c", Lastra.DataType.LONG, Lastra.Codec.RAW, meta))
                    .as("metadata %s = %s", kv[0], kv[1])
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("'c'");
        }
    }

    @Test
    void metadataLargerThanTheLengthFieldIsRefused() {
        Map<String, String> meta = new LinkedHashMap<>();
        for (int i = 0; i < 2000; i++) meta.put("key" + i, "0123456789012345678901234567890123456789");
        LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
        assertThatThrownBy(() -> w.addSeriesColumn("c", Lastra.DataType.LONG, Lastra.Codec.RAW, meta))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("65535");
    }

    @Test
    void theMapPassedInIsCopiedSoLaterChangesDoNotReachTheFile() throws IOException {
        Map<String, String> meta = new LinkedHashMap<>();
        meta.put("unit", "ms");
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT, meta);
            meta.put("bad,key", "x");
            w.writeSeries(1, (Object) ts(1, 0));
        }
        assertThat(LastraReader.from(bos.toByteArray()).seriesColumns().get(0).metadata())
                .containsExactly(Map.entry("unit", "ms"));
    }

    // --- Refused calls ----------------------------------------------------------------------------

    @Test
    void nameLimitIs255BytesNotCharacters() {
        LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
        w.addSeriesColumn(repeat("a", 255), Lastra.DataType.LONG, Lastra.Codec.RAW);
        assertThatThrownBy(() -> w.addSeriesColumn(repeat("a", 256), Lastra.DataType.LONG, Lastra.Codec.RAW))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("255");
        // 128 two-byte characters are 256 bytes
        assertThatThrownBy(() -> w.addEventColumn(repeat("ñ", 128), Lastra.DataType.LONG, Lastra.Codec.RAW))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("256");
        w.addEventColumn(repeat("ñ", 127), Lastra.DataType.LONG, Lastra.Codec.RAW);
        assertThatThrownBy(() -> w.addSeriesColumn(null, Lastra.DataType.LONG, Lastra.Codec.RAW))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aCodecThatDoesNotFitTheTypeIsRefused() {
        LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
        assertThatThrownBy(() -> w.addSeriesColumn("c", Lastra.DataType.LONG, Lastra.Codec.ALP))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ALP").hasMessageContaining("'c'");
        assertThatThrownBy(() -> w.addSeriesColumn("c", Lastra.DataType.DOUBLE, Lastra.Codec.DELTA_VARINT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> w.addSeriesColumn("c", Lastra.DataType.BINARY, Lastra.Codec.RAW))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> w.addEventColumn("c", Lastra.DataType.DOUBLE, Lastra.Codec.VARLEN))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> w.addSeriesColumn("c", Lastra.DataType.LONG, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aRowGroupSizeBelowOneIsRefused() {
        LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
        assertThatThrownBy(() -> w.setRowGroupSize(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> w.setRowGroupSize(-5)).isInstanceOf(IllegalArgumentException.class);
        w.setRowGroupSize(1);
    }

    @Test
    void arraysThatDoNotMatchTheColumnsAreRefused() {
        LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
        w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
        w.addSeriesColumn("px", Lastra.DataType.DOUBLE, Lastra.Codec.ALP);
        w.addSeriesColumn("s", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);

        assertThatThrownBy(() -> w.writeSeries(3, ts(3, 0), px(3)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("3 series columns");
        assertThatThrownBy(() -> w.writeSeries(3, px(3), px(3), text(3, "x")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'ts'").hasMessageContaining("long[]");
        assertThatThrownBy(() -> w.writeSeries(3, ts(3, 0), ts(3, 0), text(3, "x")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'px'");
        assertThatThrownBy(() -> w.writeSeries(3, ts(3, 0), px(3), null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'s'");
        assertThatThrownBy(() -> w.writeSeries(5, ts(5, 0), px(4), text(5, "x")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'px'").hasMessageContaining("4");
        assertThatThrownBy(() -> w.writeSeries(-1, ts(3, 0), px(3), text(3, "x")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> w.writeEvents(1, ts(1, 0)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("event");
    }

    @Test
    void anArrayLongerThanTheRowCountIsFineAndOnlyTheRowsAreWritten() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.writeSeries(3, (Object) ts(10, 0));
        }
        assertThat(LastraReader.from(bos.toByteArray()).readSeriesLong("ts")).containsExactly(0, 1000, 2000);
    }

    @Test
    void aClosedWriterRefusesFurtherCalls() throws IOException {
        LastraWriter w = new LastraWriter(new ByteArrayOutputStream());
        w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
        w.close();
        assertThatThrownBy(() -> w.writeSeries(1, (Object) ts(1, 0))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> w.addSeriesColumn("x", Lastra.DataType.LONG, Lastra.Codec.RAW))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> w.writeEvents(0)).isInstanceOf(IllegalStateException.class);
    }

    // --- Reader limits ----------------------------------------------------------------------------

    @Test
    void theRowLimitStopsAFileThatDeclaresMoreRows() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.writeSeries(100, (Object) ts(100, 0));
        }
        byte[] file = bos.toByteArray();
        assertThat(LastraReader.from(file, 100).seriesRowCount()).isEqualTo(100);
        assertThatThrownBy(() -> LastraReader.from(file, 99))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("100").hasMessageContaining("99");
        assertThatThrownBy(() -> LastraReader.from(new java.io.ByteArrayInputStream(file), 99))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LastraReader.from(ByteBuffer.wrap(file), 99))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aHeaderThatClaimsABillionRowsIsRefusedBeforeAnyAllocationWhenALimitIsSet() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.RAW);
            w.writeSeries(2, (Object) ts(2, 0));
        }
        byte[] file = bos.toByteArray();
        bytes(file).putInt(8, 1_000_000_000);
        assertThatThrownBy(() -> LastraReader.from(file, 1_000_000))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void flagsAreReadableFromTheReader() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.setRowGroupSize(2);
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.writeSeries(5, (Object) ts(5, 0));
        }
        assertThat(LastraReader.from(bos.toByteArray()).flags())
                .isEqualTo(Lastra.FLAG_HAS_FOOTER | Lastra.FLAG_HAS_CHECKSUMS | Lastra.FLAG_HAS_ROW_GROUPS);
    }

    @Test
    void readingARowGroupOfAFlatFileReturnsTheWholeSeriesAsGroupZero() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT);
            w.addSeriesColumn("px", Lastra.DataType.DOUBLE, Lastra.Codec.ALP);
            w.addSeriesColumn("s", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);
            w.writeSeries(5, ts(5, 0), px(5), text(5, "s"));
        }
        LastraReader r = LastraReader.from(bos.toByteArray());
        assertThat(r.readRowGroupLong(0, "ts")).containsExactly(ts(5, 0));
        assertThat(r.readRowGroupDouble(0, "px")).containsExactly(px(5));
        assertThat(r.readRowGroupBinary(0, "s").length).isEqualTo(5);
        assertThatThrownBy(() -> r.readRowGroupLong(1, "ts")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> r.readRowGroupLong(-1, "ts")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aCorruptedColumnIsReportedAsAChecksumError() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.addSeriesColumn("px", Lastra.DataType.DOUBLE, Lastra.Codec.RAW);
            w.writeSeries(4, (Object) px(4));
        }
        byte[] file = bos.toByteArray();
        file[22 + 4 + 2 + 4 + 5] ^= 0x01; // inside the column bytes
        LastraReader r = LastraReader.from(file);
        assertThatThrownBy(() -> r.readSeriesDouble("px")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("CRC32");
    }

    private static String repeat(String s, int n) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < n; i++) sb.append(s);
        return sb.toString();
    }
}
