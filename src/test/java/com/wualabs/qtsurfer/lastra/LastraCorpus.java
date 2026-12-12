package com.wualabs.qtsurfer.lastra;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The shared test corpus of the Lastra format: a catalogue of small files that exercise every
 * layout the format has, plus a manifest that says what each one holds.
 *
 * <p>The files are written by this class (the canonical writer) and committed under
 * {@code src/test/resources/corpus}; {@code lastra-py} and {@code lastra-ts} copy them and read
 * every one against the manifest. The data of each column comes from a deterministic generator
 * ({@link G}) described in the manifest, so another implementation can rebuild the same input and
 * compare its writer's bytes with these files.
 *
 * <p>Every number the manifest holds that can exceed 2^53 is written as a string.
 */
final class LastraCorpus {

    private LastraCorpus() {}

    // ------------------------------------------------------------------------------------------
    // Data generators
    // ------------------------------------------------------------------------------------------

    /** A deterministic column of values: {@code value(i)} depends only on the row index. */
    static final class G {
        final String kind;
        final long[] p;
        final String text;

        private G(String kind, String text, long... p) {
            this.kind = kind;
            this.text = text;
            this.p = p;
        }

        /** LONG: {@code base + step * i}. */
        static G seq(long base, long step) { return new G("seq", null, base, step); }

        /** LONG: {@code base + ((i * mul) % mod) * step}: a permutation-like, unsorted series. */
        static G scramble(long base, long step, long mul, long mod) {
            return new G("scramble", null, base, step, mul, mod);
        }

        /** DOUBLE: {@code (base + (i * mul) % mod) / div}, exact in every language. */
        static G decimal(long base, long mul, long mod, long div) {
            return new G("decimal", null, base, mul, mod, div);
        }

        /**
         * BINARY: {@code prefix + i} in UTF-8; {@code null} when {@code nullEvery > 0 && i %
         * nullEvery == nullAt}, else empty when {@code emptyEvery > 0 && i % emptyEvery == emptyAt}.
         */
        static G text(String prefix, long nullEvery, long nullAt, long emptyEvery, long emptyAt) {
            return new G("text", prefix, nullEvery, nullAt, emptyEvery, emptyAt);
        }

        /** LONG: the given values (the column has exactly that many rows). */
        static G longs(long... values) { return new G("longs", null, values); }

        /** DOUBLE: the given IEEE 754 bit patterns. */
        static G doubleBits(long... bits) { return new G("doubleBits", null, bits); }

        long[] longs(int start, int n) {
            long[] out = new long[n];
            for (int k = 0; k < n; k++) {
                long i = start + k;
                switch (kind) {
                    case "seq": out[k] = p[0] + p[1] * i; break;
                    case "scramble": out[k] = p[0] + ((i * p[2]) % p[3]) * p[1]; break;
                    case "longs": out[k] = p[(int) i]; break;
                    default: throw new IllegalStateException(kind + " is not a LONG generator");
                }
            }
            return out;
        }

        double[] doubles(int start, int n) {
            double[] out = new double[n];
            for (int k = 0; k < n; k++) {
                long i = start + k;
                switch (kind) {
                    case "decimal": out[k] = (double) (p[0] + (i * p[1]) % p[2]) / (double) p[3]; break;
                    case "doubleBits": out[k] = Double.longBitsToDouble(p[(int) i]); break;
                    default: throw new IllegalStateException(kind + " is not a DOUBLE generator");
                }
            }
            return out;
        }

        byte[][] binary(int start, int n) {
            byte[][] out = new byte[n][];
            for (int k = 0; k < n; k++) {
                long i = start + k;
                if (p[0] > 0 && i % p[0] == p[1]) {
                    out[k] = null;
                } else if (p[2] > 0 && i % p[2] == p[3]) {
                    out[k] = new byte[0];
                } else {
                    out[k] = (text + i).getBytes(StandardCharsets.UTF_8);
                }
            }
            return out;
        }

        String json() {
            StringBuilder sb = new StringBuilder("{\"kind\":").append(str(kind));
            if (text != null) sb.append(",\"prefix\":").append(str(text));
            sb.append(",\"p\":[");
            for (int i = 0; i < p.length; i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(p[i]).append('"');
            }
            return sb.append("]}").toString();
        }
    }

    static final class Col {
        final String name;
        final Lastra.DataType type;
        final Lastra.Codec codec;
        final Map<String, String> meta;
        final G gen;

        Col(String name, Lastra.DataType type, Lastra.Codec codec, Map<String, String> meta, G gen) {
            this.name = name;
            this.type = type;
            this.codec = codec;
            this.meta = meta;
            this.gen = gen;
        }
    }

    // ------------------------------------------------------------------------------------------
    // Scenarios
    // ------------------------------------------------------------------------------------------

    /** How a scenario's bytes are derived from another scenario's. */
    enum Variant {
        NONE,
        /** Footer without the size hint: the file ends with FOOTER_MAGIC alone. */
        LEGACY_TRAILER,
        /** The footer of lastra-java 0.8.1 to 0.8.6: no event entries in a row-group footer. */
        OLD_WRITER_EVENT_FOOTER,
        /** A series with columns and no rows as older writers left it: no data, no footer entries. */
        OLD_WRITER_ZERO_ROWS,
        /** The header of lastra-java 0.8.1 to 0.8.6 for declared but unwritten events: column count set, flag off. */
        OLD_WRITER_EVENT_COUNTS,
        /** Reserved header flag bits and reserved colFlags bits set: readers must ignore them. */
        RESERVED_BITS
    }

    static final class Spec {
        final String name;
        final String description;
        /** Another writer must produce exactly these bytes. */
        boolean byteExact = true;
        /** This writer produces the same bytes on every run and library version. */
        boolean deterministic = true;
        int rowGroupSize = LastraWriter.DEFAULT_ROW_GROUP_SIZE;
        int rows;
        int chunks = 1;
        final List<Col> series = new ArrayList<>();
        final List<Col> events = new ArrayList<>();
        int eventRows;
        boolean writeEvents = true;
        Variant variant = Variant.NONE;
        Spec base; // for a derived scenario

        Spec(String name, String description) {
            this.name = name;
            this.description = description;
        }

        Spec rows(int rows) { this.rows = rows; return this; }
        Spec rowGroupSize(int size) { this.rowGroupSize = size; return this; }
        Spec chunks(int chunks) { this.chunks = chunks; return this; }
        Spec series(Col... cols) { series.addAll(Arrays.asList(cols)); return this; }
        Spec events(int rows, Col... cols) { eventRows = rows; events.addAll(Arrays.asList(cols)); return this; }
        Spec noEventData() { writeEvents = false; return this; }
        Spec notByteExact() { byteExact = false; deterministic = false; return this; }

        boolean hasEvents() { return !events.isEmpty() && eventRows > 0 && writeEvents; }
    }

    private static Map<String, String> meta(String... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put(kv[i], kv[i + 1]);
        return m;
    }

    private static final Map<String, String> NONE = new LinkedHashMap<>();

    private static Col col(String name, Lastra.DataType t, Lastra.Codec c, G g) {
        return new Col(name, t, c, NONE, g);
    }

    private static Col col(String name, Lastra.DataType t, Lastra.Codec c, Map<String, String> m, G g) {
        return new Col(name, t, c, m, g);
    }

    private static Col ts() {
        return col("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT, G.seq(1_700_000_000_000L, 1000));
    }

    private static Col price() {
        return col("price", Lastra.DataType.DOUBLE, Lastra.Codec.ALP, G.decimal(6_500_000, 37, 1000, 100));
    }

    private static Col vol() {
        return col("vol", Lastra.DataType.DOUBLE, Lastra.Codec.PONGO, G.decimal(0, 13, 500, 10));
    }

    private static Col mid() {
        return col("mid", Lastra.DataType.DOUBLE, Lastra.Codec.GORILLA, G.decimal(6_500_000, 11, 700, 100));
    }

    private static Col rawLong() {
        return col("rawl", Lastra.DataType.LONG, Lastra.Codec.RAW, G.scramble(-5_000, 7, 31, 97));
    }

    private static Col rawDouble() {
        return col("rawd", Lastra.DataType.DOUBLE, Lastra.Codec.RAW, G.decimal(-250_000, 17, 999, 1000));
    }

    private static Col note() {
        return col("note", Lastra.DataType.BINARY, Lastra.Codec.VARLEN, G.text("tick-", 0, 0, 0, 0));
    }

    private static Col[] allCodecs() {
        return new Col[] {ts(), price(), vol(), mid(), rawLong(), rawDouble(), note()};
    }

    private static Col[] eventCols() {
        return new Col[] {
            col("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT, G.seq(1_700_000_100_000L, 5000)),
            col("type", Lastra.DataType.BINARY, Lastra.Codec.VARLEN, G.text("EVT-", 0, 0, 0, 0)),
            col("price", Lastra.DataType.DOUBLE, Lastra.Codec.ALP, G.decimal(6_400_000, 29, 500, 100)),
            col("qty", Lastra.DataType.DOUBLE, Lastra.Codec.RAW, G.decimal(1, 3, 40, 8))
        };
    }

    /** The scenarios, in manifest order. Derived ones come after the scenario they derive from. */
    static List<Spec> scenarios() {
        List<Spec> all = new ArrayList<>();

        Spec flat = new Spec("flat-series", "100 rows, every codec, one row group (flat layout)")
                .rows(100).series(allCodecs());
        all.add(flat);
        all.add(new Spec("row-groups", "10000 rows in row groups of 3600 (3 groups)")
                .rows(10_000).rowGroupSize(3600).series(allCodecs()));
        all.add(new Spec("chunked-writes", "9000 rows written by three writeSeries calls, groups of 2048")
                .rows(9000).chunks(3).rowGroupSize(2048).series(ts(), price(), note()));
        all.add(new Spec("rows-at-group-size", "exactly one full group of 4096 rows: flat")
                .rows(4096).series(ts(), price(), vol()));
        all.add(new Spec("rows-group-size-plus-one", "4097 rows: two groups, the second with a single row")
                .rows(4097).series(ts(), price(), vol()));
        all.add(new Spec("single-row", "one row").rows(1).series(allCodecs()));

        all.add(new Spec("events-flat", "500 series rows and 5 events, flat layout")
                .rows(500).series(ts(), price()).events(5, eventCols()));
        Spec eventsRg = new Spec("events-row-groups",
                "9000 series rows in groups of 4096 and 7 events: the footer carries event entries")
                .rows(9000).rowGroupSize(4096).series(ts(), price(), vol()).events(7, eventCols());
        all.add(eventsRg);
        all.add(new Spec("events-declared-no-rows",
                "event columns declared, no events written: no flag, zero counts, no event entries")
                .rows(50).series(ts(), price())
                .events(5, col("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT, G.seq(1, 1)),
                        col("type", Lastra.DataType.BINARY, Lastra.Codec.VARLEN, G.text("E", 0, 0, 0, 0)))
                .noEventData());
        Spec zero = new Spec("zero-rows", "series columns and no rows").rows(0)
                .series(ts(), price(), note());
        all.add(zero);
        all.add(new Spec("zero-rows-with-events", "no series rows, 3 events")
                .rows(0).series(ts(), price()).events(3, eventCols()));
        all.add(new Spec("events-only", "no series columns, 4 events").rows(0).events(4, eventCols()));

        all.add(new Spec("unsorted-timestamps",
                "6000 rows, timestamps not in order, groups of 2048: statistics are real minimum and maximum")
                .rows(6000).rowGroupSize(2048)
                .series(col("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT,
                        G.scramble(1_700_000_000_000L, 1000, 7919, 6000)), price()));
        all.add(new Spec("no-long-column", "no LONG column: statistics are unknown (min and max of long)")
                .rows(5000).rowGroupSize(2048).series(price(), note()));
        all.add(new Spec("metadata",
                "column metadata: a colon in a value, non-ASCII text, an empty map, a 255-byte name, event metadata")
                .rows(20)
                .series(col("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT,
                                meta("unit", "ms", "clock", "2026-12-12T10:00:00"), G.seq(1_700_000_000_000L, 1000)),
                        col("price", Lastra.DataType.DOUBLE, Lastra.Codec.ALP,
                                meta("note", "ñandú-ç ✓", "k", "v"), G.decimal(6_500_000, 37, 1000, 100)),
                        col("vol", Lastra.DataType.DOUBLE, Lastra.Codec.PONGO, NONE, G.decimal(0, 13, 500, 10)),
                        col(repeat('c', 255), Lastra.DataType.DOUBLE, Lastra.Codec.RAW, NONE,
                                G.decimal(1, 1, 7, 2)))
                .events(2, col("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT,
                                meta("unit", "ms"), G.seq(1_700_000_000_500L, 10)),
                        col("type", Lastra.DataType.BINARY, Lastra.Codec.VARLEN, G.text("E", 0, 0, 0, 0))));
        all.add(new Spec("varlen-compressed",
                "ZSTD and GZIP binary columns: values decode the same in every library, bytes may differ")
                .rows(300).notByteExact()
                .series(ts(),
                        col("zs", Lastra.DataType.BINARY, Lastra.Codec.VARLEN_ZSTD,
                                G.text("zstd-record-", 5, 2, 0, 0)),
                        col("gz", Lastra.DataType.BINARY, Lastra.Codec.VARLEN_GZIP,
                                G.text("gzip-record-", 0, 0, 4, 1))));
        all.add(new Spec("binary-nulls", "BINARY with nulls and empty values")
                .rows(40).series(ts(), col("n", Lastra.DataType.BINARY, Lastra.Codec.VARLEN,
                        G.text("n-", 3, 1, 5, 0))));
        all.add(new Spec("nanosecond-timestamps", "nanosecond timestamps, above 2^53")
                .rows(200).series(col("ns", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT,
                                G.seq(1_711_152_000_000_000_000L, 1_000_000_000L)),
                        col("raw", Lastra.DataType.LONG, Lastra.Codec.RAW,
                                G.seq(-1_711_152_000_000_000_000L, 999_999_937L))));
        long nan = 0x7ff8000000000000L;
        long[] doubleBits = {
            Double.doubleToRawLongBits(0.0), Double.doubleToRawLongBits(-0.0),
            Double.doubleToRawLongBits(1.0), Double.doubleToRawLongBits(-1.0),
            Double.doubleToRawLongBits(Double.MAX_VALUE), Double.doubleToRawLongBits(Double.MIN_VALUE),
            Double.doubleToRawLongBits(Double.POSITIVE_INFINITY),
            Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY), nan
        };
        all.add(new Spec("extreme-values", "limits of LONG and DOUBLE: min, max, 2^53 and 2^53+1, signed zero, infinities, NaN")
                .rows(9)
                .series(col("l", Lastra.DataType.LONG, Lastra.Codec.RAW,
                                G.longs(Long.MIN_VALUE, -1, 0, 1, Long.MAX_VALUE, 1L << 53, (1L << 53) + 1,
                                        -(1L << 53) - 1, 42)),
                        col("ld", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT,
                                G.longs(Long.MIN_VALUE, -1, 0, 1, Long.MAX_VALUE, 1L << 53, (1L << 53) + 1,
                                        -(1L << 53) - 1, 42)),
                        col("d", Lastra.DataType.DOUBLE, Lastra.Codec.RAW, G.doubleBits(doubleBits)),
                        col("g", Lastra.DataType.DOUBLE, Lastra.Codec.GORILLA, G.doubleBits(doubleBits))));

        all.add(derived("legacy-flat-trailer4", "flat file ending with FOOTER_MAGIC alone (no size hint)",
                flat, Variant.LEGACY_TRAILER));
        all.add(derived("legacy-row-groups-trailer4",
                "row-group file without the size hint: the footer is found by walking the data",
                all.get(1), Variant.LEGACY_TRAILER));
        all.add(derived("legacy-events-row-groups-trailer4",
                "row groups and events without the size hint", eventsRg, Variant.LEGACY_TRAILER));
        all.add(derived("old-writer-events-row-groups",
                "the footer lastra-java 0.8.1 to 0.8.6 wrote: no event entries; event checksums are not verifiable",
                eventsRg, Variant.OLD_WRITER_EVENT_FOOTER));
        all.add(derived("old-writer-zero-rows", "a zero-row series as older writers left it: no data, empty footer",
                zero, Variant.OLD_WRITER_ZERO_ROWS));
        all.add(derived("old-writer-event-counts",
                "event columns declared and never written, as lastra-java 0.8.1 to 0.8.6 left the header: "
                        + "eventsColCount set while the events flag is off",
                byName(all, "events-declared-no-rows"), Variant.OLD_WRITER_EVENT_COUNTS));
        all.add(derived("reserved-bits-set", "reserved header flag bits and colFlags bits set: ignored by readers",
                flat, Variant.RESERVED_BITS));
        return all;
    }

    private static Spec byName(List<Spec> specs, String name) {
        for (Spec s : specs) if (s.name.equals(name)) return s;
        throw new IllegalStateException(name);
    }

    private static Spec derived(String name, String description, Spec base, Variant variant) {
        Spec s = new Spec(name, description);
        s.base = base;
        s.variant = variant;
        s.byteExact = false; // derived bytes are not something another writer produces
        s.deterministic = base.deterministic;
        s.rows = base.rows;
        s.chunks = base.chunks;
        s.rowGroupSize = base.rowGroupSize;
        s.series.addAll(base.series);
        s.events.addAll(base.events);
        s.eventRows = base.eventRows;
        s.writeEvents = base.writeEvents;
        return s;
    }

    private static String repeat(char c, int n) {
        char[] chars = new char[n];
        Arrays.fill(chars, c);
        return new String(chars);
    }

    // ------------------------------------------------------------------------------------------
    // Building the bytes
    // ------------------------------------------------------------------------------------------

    static byte[] build(Spec spec) throws IOException {
        if (spec.variant != Variant.NONE) {
            return derive(spec, build(spec.base));
        }
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (LastraWriter w = new LastraWriter(bos)) {
            w.setRowGroupSize(spec.rowGroupSize);
            for (Col c : spec.series) w.addSeriesColumn(c.name, c.type, c.codec, c.meta);
            for (Col c : spec.events) w.addEventColumn(c.name, c.type, c.codec, c.meta);
            if (!spec.series.isEmpty()) {
                int done = 0;
                for (int chunk = 0; chunk < spec.chunks; chunk++) {
                    int n = chunk == spec.chunks - 1 ? spec.rows - done : spec.rows / spec.chunks;
                    w.writeSeries(n, arrays(spec.series, done, n));
                    done += n;
                }
            }
            if (spec.writeEvents && !spec.events.isEmpty()) {
                w.writeEvents(spec.eventRows, arrays(spec.events, 0, spec.eventRows));
            }
        }
        return bos.toByteArray();
    }

    static Object[] arrays(List<Col> cols, int start, int n) {
        Object[] data = new Object[cols.size()];
        for (int i = 0; i < cols.size(); i++) {
            Col c = cols.get(i);
            switch (c.type) {
                case LONG: data[i] = c.gen.longs(start, n); break;
                case DOUBLE: data[i] = c.gen.doubles(start, n); break;
                default: data[i] = c.gen.binary(start, n); break;
            }
        }
        return data;
    }

    private static byte[] derive(Spec spec, byte[] base) {
        ByteBuffer bb = ByteBuffer.wrap(base).order(ByteOrder.LITTLE_ENDIAN);
        int footerSize = bb.getInt(base.length - 4);
        switch (spec.variant) {
            case LEGACY_TRAILER: {
                // drop the 4-byte footerSize: the file ends with FOOTER_MAGIC
                return Arrays.copyOf(base, base.length - 4);
            }
            case OLD_WRITER_EVENT_FOOTER: {
                int eventCols = spec.base.events.size();
                int cut = 8 * eventCols; // event offsets + event CRCs
                byte[] out = new byte[base.length - cut];
                int footerEnd = base.length - 8; // start of the trailer
                System.arraycopy(base, 0, out, 0, footerEnd - cut);
                System.arraycopy(base, footerEnd, out, footerEnd - cut, 8);
                ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN).putInt(out.length - 4, footerSize - cut);
                return out;
            }
            case OLD_WRITER_ZERO_ROWS: {
                int dataOffset = 22 + descriptorBytes(spec.base.series);
                byte[] out = new byte[dataOffset + 8];
                System.arraycopy(base, 0, out, 0, dataOffset);
                ByteBuffer t = ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN);
                t.putInt(dataOffset, Lastra.FOOTER_MAGIC);
                t.putInt(dataOffset + 4, 0);
                return out;
            }
            case OLD_WRITER_EVENT_COUNTS: {
                byte[] out = base.clone();
                ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN).putShort(20, (short) spec.base.events.size());
                return out;
            }
            case RESERVED_BITS: {
                byte[] out = base.clone();
                ByteBuffer t = ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN);
                t.putShort(6, (short) (t.getShort(6) | 0xFFF0));
                int pos = 22;
                for (Col c : spec.base.series) {
                    out[pos + 2] = (byte) ((out[pos + 2] & 0xFF) | 0xFD); // every reserved colFlags bit
                    pos += descriptorBytes(Arrays.asList(c));
                }
                return out;
            }
            default:
                throw new IllegalStateException(spec.variant.name());
        }
    }

    static int descriptorBytes(List<Col> cols) {
        int n = 0;
        for (Col c : cols) {
            n += 4 + c.name.getBytes(StandardCharsets.UTF_8).length;
            if (!c.meta.isEmpty()) n += 2 + MetadataCodec.encode(c.name, c.meta).length;
        }
        return n;
    }

    // ------------------------------------------------------------------------------------------
    // What a scenario must read back as
    // ------------------------------------------------------------------------------------------

    static final class Group {
        final int rows;
        final long tsMin, tsMax;
        Group(int rows, long tsMin, long tsMax) { this.rows = rows; this.tsMin = tsMin; this.tsMax = tsMax; }
    }

    /** The row groups the writer must produce, from the spec alone. */
    static List<Group> groups(Spec spec) {
        List<Group> groups = new ArrayList<>();
        int firstLong = -1;
        for (int i = 0; i < spec.series.size(); i++) {
            if (spec.series.get(i).type == Lastra.DataType.LONG) { firstLong = i; break; }
        }
        int done = 0;
        for (int chunk = 0; chunk < spec.chunks; chunk++) {
            int n = chunk == spec.chunks - 1 ? spec.rows - done : spec.rows / spec.chunks;
            for (int start = 0; start < n; start += spec.rowGroupSize) {
                int rows = Math.min(spec.rowGroupSize, n - start);
                long min = Long.MIN_VALUE, max = Long.MAX_VALUE;
                if (firstLong >= 0) {
                    long[] v = spec.series.get(firstLong).gen.longs(done + start, rows);
                    min = v[0];
                    max = v[0];
                    for (long x : v) { min = Math.min(min, x); max = Math.max(max, x); }
                }
                groups.add(new Group(rows, min, max));
            }
            done += n;
        }
        return groups;
    }

    static boolean hasRowGroups(Spec spec) {
        return !spec.series.isEmpty() && groups(spec).size() > 1;
    }

    static int expectedFlags(Spec spec) {
        int flags = Lastra.FLAG_HAS_FOOTER | Lastra.FLAG_HAS_CHECKSUMS;
        if (spec.hasEvents()) flags |= Lastra.FLAG_HAS_EVENTS;
        if (hasRowGroups(spec)) flags |= Lastra.FLAG_HAS_ROW_GROUPS;
        if (spec.variant == Variant.RESERVED_BITS) flags |= 0xFFF0;
        return flags;
    }

    /** SHA-256 of the canonical bytes of {@code rows} values of {@code col}. */
    static String columnHash(Col col, int rows) {
        MessageDigest md = sha256();
        ByteBuffer one = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        switch (col.type) {
            case LONG:
                for (long v : col.gen.longs(0, rows)) { one.clear(); md.update(one.putLong(v).array()); }
                break;
            case DOUBLE:
                for (double v : col.gen.doubles(0, rows)) {
                    one.clear();
                    md.update(one.putLong(Double.doubleToRawLongBits(v)).array());
                }
                break;
            default:
                hashBinary(md, col.gen.binary(0, rows));
                break;
        }
        return hex(md.digest());
    }

    /** The same hash computed over what a reader returned. */
    static String hashLongs(long[] values) {
        MessageDigest md = sha256();
        ByteBuffer one = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        for (long v : values) { one.clear(); md.update(one.putLong(v).array()); }
        return hex(md.digest());
    }

    static String hashDoubles(double[] values) {
        MessageDigest md = sha256();
        ByteBuffer one = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        for (double v : values) { one.clear(); md.update(one.putLong(Double.doubleToRawLongBits(v)).array()); }
        return hex(md.digest());
    }

    static String hashBinary(byte[][] values) {
        MessageDigest md = sha256();
        hashBinary(md, values);
        return hex(md.digest());
    }

    private static void hashBinary(MessageDigest md, byte[][] values) {
        ByteBuffer len = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN);
        for (byte[] v : values) {
            len.clear();
            md.update(len.putInt(v == null ? -1 : v.length).array());
            if (v != null) md.update(v);
        }
    }

    static String sha256Hex(byte[] bytes) {
        return hex(sha256().digest(bytes));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) sb.append(String.format("%02x", b));
        return sb.toString();
    }

    // ------------------------------------------------------------------------------------------
    // The manifest
    // ------------------------------------------------------------------------------------------

    static String manifest(List<Spec> specs) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("{\n  \"format\": \"lastra-corpus\",\n  \"manifestVersion\": 1,\n  \"scenarios\": [\n");
        for (int s = 0; s < specs.size(); s++) {
            Spec spec = specs.get(s);
            byte[] bytes = build(spec);
            sb.append("    {\n");
            sb.append("      \"name\": ").append(str(spec.name)).append(",\n");
            sb.append("      \"description\": ").append(str(spec.description)).append(",\n");
            sb.append("      \"file\": ").append(str(spec.name + ".lastra")).append(",\n");
            sb.append("      \"derivedFrom\": ").append(spec.base == null ? "null" : str(spec.base.name)).append(",\n");
            sb.append("      \"variant\": ").append(str(spec.variant.name())).append(",\n");
            sb.append("      \"byteExact\": ").append(spec.byteExact).append(",\n");
            sb.append("      \"bytes\": ").append(spec.deterministic ? String.valueOf(bytes.length) : "null").append(",\n");
            sb.append("      \"sha256\": ").append(spec.deterministic ? str(sha256Hex(bytes)) : "null").append(",\n");
            sb.append("      \"flags\": ").append(expectedFlags(spec)).append(",\n");
            sb.append("      \"seriesRows\": \"").append(spec.rows).append("\",\n");
            sb.append("      \"eventsRows\": \"").append(spec.hasEvents() ? spec.eventRows : 0).append("\",\n");
            sb.append("      \"rowGroupSize\": ").append(spec.rowGroupSize).append(",\n");
            sb.append("      \"chunks\": ").append(spec.chunks).append(",\n");
            sb.append("      \"legacyTrailer\": ").append(spec.variant == Variant.LEGACY_TRAILER).append(",\n");
            sb.append("      \"eventChecksumsVerifiable\": ")
                    .append(spec.variant != Variant.OLD_WRITER_EVENT_FOOTER).append(",\n");
            sb.append("      \"writeEvents\": ").append(spec.writeEvents).append(",\n");
            sb.append("      \"series\": ");
            appendColumns(sb, spec.series, spec.rows);
            sb.append(",\n      \"events\": ");
            appendColumns(sb, spec.hasEvents() ? spec.events : new ArrayList<Col>(), spec.eventRows);
            sb.append(",\n      \"eventsDeclared\": ");
            appendColumns(sb, spec.events, spec.eventRows);
            sb.append(",\n      \"rowGroups\": [");
            if (hasRowGroups(spec)) {
                List<Group> groups = groups(spec);
                for (int g = 0; g < groups.size(); g++) {
                    Group group = groups.get(g);
                    if (g > 0) sb.append(", ");
                    sb.append("{\"rows\": \"").append(group.rows).append("\", \"tsMin\": \"").append(group.tsMin)
                            .append("\", \"tsMax\": \"").append(group.tsMax).append("\"}");
                }
            }
            sb.append("]\n    }").append(s < specs.size() - 1 ? "," : "").append('\n');
        }
        return sb.append("  ]\n}\n").toString();
    }

    private static void appendColumns(StringBuilder sb, List<Col> cols, int rows) {
        sb.append('[');
        for (int i = 0; i < cols.size(); i++) {
            Col c = cols.get(i);
            if (i > 0) sb.append(',');
            sb.append("\n        {\"name\": ").append(str(c.name))
                    .append(", \"type\": ").append(str(c.type.name()))
                    .append(", \"codec\": ").append(str(c.codec.name()))
                    .append(", \"metadata\": ").append(metaJson(c.meta))
                    .append(", \"gen\": ").append(c.gen.json())
                    .append(", \"sha256\": ").append(str(columnHash(c, rows))).append('}');
        }
        sb.append(cols.isEmpty() ? "]" : "\n      ]");
    }

    private static String metaJson(Map<String, String> m) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : m.entrySet()) {
            if (!first) sb.append(", ");
            sb.append(str(e.getKey())).append(": ").append(str(e.getValue()));
            first = false;
        }
        return sb.append('}').toString();
    }

    static String str(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"' || c == '\\') sb.append('\\').append(c);
            else if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
            else sb.append(c);
        }
        return sb.append('"').toString();
    }
}
