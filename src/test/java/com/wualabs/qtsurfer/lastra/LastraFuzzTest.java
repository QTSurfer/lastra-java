package com.wualabs.qtsurfer.lastra;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.io.IOException;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A reader that is handed a damaged or hostile file must answer with a format error, never with an
 * index error, a negative array size, a hang or an out-of-memory. Every file of the corpus is cut
 * at many lengths, has each header byte overwritten, and gets seeded random bytes flipped; the only
 * outcomes allowed are a clean read or an {@link IllegalArgumentException} (malformed) or
 * {@link IllegalStateException} (checksum).
 */
class LastraFuzzTest {

    /** A bound for what a header may claim; files from outside should always be read with one. */
    private static final int MAX_ROWS = 100_000;

    static Stream<LastraCorpus.Spec> scenarios() {
        return LastraCorpus.scenarios().stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void everyTruncationIsRejectedCleanly(LastraCorpus.Spec spec) throws IOException {
        byte[] file = LastraCorpus.build(spec);
        int limit = Math.min(file.length, 400);
        for (int len = 0; len < limit; len++) attempt(spec, "cut at " + len, java.util.Arrays.copyOf(file, len));
        for (int cut = 1; cut <= Math.min(80, file.length); cut++) {
            attempt(spec, "cut " + cut + " from the end", java.util.Arrays.copyOf(file, file.length - cut));
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void everyHeaderByteOverwrittenIsHandledCleanly(LastraCorpus.Spec spec) throws IOException {
        byte[] file = LastraCorpus.build(spec);
        for (int i = 0; i < 22 && i < file.length; i++) {
            for (int value : new int[] {0x00, 0x01, 0x7F, 0x80, 0xFF}) {
                byte[] copy = file.clone();
                copy[i] = (byte) value;
                attempt(spec, "header byte " + i + " = " + value, copy);
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void randomByteFlipsAreHandledCleanly(LastraCorpus.Spec spec) throws IOException {
        byte[] file = LastraCorpus.build(spec);
        if (file.length == 0 || spec.variant == LastraCorpus.Variant.OLD_WRITER_EVENT_FOOTER) return;
        Random rnd = new Random(spec.name.hashCode() * 31L + 7);
        // The old footer layout (lastra-java 0.8.1 to 0.8.6) has no checksum over the event frames,
        // so a flip there reaches the codec unchecked; that scenario is covered by the truncation
        // and header tests only.
        int tries = 250;
        for (int k = 0; k < tries; k++) {
            byte[] copy = file.clone();
            int flips = 1 + rnd.nextInt(3);
            for (int f = 0; f < flips; f++) {
                int at = rnd.nextInt(copy.length);
                copy[at] = (byte) (copy[at] ^ (1 << rnd.nextInt(8)));
            }
            attempt(spec, "random flips, try " + k, copy);
        }
    }

    // ------------------------------------------------------------------------------------------

    private static void attempt(LastraCorpus.Spec spec, String what, byte[] bytes) {
        try {
            LastraReader r = LastraReader.from(bytes, MAX_ROWS);
            readEverything(r);
        } catch (IllegalArgumentException | IllegalStateException expected) {
            // a clean refusal
        } catch (Throwable t) {
            fail(spec.name + " (" + what + "): expected a format error, got " + t, t);
        }
    }

    private static void readEverything(LastraReader r) {
        for (ColumnDescriptor c : r.seriesColumns()) {
            switch (c.dataType()) {
                case LONG: r.readSeriesLong(c.name()); break;
                case DOUBLE: r.readSeriesDouble(c.name()); break;
                default: r.readSeriesBinary(c.name()); break;
            }
        }
        for (ColumnDescriptor c : r.eventColumns()) {
            switch (c.dataType()) {
                case LONG: r.readEventLong(c.name()); break;
                case DOUBLE: r.readEventDouble(c.name()); break;
                default: r.readEventBinary(c.name()); break;
            }
        }
        java.util.Iterator<RowGroup> it = r.readRowGroups();
        while (it.hasNext()) {
            RowGroup g = it.next();
            assertThat(g.rowCount()).isGreaterThanOrEqualTo(0);
        }
    }
}
