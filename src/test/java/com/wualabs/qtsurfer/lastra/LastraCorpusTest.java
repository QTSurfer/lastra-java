package com.wualabs.qtsurfer.lastra;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Checks the committed corpus ({@code src/test/resources/corpus}) against what this writer
 * produces and against what the reader must decode from it. The same files, with the same
 * manifest, are read by lastra-py and lastra-ts.
 *
 * <p>To regenerate after a deliberate change of the format or the data: run this class, copy
 * {@code target/corpus-out/*} over {@code src/test/resources/corpus}, and copy that folder to the
 * other two repositories (see CONTRIBUTING.md).
 */
class LastraCorpusTest {

    private static final Path COMMITTED = Paths.get("src", "test", "resources", "corpus");
    private static final Path OUT = Paths.get("target", "corpus-out");

    static Stream<LastraCorpus.Spec> scenarios() {
        return LastraCorpus.scenarios().stream();
    }

    @Test
    void writeCorpusToTarget() throws IOException {
        Files.createDirectories(OUT);
        List<LastraCorpus.Spec> specs = LastraCorpus.scenarios();
        for (LastraCorpus.Spec spec : specs) {
            Files.write(OUT.resolve(spec.name + ".lastra"), LastraCorpus.build(spec));
        }
        Files.write(OUT.resolve("manifest.json"),
                LastraCorpus.manifest(specs).getBytes(StandardCharsets.UTF_8));
        assertThat(Files.list(OUT).count()).isEqualTo(specs.size() + 1L);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void whatTheWriterProducesReadsBack(LastraCorpus.Spec spec) throws IOException {
        verify(spec, LastraCorpus.build(spec));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void committedFileReadsAsTheManifestSays(LastraCorpus.Spec spec) throws IOException {
        Path file = COMMITTED.resolve(spec.name + ".lastra");
        assertThat(file).as("committed corpus file, regenerate with writeCorpusToTarget").exists();
        byte[] committed = Files.readAllBytes(file);
        if (spec.deterministic) {
            assertThat(committed).as("bytes of " + spec.name).isEqualTo(LastraCorpus.build(spec));
        }
        verify(spec, committed);
    }

    @Test
    void committedManifestIsCurrent() throws IOException {
        Path file = COMMITTED.resolve("manifest.json");
        assertThat(file).exists();
        String committed = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        assertThat(committed).isEqualTo(LastraCorpus.manifest(LastraCorpus.scenarios()));
    }

    @Test
    void committedCorpusHasNoStrayFiles() throws IOException {
        List<String> expected = new ArrayList<>();
        for (LastraCorpus.Spec spec : LastraCorpus.scenarios()) expected.add(spec.name + ".lastra");
        expected.add("manifest.json");
        try (Stream<Path> files = Files.list(COMMITTED)) {
            List<String> actual = files.map(p -> p.getFileName().toString()).sorted().collect(Collectors.toList());
            expected.sort(String::compareTo);
            assertThat(actual).isEqualTo(expected);
        }
    }

    @Test
    void theCommittedFilesAreOnTheClasspathToo() throws IOException {
        try (InputStream in = LastraCorpusTest.class.getResourceAsStream("/corpus/manifest.json")) {
            assertThat(in).isNotNull();
        }
    }

    // ------------------------------------------------------------------------------------------

    static void verify(LastraCorpus.Spec spec, byte[] bytes) {
        LastraReader r = LastraReader.from(bytes);
        String at = spec.name + ": ";
        assertThat(r.flags()).as(at + "flags").isEqualTo(LastraCorpus.expectedFlags(spec));
        assertThat(r.hasChecksums()).as(at + "checksums").isTrue();
        assertThat(r.seriesRowCount()).as(at + "series rows").isEqualTo(spec.rows);
        assertThat(r.eventsRowCount()).as(at + "event rows").isEqualTo(spec.hasEvents() ? spec.eventRows : 0);

        assertColumns(at + "series", r.seriesColumns(), spec.series);
        assertColumns(at + "events", r.eventColumns(), spec.hasEvents() ? spec.events : new ArrayList<>());

        for (LastraCorpus.Col c : spec.series) {
            String actual;
            switch (c.type) {
                case LONG: actual = LastraCorpus.hashLongs(r.readSeriesLong(c.name)); break;
                case DOUBLE: actual = LastraCorpus.hashDoubles(r.readSeriesDouble(c.name)); break;
                default: actual = LastraCorpus.hashBinary(r.readSeriesBinary(c.name)); break;
            }
            assertThat(actual).as(at + "series column " + c.name).isEqualTo(LastraCorpus.columnHash(c, spec.rows));
        }
        if (spec.hasEvents()) {
            for (LastraCorpus.Col c : spec.events) {
                String actual;
                switch (c.type) {
                    case LONG: actual = LastraCorpus.hashLongs(r.readEventLong(c.name)); break;
                    case DOUBLE: actual = LastraCorpus.hashDoubles(r.readEventDouble(c.name)); break;
                    default: actual = LastraCorpus.hashBinary(r.readEventBinary(c.name)); break;
                }
                assertThat(actual).as(at + "event column " + c.name)
                        .isEqualTo(LastraCorpus.columnHash(c, spec.eventRows));
            }
        }

        if (LastraCorpus.hasRowGroups(spec)) {
            List<LastraCorpus.Group> expected = LastraCorpus.groups(spec);
            assertThat(r.rowGroupCount()).as(at + "row groups").isEqualTo(expected.size());
            for (int g = 0; g < expected.size(); g++) {
                RowGroupStats stats = r.rowGroupStats(g);
                assertThat(stats.rowCount()).as(at + "rows of group " + g).isEqualTo(expected.get(g).rows);
                assertThat(stats.tsMin()).as(at + "tsMin of group " + g).isEqualTo(expected.get(g).tsMin);
                assertThat(stats.tsMax()).as(at + "tsMax of group " + g).isEqualTo(expected.get(g).tsMax);
            }
        } else {
            assertThat(r.rowGroupStats()).as(at + "no row-group stats in a flat file").isEmpty();
        }
    }

    private static void assertColumns(String what, List<ColumnDescriptor> actual, List<LastraCorpus.Col> expected) {
        assertThat(actual).as(what + " column count").hasSize(expected.size());
        for (int i = 0; i < expected.size(); i++) {
            LastraCorpus.Col e = expected.get(i);
            ColumnDescriptor a = actual.get(i);
            assertThat(a.name()).as(what + " name " + i).isEqualTo(e.name);
            assertThat(a.dataType()).as(what + " type of " + e.name).isEqualTo(e.type);
            assertThat(a.codec()).as(what + " codec of " + e.name).isEqualTo(e.codec);
            assertThat(a.metadata()).as(what + " metadata of " + e.name).containsExactlyEntriesOf(e.meta);
        }
    }
}
