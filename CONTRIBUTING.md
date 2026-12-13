# Contributing

## Tests

```
mvn test
```

## The format specification

[FORMAT.md](FORMAT.md) is the specification the three implementations follow. A change to the format
goes into it in the same pull request, together with the corpus below.

## The shared test corpus

`src/test/resources/corpus` holds a catalogue of small `.lastra` files and a `manifest.json` that
says what each one contains (flags, rows, columns, codecs, metadata, row-group statistics, the
SHA-256 of every decoded column and how its values are generated). The same folder is copied to
`lastra-py` (`tests/fixtures/corpus`) and `lastra-ts` (`test/fixtures/corpus`); each repository
reads every file against the manifest, and `lastra-py` also rebuilds the byte-exact scenarios with
its own writer and compares the bytes.

The files are written by this repository's writer (the canonical one): `LastraCorpus` describes the
scenarios and `LastraCorpusTest` checks the committed files against what the writer produces now.

When the format or the scenarios change on purpose:

1. `mvn test -Dtest='LastraCorpusTest#writeCorpusToTarget'` writes `target/corpus-out/`.
2. Copy it over `src/test/resources/corpus/` and run `mvn test`.
3. Copy the same folder to the other two repositories and run their tests.

A change of the committed bytes of a scenario means the writer's output changed: say so in the
changelog.
