# Responses parity oracle generator

Standalone Go extraction of the ai-router `/v1/responses` conversion and
stream-transcoding behavior, plus the Python case matrix that turns its
output into the Rust adapter's golden fixture.

The committed golden is **test input**, not generated at test time:

- `crates/responses/tests/fixtures/go_oracle_matrix.json`
- consumed by `crates/responses/tests/oracle_matrix.rs`

## Upstream pin

- Repository: `D:/src/ai-router`
- Commit: `ee51a1d63b05a540c532a48a6b0adc2d2cf50ce1` (2026-12-11)
- `internal/gateway/responses_in.go` sha256
  `5bb5b70c049b16beb7a9fad327767a994750ab63bb0d74051e7ab91ab2fd77c1`
- `internal/stream/stream.go` sha256
  `560a430d6ac86e441bde03fb8cd15fc5e00e806bdcaa896db3efadc92ee52389`

The two source files are unchanged since commit
`3eaa3bbf4505bc197513e58ebe3238976c4e28a1` (blobs
`edf591d936b76c5dea21aebbafd91fd651226c4c` and
`eceff5a23ec58a03be556abf1d08a1cc26a6d30e`). If the upstream files move,
follow the sync procedure below.

## Contents

- `oracle.go` — standalone copy of `Usage` and the pure functions from
  `responses_in.go` (`responsesInToChat`, `responsesInputToMessages`,
  `responsesToolsToChat`, `chatCompletionToResponse`,
  `transcodeChatSSEToResponses`, `responseEnvelope`) without importing the
  live router; standard library only.
- `main.go` — line-delimited JSON harness with `request`, `response`, and
  `stream` operations.
- `gen_fixture.py` — all oracle cases, normalization, `--check`, and golden
  writing.
- `helper.go`, `go.mod` — harness plumbing.

## Build and run

`gen_fixture.py` can build and run the oracle through `go run .`:

```bash
cd port/judge/gen/responses_oracle
python gen_fixture.py --check
```

To prebuild the oracle (recommended for repeated runs):

```bash
cd port/judge/gen/responses_oracle
mkdir -p D:/OMP_TMP/rr-responses-oracle
go build -o D:/OMP_TMP/rr-responses-oracle/oracle.exe .
python gen_fixture.py --oracle D:/OMP_TMP/rr-responses-oracle/oracle.exe --check
```

`--check` regenerates in memory and fails on drift; it does not write the
golden. To rewrite the golden explicitly:

```bash
python gen_fixture.py --oracle D:/OMP_TMP/rr-responses-oracle/oracle.exe
```

Use `--out PATH` to write a candidate elsewhere for diffing. The default
output is the committed fixture path.

## Determinism

The golden is written as LF (matching `.gitattributes`). Go mints random
`resp_`/`msg_`/`call_` ids and wall-clock `created`/`created_at` fields; the
generator normalizes ids for `response`/stream goldens, and `--check` also
normalizes the wall-clock fields exactly as the Rust test does. A fresh run
may therefore differ from the committed file only in those minted values.

## Sync procedure

1. Diff the extracted Go functions against the pinned upstream files.
2. Update `oracle.go`, then `gofmt -w *.go && go vet ./...`.
3. Run `python gen_fixture.py --check`; if the upstream behavior changed,
   regenerate to a candidate with `--out`, review the diff, replace the
   committed golden, and note the new upstream pin here.
4. Run `cargo test -p rr-responses`.
