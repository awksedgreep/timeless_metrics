# Changelog

## 6.6.12 (2026-12-26)

- Update locked Hex dependencies to address security advisories:
  `db_connection` 2.10.3, `ezstd` 1.2.5, `hpax` 1.1.1, and `mint` 1.12.1.
  No API changes.

## 6.6.11 (2026-12-26)

- Point package metadata and repository links at the `TimelessMetrics`
  organization, and resolve the bundled Rust extension from
  `TimelessMetrics/timeless-sqlite`. No runtime changes.

## 6.6.10 (2026-12-24)

- Make the text-series API (`write_text/5`, `write_text_batch/2`,
  `query_text/4`, `query_text_multi/4`, `latest_text/3`) return
  `{:error, {:unsupported_engine, :text_series}}` on the libSQL/Rust engines.
  Those engines encode numeric samples only, so the helpers previously crashed
  in the batch encoder when given a string.
- Document JSON-line import/export timestamps as milliseconds in `docs/API.md`
  and `docs/getting_started.md` (the implementation always used milliseconds).

## 6.6.9 (2026-10-11)

**Release startup no longer opens the whole store before the data plane
starts.** `ReleaseStartup.prepare/2` ran `PRAGMA integrity_check` with the
extension loaded, which connects the metrics virtual table and so reads
every series and chunk into memory, and `stats/2` then ran the whole
detection again. The pragma now runs before the extension is loaded (the
virtual table has no integrity hook of its own, so the same pages are
checked), and `stats/2` skips it. On a 3.1 GB store of 702,000 series,
`prepare/2` plus `stats/2` took 24.6 s and now take 2.65 s (#19).

## 6.6.8 (2026-10-04)

**The bundled timeless-sqlite extension moves from v0.8.3 to v0.8.9.** No
API change here; the SQL surface this package uses is the same. What the
extension brings:

- Metrics compaction sweeps end, are planned once, and merge small
  compressed chunks, so a store whose series come and go (processes,
  containers, jobs) no longer grows chunk counts without bound or keeps a
  core busy.
- Retention removes series it has left nothing of, and rollup chunks are
  merged.
- Selective metrics reads skip unrelated chunk-index gaps (8× faster with a
  large catalog), and batch admission and regex-filtered queries are faster.
- Strict trace time bounds, millisecond log batches, and reserved batch
  bytes are handled correctly; every virtual-table callback returns a SQL
  error rather than panicking.

All 531 tests pass against it; timeless_logs and timeless_traces pass
against the same build.

## 6.6.7 (2026-09-11)

**Public operations now have bounded, consistent failure behavior.** Store
calls return tagged timeout/unavailable errors, SQLite failures are preserved,
backups fail atomically, and ingestion survives writer restarts without losing
buffered work. libSQL reads use a pool, series resolution and multi-metric reads
are batched, and sorted batches use a k-way merge instead of repeated full
sorts.

**The HTTP and alert surfaces are hardened.** Bearer tokens are accepted only
in authorization headers, request bodies are capped, backup targets cannot
escape the managed backup directory, and alert webhooks verify TLS while
blocking private-network destinations unless explicitly enabled. Runtime
integer and boolean settings are parsed defensively, and a second global HTTP
listener is rejected instead of silently stealing the first listener's config.

The bundled timeless-sqlite extension moves from v0.7.7 to v0.8.3 and Mix/Rust
dependencies are refreshed, including ex_openzl 0.4.18.

## 6.6.6 (2026-08-24)

**The migration candidate no longer runs wall-clock maintenance (#2).** The
candidate store's writer scheduled the production `:compact` (5 min) and
`:retention` (1 h) timers with the default schema, so any copy phase longer
than an hour had raw chunks older than `now - raw_retention` (default 7 days)
pruned out of the half-built candidate — whether a migration was lossless
was a race against the writer's own clock. Confirmed three ways on the same
real data: the 2026-08-23 incident (2,419,903 points lost to the 16:46 tick),
a serialized local run (identical surviving-set digest, deletion captured
live at T+1h00m12s), and the unmodified 0.7.18 image on a scratch volume.
`LibsqlEngine` now takes `maintenance: false` — the staging profile: no
periodic compact, no retention prune; only the maintenance `stage/2`
explicitly orders runs. Note for operators: cutover still arms the
destination schema's retention — migrated historical raw older than the raw
window is pruned by the first post-cutover tick unless the schema says
otherwise (see issue #2 follow-up).

**Empty-series checkpoints batch, and staging commits stop fsyncing (#3).**
One fsync'd transaction per point-less series put a 1M-junk-series registry
at ~140 series/s — nearly two hours of copy, which is exactly what carried
the incident across the retention tick. Runs of fully-empty series now
coalesce into one `migration_resolve_batch` transaction (≤1,024 resolves +
one journal update; the identity digest is a commutative sum and resolve is
idempotent, so resume replays an open batch harmlessly), and the staging
writer runs `PRAGMA synchronous = NORMAL` (`migration_tune`) — the
`wal_checkpoint(TRUNCATE)` before validation remains the durability barrier.

**The block-store→libsql migration hang is actually fixed here.** The 6.6.5
notes credited the extension bump with this fix, but the hang lives in this
package: `ReleaseMigration`'s cold validation probed the candidate once per
series with `SELECT series_id FROM timeless_series(...) WHERE name=? AND
labels=?`. `name` and `labels` are TVF output columns — the planner cannot
push them down — so every probe materialized the full catalog:
O(series²) across the loop. A store carrying ~1M series validated for hours
at 100% CPU with the metrics port never binding, and would not have finished
for weeks. Validation now takes one catalog scan up front and resolves each
series from a map, keeping the exact identity-equality semantics (the same
canonical labels JSON is compared, and a duplicated or absent identity still
fails validation). Measured: staging 20k series now completes in ~41s where
the old probe pattern alone projected ~7 minutes at that size, growing
quadratically from there.

**Migration resume survives a release upgrade.** The resume gate compared the
stored source-manifest digest byte-for-byte, but `:json.encode` writes
atom-keyed maps in atom-table order — an artifact of the running VM instance,
not of the data. A journal written by one build therefore failed resume under
any other build with a spurious "legacy metrics source changed since migration
began", exactly the situation of an operator upgrading to obtain the migration
fix above. The gate now falls back to comparing the decoded manifests, which
is order-independent; an unchanged source resumes, a genuinely changed source
still refuses. Reproduced against a journal written by the v0.7.18 stack image
and resumed under this build.

## 6.6.5 (2026-08-23)

**The bundled libSQL extension jumps from 0.6.3 to 0.7.7** — nine releases,
including the fix for the block-store→libsql migration hang that affected
embedded upgrades, plus the honest storage counters (`bytes_on_disk` data
payload, `index_bytes`, and for logs/traces the persistent
`ingest_raw_bytes_total`). Every app embedding this package (and loading
this extension for timeless_logs/timeless_traces) gets the current engine
again. The vendored crate's `timeless-ext` tag is the single line that
governs this; it had silently aged while the package around it shipped.

## 6.6.3 (2026-08-20)

**Alert webhooks now report deliveries the receiver rejected.** `:httpc.request/4`
answers `{:ok, _}` for any completed exchange, so the delivery clause matched every
response that came back at all. A 429 from a rate-limited notification service, a
5xx, or a 404 from a stale endpoint was indistinguishable from success and produced
no log line whatsoever — only transport-level failures were ever reported. An alert
the operator never receives is the failure they are least equipped to notice unaided,
so rejections are now logged at `:error`.

Observed in practice: ntfy.sh rate-limits by source IP, and a sender behind a shared
egress IP gets 429s that this code read as success.

Delivery remains fire-and-forget; a rejected webhook is not retried and the series
still transitions to firing.

**New `webhook_format` on alert rules, with native ntfy support.** ntfy parses a JSON
body only at its root endpoint; posted to a topic path it treats the raw body as the
message text, so alerts arrived as an unreadable JSON blob with no title or priority —
and returned 200, so nothing looked wrong. Setting `webhook_format: "ntfy"` translates
the payload into ntfy's schema and posts to the root endpoint, taking the topic from
the configured URL. `firing` is sent at priority 4 with a `rotating_light` tag,
`resolved` at priority 3.

Omitted or `"generic"` keeps the existing JSON envelope, so existing rules are
unaffected. An unrecognised value fails closed rather than silently sending a payload
the receiver cannot read; over HTTP that surfaces as a 400.

Schema version 9 adds a nullable `webhook_format` column to `alert_rules`.

**The legacy schema gate is derived rather than duplicated.** `ReleaseStartup`
rejected any database newer than a hardcoded version 8, so bumping the schema to 9
would have made existing databases fail startup as `incompatible_version`. The gate
now reads `TimelessMetrics.DB.Migrations.current_version/0`, so a future migration
cannot outgrow it silently.

**Test harness no longer depends on an unbuilt sibling checkout.** `release_startup_test`
resolved the SQLite extension from `../../timeless-sqlite/target/release`, so it only
ran where that repo was cloned and built; everywhere else five tests failed on a missing
`dlopen` target. It now mirrors `LibsqlEngine.extension_path/0` and uses the vendored
extension the Makefile builds during compile. Those failures had been masking the schema
gate bug above.

## 6.6.2 (2026-08-11)

**Vendored SQLite extension moves to timeless-sqlite v0.6.3.** Compression
totals now credit merge passes on the output side, so the dashboards' ratio
converges to the store's true figure instead of freezing at first-pass
compression of trickle-sized blocks (~1.3x displayed over data whose real
density is an order of magnitude better).

## 6.6.1 (2026-08-11)

**Vendored SQLite extension moves to timeless-sqlite v0.6.2.** Each optimize
pass now persists cumulative raw-in/compressed-out byte totals in the store's
`_meta`, exported via `timeless_stats` as `compression_input_bytes_total` /
`compression_output_bytes_total` — durable across restarts, unlike the
process-local optimize profile counters. Pairs with timeless_logs /
timeless_traces 1.11, whose dashboards show a compression ratio backed by
these totals.

## 6.6.0 (2026-08-11)

**Vendored SQLite extension moves to timeless-sqlite v0.6.1.** Two behavior
changes ride the bundle:

- *Auto-optimize:* the logs and spans engines run a budgeted optimize from
  the flush path (every 30th flush, or immediately at 32k raw entries), so
  embedded stores compress without any host scheduling. Previously a host
  that only flushed accumulated raw blocks until retention deleted them
  uncompressed.
- *Engine pins:* the engine and its buffer survive writer-connection churn
  in the extension's process-global registry — a killed writer process no
  longer loses buffered points; the durability loss boundary is OS-process
  death.

Pairs with timeless_logs/timeless_traces 1.10 (compressed stats surfaced)
and the 0.7.18/0.3.16 dashboards (tiles read them).

## 6.4.2 (2026-08-10)

**Vendored SQLite extension moves to timeless-sqlite v0.6.0.** That release adds
`reindex:<keys>`, which rewrites a store's posting lists so a widened
`index_keys` allowlist applies to blocks written before the change. `index_keys`
is fixed at virtual-table creation and postings are written at insert time, so
without it a newly indexed key prunes away every older block — the entries are
still stored, but queries stop returning them.

No behaviour change for metrics; this is the extension `timeless_logs` needs in
order to migrate an existing store.

## 6.4.1 (2026-08-09)

**The rust_engine conversion no longer holds whole series in memory.** It
materialised each series as an Elixir list several times over, so peak memory
tracked the largest series rather than any batch size. On a 3.9 GB host this
OOM-killed the VM mid-migration and left a staged store the restart could not
resume.

Points are now read a page at a time through the legacy reader's cursor,
written as each page arrives, and folded into a running digest. Verification
reads the target back in density-sized timestamp windows and compares count
and digest, instead of holding source and target in memory together.

Paging alone made the conversion quadratic in time, which turned out to be
three defects in `legacy_query_page`, all on the read side. It never pruned
chunks, passing the full int64 range even though every chunk carries
`min_ts`/`max_ts` and the cursor sets a floor. It re-decompressed each chunk
on every page. And it built a full sort key, including a `String` clone, for
every point of every page before discarding nearly all of them. The third
dominated; the first two together were worth about 25%.

Measured over one series, peak memory and wall clock:

| points | before | after |
|---|---|---|
| 1M | 628.5 MB / 1166 ms | 32.6 MB / 1081 ms |
| 2M | 1101.4 MB / 2152 ms | 29.3 MB / 2326 ms |
| 4M | 2353.2 MB / 4094 ms | 29.2 MB / 5335 ms |

Memory is flat where it grew linearly — 80x lower at 4M points — and wall
clock is comparable to the original rather than 5x worse. Time is still mildly
superlinear because each page rescans its chunk, now at two integer
comparisons per point.

No public API change.

## 6.4.0 (2026-08-09)

**Automatic rust_engine conversion.** Starting a store on the (default)
libSQL engine over an unmigrated legacy `rust_engine/` directory now
converts it automatically at startup — the same staged, journaled,
digest-verified migration as `mix timeless_metrics.migrate_libsql
--activate`, invoked for you: startup blocks until the conversion
verifies and activates, the legacy store and pre-migration database are
preserved for rollback, and restarts never re-convert. Set
`auto_migrate: false` to restore the strict refusal. The legacy `:rust`
engine is deprecated for removal in roughly three months (~2026-11).

Also fixes single-shot `--activate` activation: the staged candidate is
checkpointed before the rename (previously its live WAL could strand
commits and the leftover sidecars failed the stage-dir cleanup).

## 6.3.0 (2026-08-08)

**libSQL is now the default storage engine** — the final step of the
libSQL migration plan, after its opt-in field period. `engine: :rust`
remains available as the explicit rollback configuration; startup still
refuses loudly on an unmigrated non-empty `rust_engine/` directory (run
`mix timeless_metrics.migrate_libsql` first).

- Re-pinned the embedded `timeless-sqlite` extension from a pre-handshake
  Aug 1 development rev to the released **v0.5.0** tag (CI now checks out
  the same tag). Stored data needs no migration: data ABI stays 1 and the
  packed frame formats are unchanged.
- The libSQL writer now performs the capability preflight at startup
  (`timeless_capabilities()`: data ABI 1 + resolved-v1 batches), logs the
  negotiated extension version, and refuses a pre-handshake extension
  with an error naming the requirement.
- The writer traps exits so its final ingest-transaction commit + flush
  run on ordinary supervisor shutdown; buffered points survive restarts.
- Reads cooperate with the v0.5.0 extension's publication gate: a
  "retry, as for SQLITE_BUSY" gate error re-barriers and retries a
  bounded number of times instead of surfacing on the first attempt.

## 6.2.6 (2026-08-03)

Merged the Rust telemetry data-plane release: the external
`timeless-metrics-api` owner becomes the production Stack default, with
this OTP application loaded for compatibility and migration
(`owner: :external` starts no second storage owner). CI builds
`timeless-sqlite` from source and runs the suite against it.

## 6.2.5 (2026-08-03)

Packaging only: fixed arm64 macOS zstd cross-compilation for the
precompiled NIF artifacts.

## 6.2.4 (2026-08-03)

Packaging only: fixed macOS precompiler tap trust for published
artifacts.

## 6.2.3 (2026-08-03)

The libSQL storage engine lands as an **opt-in** (`engine: :libsql`):
the `timeless-sqlite` SQLite extension stores blocks, rollups, the
series registry, and admin data in one `metrics.db`, consuming the
packed query-frame surfaces (TRF1/TAF1/TLF1/TRB1). Recorded validation:
1.41M pts/s ingest, 1.586 bytes/point, VM differential 182/182, and
frame-path query wins up to 37–239x.

- Verified offline Rust→libSQL conversion (`mix
  timeless_metrics.migrate_libsql`), bounded resumable release
  migration with journaling and identity digests, and a crash-safe
  release-startup cutover state machine for the external stack.
- External storage ownership mode (`owner: :external`).
- Metrics API POC sessions 1–6 recorded; the standalone Rust data plane
  kept for the release that became 6.2.6.

## 6.2.2 (2026-07-24)

Performance: PromQL evaluation parallelizes per series across schedulers,
and the redundant re-sort of engine-sorted points is gone. No semantic
changes — 182/182 VM differential parity retained. On a 200-series /
1.15M-point / 24h workload: `sum by (host) (rate(m[5m]))` 423ms → 188ms,
`rate` 371ms → 244ms, and wide-window rollups improved ~10x
(`max_over_time(m[6h])` at 60s step: 2.7s → 254ms). Baseline and floor
analysis in `bench/results/2026-07-24_promql_windowed_eval.md`.

## 6.2.1 (2026-07-24)

Completes the Prometheus/VM API-compat surface started in 6.2.0. The
differential referee now also covers instant queries and metadata
endpoints — 182/182 corpus parity against live VictoriaMetrics across
`query_range`, `query`, `labels`, `label values`, and `series`.

- `/api/v1/labels` and `/api/v1/label/:name/values` (and `/prometheus`
  mirrors) honor repeated `match[]` selectors, restricting results to
  matching series. `start`/`end` are accepted (not applied — the label
  index is not time-partitioned).
- Native `/api/v1/series` accepts `match[]` selectors alongside its
  `metric=` form and unions repeated matchers.
- Instant-query (`/api/v1/query`) vector responses verified against VM
  for selectors, rollups, aggregations, arithmetic, `time()`,
  `vector()`, `absent()`, and empty results — no changes needed.

## 6.2.0 (2026-07-24)

The VictoriaMetrics-parity release. The PromQL engine was rewritten from
scratch and every supported construct is now verified against a live
VictoriaMetrics instance by a differential harness
(`scripts/vm_diff.exs`, 158-query corpus, exact timestamps, 1e-6 value
tolerance). Full background: `notes/promql_conformance_audit_2026-07-24.md`
and `notes/promql_vm_parity_plan_2026-07-24.md`.

### ⚠️ Behavior changes (intentional)

- **PromQL results change numerically.** The old evaluator returned
  forward-looking bucket averages; the new one implements Prometheus/VM
  semantics — last-sample-within-lookback selectors on an exact
  `start + n*step` grid, honored range windows, reset-adjusted
  `rate`/`increase`, `irate` as last-two-samples. Dashboards will show
  (correct) different values after upgrading.
- Unsupported PromQL now returns Prometheus-style
  `{"status":"error", ...}` (HTTP 400/422) instead of silent
  empty-success responses.
- Rust-engine stores now enforce schema raw retention hourly. Stores
  that relied on the previous (absent) retention will begin deleting
  expired data.
- `rate`-family bucket aggregation (native `aggregate=rate` API) uses
  carry-in bucket rates on both engines; buckets with no computable
  delta are omitted instead of filled with zero.
- NaN samples are omitted from PromQL query output (VM behavior).

### Fixed (production bugs found by the engine-retirement test migration)

- **Data corruption:** JSON `/api/v1/import` and the non-NIF Prometheus
  import path wrote every point with value and timestamp swapped on
  Rust-engine stores.
- Regex label matchers crashed the Rust NIF; negative matchers
  (`!=`, `!~`) never matched anything on either engine. A shared
  `TimelessMetrics.LabelMatch` implements all four matcher forms with
  Prometheus missing-label semantics.
- `latest/3`, `latest_multi/2,3`, and `query_aggregate/4` crashed on
  Rust-engine stores (legacy-registry routing).
- No retention was ever enforced on Rust-engine stores (unbounded
  growth).
- `transform=` was ignored on Rust query paths; samples landing exactly
  on the range end were dropped.
- `cross_series_aggregate` was silently ignored by grouped queries.
- RFC3339 `start`/`end`/`time` parameters parsed as year-as-seconds.
- Chunk-index shadowing when two chunks share `(series_id, min_ts)`
  (unreleased 6.1.3 fix, included here).

### Added — PromQL engine

- Real tokenizer + recursive-descent parser + windowed evaluator
  covering effectively the full PromQL surface: all matcher types
  (duplicates AND), `offset`, `@`, subqueries `[W:R]`, step-relative
  `[Ni]` windows; the complete rollup family incl. `delta idelta deriv
  predict_linear changes resets quantile/stddev/stdvar/present_over_time`;
  aggregations incl. `count_values`, prefix/suffix `by`/`without`;
  vector matching (`on`/`ignoring`/`group_left`/`group_right`);
  `histogram_quantile`; `label_replace`/`label_join`;
  `absent`/`absent_over_time`; `time`/`timestamp`/`scalar`/`vector`;
  clock functions; `sort`/`sort_desc`; `sgn`, trig, `deg`/`rad`/`pi`.
- MetricsQL tier: `default`/`if`/`ifnot` operators,
  `keep_metric_names`, `union`, `alias`, `label_set`, `label_del`,
  `default_rollup`, `range_*`, `running_*`, window-less rollups.
- Referee-verified VM behaviors: per-function `__name__` retention,
  implicit-zero series heads with the rollupDelta magnitude heuristic,
  duplicate-output-timeseries errors on label transforms.
- Guards: 11k points-per-series resolution cap and a raw-sample budget
  (`config :timeless_metrics, promql_max_samples:`), lookback via
  `promql_lookback_seconds` (default 300).

### Added — HTTP API

- POST support on `/api/v1/query`, `/api/v1/query_range`, and the
  `/prometheus` mirrors (form bodies).
- `/api/v1/status/buildinfo` (+ mirror) and `/api/v1/status/config`
  for Grafana flavor detection.
- Repeated `match[]` parameters on the series endpoint (union).
- Gap radar: rejected PromQL queries are counted and sampled in
  `/health/detailed` (`promql_rejected`, `promql_rejections`) so real
  traffic ranks what to implement next.

### Deprecated

- The legacy Elixir engine (`engine: :actor`/`:legacy`/`:sharded`) logs
  a deprecation warning; removal planned for 7.0. Remaining
  legacy-only features: text series, rollup tiers/`query_daily`, true
  `mode: :memory`.

## 6.1.2 (2026-07-18)

- Raw-first compaction (5.5x flush, -27% storage, narrow queries -56%),
  crash-safe via compaction manifest. Library default off;
  timeless-stack enables it.

Earlier releases: see git history.
