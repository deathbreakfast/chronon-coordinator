# chronon-coordinator

[![CI](https://github.com/unified-field-dev/chronon-coordinator/actions/workflows/ci.yml/badge.svg)](https://github.com/unified-field-dev/chronon-coordinator/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[GitHub](https://github.com/unified-field-dev/chronon-coordinator) · `cargo doc -p chronon-coordinator --open`

Object-safe Chronon job/run admin for hosts: backend trait, Valence-aware job builder (schedule
fluent API from Chronon), typed helpers, and a script-discovery handle over the script registry.

```toml
chronon-coordinator = { git = "https://github.com/unified-field-dev/chronon-coordinator" }
```

```rust,ignore
use chronon_coordinator::{ChrononCoordinatorBackend, JobBuilder, Scheduler};

let scheduler = Scheduler::from_inventory();
let job = JobBuilder::new(/* script handle */)
    .with_valence(/* … */)
    .name("nightly-report")
    .build()?;

let backend: std::sync::Arc<dyn ChrononCoordinatorBackend> = /* … */;
backend.upsert_job_with_valence(&valence, job).await?;
```

## About

- `ChrononCoordinatorBackend` — object-safe job/run/revision **admin** trait (persist, run-now, list; `list_runs_after` pages runs by `RunKey` cursor)
- `JobBuilder` — Valence wrapper over Chronon's preferred `chronon_scheduler::JobBuilder` (schedules)
- `Scheduler` — discovery over the script registry
- `ensure_default_jobs_embedded` / `register_default_jobs_embedded` — inventory bootstrap

## Child jobs, shards and run values

`JobBuilder` forwards the Chronon builder options for fan-out work, so a host can set them while
it captures Valence identity. Each option does what it does on `chronon_scheduler::JobBuilder`;
the [Chronon README](https://github.com/unified-field-dev/chronon#child-jobs) explains the
behaviour.

| Option | Use it to |
|--------|-----------|
| `child_of(parent_job_id)` | Make a job whose runs only a run of the parent job can spawn |
| `children(ChildPolicy { .. })` | Say whether the parent waits, what a failed child does, and who each child runs as |
| `sharded(Sharding { .. })` | Walk a cursor field in ranges, one shard run per range |
| `concurrency(n)` and `on_busy(OnBusy::..)` | Set Runs at once, and what a run does when every slot is busy |
| `params_template(json!({..}))` | Fill params from run values such as `{child.index}` when each run is created |

```rust,ignore
use chronon_coordinator::JobBuilder;
use chronon_core::{ChildPolicy, OnChildFailure};

let part = JobBuilder::new(&reindex_part())
    .with_valence(valence)
    .name("reindex-part")
    .child_of(&parent_job_id)
    .concurrency(5)
    .children(ChildPolicy {
        on_child_failure: OnChildFailure::FailParent,
        ..ChildPolicy::default()
    })
    .build()?;
backend.upsert_job_with_valence(&valence, part).await?;
```

Scripts declared with `#[chronon_coordinator_macros::script]` can bind run values to their
parameters with `#[bind("name")]`. A bound parameter takes the run's value unless the job's
params have a key with the same name:

```rust,ignore
#[chronon_coordinator_macros::script(name = "reindex_part")]
async fn reindex_part(
    ctx: Box<dyn ScriptContext>,
    #[bind("child.index")] part: u32,
    #[bind("child.count")] parts: u32,
) -> chronon_core::Result<()> {
    // SELECT ... WHERE id % parts = part
    Ok(())
}
```

A child job with `child_of` is never due on its own, and a sharded job's cursor field needs a
`CursorSource` registered on the Chronon runtime. `build` checks a params template against the
job's shape, and saving a sharded job over an unindexed field fails with `ChrononError::Cursor`.

## Examples

Canonical teaching path and run commands: [examples/README.md](examples/README.md).

## Verify

See [docs/VERIFICATION.md](docs/VERIFICATION.md) for the test map and gates. Quick check:

```bash
export CARGO_BUILD_JOBS=1
cargo test
```

## License

MIT. See [LICENSE](LICENSE), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
