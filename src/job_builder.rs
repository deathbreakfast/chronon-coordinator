//! Fluent builder for creating and scheduling jobs with Valence identity.
//!
//! Schedule construction (cron/run-once/manual, params, policies) is delegated to
//! [`chronon_scheduler::JobBuilder`]. This wrapper adds Valence actor snapshotting required
//! before [`JobBuilder::build`].

use chrono::{DateTime, Utc};
use chronon_core::{
    ChildPolicy, ChrononError, Job, MisfirePolicy, OnBusy, Result, RetryPolicy, ScriptHandle,
    Sharding,
};
use serde::Serialize;
use serde_json::Value;
use valence::Valence;

/// Serializes [`Valence::actor`](valence::Valence::actor) for persisted job lineage
/// (`Job::actor_json`, revision `changed_by_actor_json`).
///
/// Callers should prefer subsystem APIs such as
/// [`ChrononCoordinatorBackend::upsert_job_with_valence`](crate::ChrononCoordinatorBackend::upsert_job_with_valence)
/// over duplicating this at the app boundary.
///
/// # Examples
///
/// ```rust,ignore
/// use chronon_coordinator::snapshot_actor_json;
///
/// # fn snapshot(valence: &valence::Valence) -> chronon_coordinator::Result<()> {
/// let actor_json = snapshot_actor_json(valence)?;
/// # let _ = actor_json;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Returns [`ChrononError::ParamError`] when the actor fails to serialize. Messages do not
/// embed the actor body.
pub fn snapshot_actor_json(valence: &Valence) -> Result<Value> {
    serde_json::to_value(valence.actor()).map_err(Into::into)
}

/// True when `actor_json` uses the well-known System object key (case-sensitive).
fn is_system_shaped_actor(actor_json: &Value) -> bool {
    actor_json.get("System").is_some()
}

/// Rejects forged System-shaped actors on untrusted
/// [`ChrononCoordinatorBackend::upsert_job`](crate::ChrononCoordinatorBackend::upsert_job) paths.
///
/// Backend implementations should call this before persisting caller-supplied
/// [`Job::actor_json`]. Trusted in-process callers with a live [`Valence`] should use
/// [`ChrononCoordinatorBackend::upsert_job_with_valence`](crate::ChrononCoordinatorBackend::upsert_job_with_valence)
/// (which snapshots via [`snapshot_job_actor_from_valence`]) instead.
///
/// # Errors
///
/// Returns [`ChrononError::ParamError`] with a stable message when `actor_json` is System-shaped.
pub fn validate_external_job_actor_json(actor_json: &Value) -> Result<()> {
    if is_system_shaped_actor(actor_json) {
        return Err(ChrononError::ParamError(
            "external upsert cannot use System-shaped actor_json".into(),
        ));
    }
    Ok(())
}

/// Overwrites [`Job::actor_json`] from `valence`, matching [`JobBuilder::build`].
///
/// Use from [`ChrononCoordinatorBackend::upsert_job_with_valence`](crate::ChrononCoordinatorBackend::upsert_job_with_valence)
/// before persisting; do not re-run [`validate_external_job_actor_json`] on the snapshot.
///
/// # Errors
///
/// Returns [`ChrononError::ParamError`] when the actor fails to serialize.
pub fn snapshot_job_actor_from_valence(job: &mut Job, valence: &Valence) -> Result<()> {
    job.actor_json = snapshot_actor_json(valence)?;
    Ok(())
}

/// Builder for creating a scheduled job with Valence identity capture.
///
/// Schedule fields are built by [`chronon_scheduler::JobBuilder`] (preferred Chronon construction
/// API). This type requires [`JobBuilder::with_valence`] and [`JobBuilder::name`] before
/// [`JobBuilder::build`].
///
/// # Examples
///
/// ```rust,ignore
/// # fn build(handle: chronon_core::ScriptHandle<()>, valence: valence::Valence) -> chronon_coordinator::Result<()> {
/// use chronon_coordinator::JobBuilder;
///
/// let job = JobBuilder::new(&handle)
///     .with_valence(valence)
///     .name("nightly-report")
///     .cron("0 0 * * * *")?
///     .timezone("UTC")
///     .build()?;
/// # let _ = job;
/// # Ok(())
/// # }
/// ```
#[must_use = "build the Job with JobBuilder::build"]
pub struct JobBuilder<P> {
    inner: chronon_scheduler::JobBuilder<P>,
    valence: Option<Valence>,
}

impl<P> JobBuilder<P>
where
    P: Serialize,
{
    /// Create a new job builder for the given script.
    pub fn new(handle: &ScriptHandle<P>) -> Self {
        Self {
            inner: chronon_scheduler::JobBuilder::new(handle),
            valence: None,
        }
    }

    /// Set the Valence context for identity capture.
    pub fn with_valence(mut self, valence: Valence) -> Self {
        self.valence = Some(valence);
        self
    }

    /// Borrow the configured Valence (required before [`Self::build`]).
    pub fn valence(&self) -> Option<&Valence> {
        self.valence.as_ref()
    }

    /// Set the job name (unique per deployment).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.inner = self.inner.name(name);
        self
    }

    /// Set the cron schedule.
    ///
    /// # Errors
    ///
    /// Returns [`ChrononError::InvalidCron`] when `expr` is not a valid cron expression.
    pub fn cron(mut self, expr: &str) -> Result<Self> {
        self.inner = self.inner.cron(expr)?;
        Ok(self)
    }

    /// Set the timezone for cron evaluation.
    pub fn timezone(mut self, tz: impl Into<String>) -> Self {
        self.inner = self.inner.timezone(tz);
        self
    }

    /// Schedule a one-time execution at the specified time.
    pub fn run_once_at(mut self, at: DateTime<Utc>) -> Self {
        self.inner = self.inner.run_once_at(at);
        self
    }

    /// Set the job to manual-only (no automatic scheduling).
    pub fn manual(mut self) -> Self {
        self.inner = self.inner.manual();
        self
    }

    /// Make this a child job of the job with `parent_job_id`: never due on its own, its runs
    /// are spawned by runs of the parent (`ctx.children(name).spawn(..)`). A child job always
    /// queues when its Runs at once is full ([`OnBusy::Queue`] is set on build).
    pub fn child_of(mut self, parent_job_id: impl Into<String>) -> Self {
        self.inner = self.inner.child_of(parent_job_id);
        self
    }

    /// Set how this child job's sets relate to the parent run that spawns them (whether the
    /// parent waits, failure and retry rules, the `then` job, and who each child runs as).
    /// Only valid with [`Self::child_of`].
    pub fn children(mut self, policy: ChildPolicy) -> Self {
        self.inner = self.inner.children(policy);
        self
    }

    /// Set the script parameters.
    pub fn params(mut self, params: P) -> Self {
        self.inner = self.inner.params(params);
        self
    }

    /// Set the job's params as raw JSON with `{name}` run-value placeholders.
    ///
    /// Same field as [`Self::params`], and wins over it when both are set. Each run resolves
    /// the placeholders when it's created (see `chronon_core::template`); [`Self::build`] checks
    /// the template against the job's shape.
    pub fn params_template(mut self, template: Value) -> Self {
        self.inner = self.inner.params_template(template);
        self
    }

    /// Set the execution pool (for distributed mode).
    pub fn pool(mut self, pool: impl Into<String>) -> Self {
        self.inner = self.inner.pool(pool);
        self
    }

    /// Set the target region (for distributed mode).
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.inner = self.inner.region(region);
        self
    }

    /// Set maximum concurrent runs.
    ///
    /// Enforced when a worker claims a run: a queued run of a full job waits until a run of
    /// the same job finishes.
    pub fn concurrency(mut self, max: i32) -> Self {
        self.inner = self.inner.concurrency(max);
        self
    }

    /// Set what a tick or Run now does when every slot is busy. Defaults to
    /// [`OnBusy::Skip`].
    pub fn on_busy(mut self, on_busy: OnBusy) -> Self {
        self.inner = self.inner.on_busy(on_busy);
        self
    }

    /// Set execution timeout in milliseconds.
    pub fn timeout_ms(mut self, ms: i64) -> Self {
        self.inner = self.inner.timeout_ms(ms);
        self
    }

    /// Set the retry policy for failed runs.
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.inner = self.inner.retry_policy(policy);
        self
    }

    /// Set the misfire policy for missed runs.
    pub fn misfire_policy(mut self, policy: MisfirePolicy) -> Self {
        self.inner = self.inner.misfire_policy(policy);
        self
    }

    /// Make this a sharded job: each run walks `sharding.cursor` in ranges of
    /// `rows_per_shard`, one shard run per range, with at most [`Self::concurrency`] shards
    /// queued or running at once. Sharded jobs always queue when their slots are busy
    /// (`OnBusy::Queue`).
    ///
    /// The cursor field needs a `CursorSource` registered on the Chronon runtime, and it must be
    /// indexed; saving the job fails with [`ChrononError::Cursor`] otherwise.
    pub fn sharded(mut self, sharding: Sharding) -> Self {
        self.inner = self.inner.sharded(sharding);
        self
    }

    /// Disable the job (it won't run until enabled).
    pub fn disabled(mut self) -> Self {
        self.inner = self.inner.disabled();
        self
    }

    /// Build the final `Job` payload, snapshotting Valence into `actor_json`.
    ///
    /// # Errors
    ///
    /// - [`ChrononError::ParamError`] when name or valence is missing
    /// - [`ChrononError::InvalidCron`] / [`ChrononError::InvalidTimezone`] from schedule construction
    /// - [`ChrononError::Template`] when the params hold a malformed `{name}` placeholder, an
    ///   unknown run value, or one the job's shape can't have
    /// - [`ChrononError::ParamError`] when params or actor snapshot fail to serialize
    /// - [`ChrononError::ParamError`] when a [`Sharding`] has `rows_per_shard` of 0
    pub fn build(self) -> Result<Job> {
        let valence = self
            .valence
            .ok_or_else(|| ChrononError::ParamError("valence context is required".to_string()))?;

        let mut job = self.inner.build()?;
        snapshot_job_actor_from_valence(&mut job, &valence)?;
        Ok(job)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use valence::{Actor, InMemoryBackend};

    fn test_valence() -> Valence {
        Valence::builder()
            .add_backend("default", Arc::new(InMemoryBackend::new()))
            .with_actor(Actor::System {
                operation: "job_builder_test".into(),
            })
            .build()
            .expect("valence")
    }

    #[test]
    fn validate_external_job_actor_json_rejects_forged_system() {
        let forged = serde_json::json!({"System": {"operation": "evil"}});
        let err = validate_external_job_actor_json(&forged).unwrap_err();
        assert!(err.to_string().contains("System"));
    }

    #[test]
    fn validate_external_job_actor_json_allows_service_actor() {
        let service = serde_json::json!({"Service": {"name": "chronon_api"}});
        validate_external_job_actor_json(&service).expect("service actor");
    }

    #[test]
    fn snapshot_job_actor_from_valence_matches_build() {
        let valence = test_valence();
        let built = JobBuilder::new(&ScriptHandle::<()>::new("probe"))
            .with_valence(valence.clone())
            .name("probe")
            .manual()
            .build()
            .expect("build");
        let mut job = Job::new("probe", "probe");
        snapshot_job_actor_from_valence(&mut job, &valence).expect("snapshot");
        assert_eq!(job.actor_json, built.actor_json);
    }

    #[test]
    fn child_of_and_children_round_trip() {
        let policy = ChildPolicy {
            on_child_failure: chronon_core::OnChildFailure::StopSiblings,
            then: Some("report-job".into()),
            ..ChildPolicy::default()
        };
        let job = JobBuilder::new(&ScriptHandle::<()>::new("part"))
            .with_valence(test_valence())
            .name("part")
            .child_of("parent-job")
            .concurrency(5)
            .on_busy(OnBusy::Skip)
            .children(policy.clone())
            .build()
            .expect("build");
        assert_eq!(
            job.schedule_kind,
            chronon_core::ScheduleKind::Child {
                parent_job_id: "parent-job".into()
            }
        );
        assert_eq!(job.on_busy, OnBusy::Queue, "child jobs always queue");
        assert_eq!(job.child_policy(), policy);
    }

    #[test]
    fn build_on_busy_round_trips() {
        for on_busy in [OnBusy::Skip, OnBusy::QueueOne, OnBusy::Queue] {
            let job = JobBuilder::new(&ScriptHandle::<()>::new("probe"))
                .with_valence(test_valence())
                .name("probe")
                .manual()
                .concurrency(2)
                .on_busy(on_busy)
                .build()
                .expect("build");
            assert_eq!(job.on_busy, on_busy);
            assert_eq!(job.concurrency, 2);
        }
    }

    #[test]
    fn build_missing_valence_is_param_error() {
        let err = JobBuilder::new(&ScriptHandle::<()>::new("probe"))
            .name("probe")
            .manual()
            .build()
            .unwrap_err();
        match err {
            ChrononError::ParamError(msg) => assert!(msg.contains("valence")),
            other => panic!("expected ParamError, got {other}"),
        }
    }

    #[test]
    fn build_missing_name_is_param_error() {
        let err = JobBuilder::new(&ScriptHandle::<()>::new("probe"))
            .with_valence(test_valence())
            .manual()
            .build()
            .unwrap_err();
        match err {
            ChrononError::ParamError(msg) => assert!(msg.contains("job name")),
            other => panic!("expected ParamError, got {other}"),
        }
    }

    #[test]
    fn params_template_builds_and_is_checked_happy() {
        let handle = ScriptHandle::<Value>::new("export");
        let job = JobBuilder::new(&handle)
            .with_valence(test_valence())
            .name("export")
            .cron("0 0 * * * *")
            .expect("cron")
            .params_template(serde_json::json!({"tag": "{job.name}-{run.attempt}"}))
            .build()
            .expect("build");
        assert_eq!(job.params_json["tag"], "{job.name}-{run.attempt}");
    }

    #[test]
    fn params_template_child_value_on_cron_job_is_template_error_sad() {
        let handle = ScriptHandle::<Value>::new("export");
        let err = JobBuilder::new(&handle)
            .with_valence(test_valence())
            .name("export")
            .cron("0 0 * * * *")
            .expect("cron")
            .params_template(serde_json::json!({"i": "{child.index}"}))
            .build()
            .unwrap_err();
        assert!(
            matches!(err, ChrononError::Template { ref param, ref name, .. } if param == "i" && name == "child.index"),
            "{err}"
        );
    }

    #[test]
    fn sharded_job_queues_and_keeps_settings() {
        let sharding = Sharding {
            cursor: chronon_core::Cursor {
                field: "Photo.id".into(),
                order: chronon_core::CursorOrder::Ascending,
            },
            rows_per_shard: 5_000,
            checkpoint_every: 500,
            on_shard_failure: chronon_core::OnShardFailure::PauseAfterRetries,
        };
        let job = JobBuilder::new(&ScriptHandle::<()>::new("probe"))
            .with_valence(test_valence())
            .name("probe")
            .manual()
            .concurrency(2)
            .sharded(sharding.clone())
            .build()
            .expect("build");
        assert_eq!(job.on_busy, chronon_core::OnBusy::Queue);
        assert_eq!(job.concurrency, 2);
        assert_eq!(job.sharding().expect("decode"), Some(sharding));
    }
}
