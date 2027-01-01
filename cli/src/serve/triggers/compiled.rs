//! Validated form of a [`TriggersFile`]. `compile` surfaces every problem at
//! startup (unique names, webhook-path collisions, resolvable pipeline ref,
//! interval/threshold bounds, missing backend feature) so a watcher never fails
//! mid-run from a config mistake. Pure (no IO except reading a path's existence,
//! which is done by the caller; here we only validate shapes).
//!
//! Name charset: trigger names must match `^[A-Za-z0-9_-]+$`; they are embedded
//! verbatim into the webhook route `/v1/triggers/{name}`, so whitespace or slashes
//! would silently break routing.

use super::spec::{PipelineRef, QueueSpec, StoreSpec, TriggerKind, TriggerSpec, TriggersFile};
use std::collections::HashSet;

#[derive(Debug)]
pub struct CompiledTriggers {
    pub triggers: Vec<CompiledTrigger>,
}

#[derive(Debug, Clone)]
pub struct CompiledTrigger {
    pub spec: TriggerSpec,
    /// For webhook triggers: the route path `/v1/triggers/{name}`.
    pub webhook_path: Option<String>,
}

impl CompiledTrigger {
    pub fn name(&self) -> &str {
        &self.spec.name
    }
    pub fn kind_label(&self) -> &'static str {
        match self.spec.kind {
            TriggerKind::ObjectArrival { .. } => "object_arrival",
            TriggerKind::Webhook { .. } => "webhook",
            TriggerKind::QueueDepth { .. } => "queue_depth",
            TriggerKind::DatasetUpdated { .. } => "dataset_updated",
        }
    }
}

impl CompiledTriggers {
    /// Validate a parsed file. `err` strings are user-facing.
    pub fn compile(file: TriggersFile) -> Result<Self, String> {
        if file.version != 1 {
            return Err(format!(
                "triggers: unsupported version {} (expected 1)",
                file.version
            ));
        }
        let mut names = HashSet::new();
        let mut compiled = Vec::with_capacity(file.triggers.len());

        for t in file.triggers {
            if t.name.trim().is_empty() {
                return Err("triggers: a trigger has an empty `name`".into());
            }
            if !t
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                return Err(format!(
                    "triggers: invalid trigger name '{}' (letters, digits, '_' and '-' only)",
                    t.name
                ));
            }
            if !names.insert(t.name.clone()) {
                return Err(format!("triggers: duplicate trigger name '{}'", t.name));
            }
            // Exactly one of a pipeline ref and a template; the ref non-empty.
            match (&t.config, &t.template) {
                (Some(_), Some(_)) => {
                    return Err(format!(
                        "triggers: '{}' sets both `config` and `template`; pick one",
                        t.name
                    ));
                }
                (None, None) => {
                    return Err(format!(
                        "triggers: '{}' needs a `config` or a `template`",
                        t.name
                    ));
                }
                (Some(PipelineRef::Path(p)), None) if p.trim().is_empty() => {
                    return Err(format!("triggers: '{}' has an empty config path", t.name));
                }
                (Some(PipelineRef::Inline(v)), None) if !v.is_object() => {
                    return Err(format!(
                        "triggers: '{}' inline config must be a mapping",
                        t.name
                    ));
                }
                (None, Some(tpl)) => {
                    require_feature(&t.name, "templates")?;
                    if tpl.id.trim().is_empty() {
                        return Err(format!("triggers: '{}' template id is empty", t.name));
                    }
                    for (what, v) in [
                        ("version", &tpl.version),
                        ("sink_version", &tpl.sink_version),
                        ("overlay_version", &tpl.overlay_version),
                    ] {
                        if v.as_deref()
                            .is_some_and(|v| v.trim().parse::<u32>().is_ok())
                        {
                            tracing::warn!(
                                trigger = %t.name,
                                template = %tpl.id,
                                "trigger pins `{what}` by number: a numbered version without a \
                                 label may be pruned once newer versions are registered — pin a \
                                 channel (e.g. `prod`) instead"
                            );
                        }
                    }
                    if tpl.allow_untested {
                        if t.tenants.is_some() {
                            return Err(format!(
                                "triggers: '{}' sets `allow_untested` and `tenants` — a run made \
                                 for a tenant never runs a version whose tests are not passing",
                                t.name
                            ));
                        }
                        tracing::warn!(
                            trigger = %t.name,
                            template = %tpl.id,
                            "trigger sets `allow_untested`: its runs may execute a template version \
                             whose tests are not passing (each such run is labelled and audited)"
                        );
                    }
                }
                _ => {}
            }
            crate::serve::history::labels::check_submitted(&t.run.labels, false)
                .map_err(|e| format!("triggers: '{}' run.labels: {e}", t.name))?;
            if let Err(e) = crate::serve::runner::check_run_timeout(t.run.timeout_secs) {
                return Err(format!("triggers: '{}' run.{e}", t.name));
            }
            if let Some(sel) = &t.tenants {
                require_feature(&t.name, "tenants")?;
                sel.validate()
                    .map_err(|e| format!("triggers: '{}' {e}", t.name))?;
            }

            let webhook_path = match &t.kind {
                TriggerKind::ObjectArrival {
                    poll_interval_secs,
                    poll_timeout_secs,
                    max_objects_per_poll,
                    store,
                    ..
                } => {
                    if *max_objects_per_poll == Some(0) {
                        return Err(format!(
                            "triggers: '{}' max_objects_per_poll must be >= 1",
                            t.name
                        ));
                    }
                    if *poll_interval_secs == 0 {
                        return Err(format!(
                            "triggers: '{}' poll_interval_secs must be >= 1",
                            t.name
                        ));
                    }
                    validate_poll_timeout(&t.name, *poll_timeout_secs)?;
                    require_feature(&t.name, store_feature(store))?;
                    validate_store(&t.name, store)?;
                    None
                }
                TriggerKind::Webhook { methods, .. } => {
                    if methods.is_empty() {
                        return Err(format!("triggers: '{}' methods must not be empty", t.name));
                    }
                    for m in methods {
                        let mu = m.to_ascii_uppercase();
                        if mu != "POST" && mu != "PUT" {
                            return Err(format!(
                                "triggers: '{}' unsupported webhook method '{}' (POST|PUT)",
                                t.name, m
                            ));
                        }
                    }
                    // Paths are unique because trigger names are already deduplicated above.
                    let path = format!("/v1/triggers/{}", t.name);
                    Some(path)
                }
                TriggerKind::QueueDepth {
                    poll_interval_secs,
                    poll_timeout_secs,
                    queue,
                    threshold,
                } => {
                    if *poll_interval_secs == 0 {
                        return Err(format!(
                            "triggers: '{}' poll_interval_secs must be >= 1",
                            t.name
                        ));
                    }
                    validate_poll_timeout(&t.name, *poll_timeout_secs)?;
                    if *threshold == 0 {
                        return Err(format!("triggers: '{}' threshold must be >= 1", t.name));
                    }
                    require_feature(&t.name, queue_feature(queue))?;
                    validate_queue(&t.name, queue)?;
                    None
                }
                TriggerKind::DatasetUpdated { .. } => {
                    validate_dataset_updated(&t)?;
                    None
                }
            };

            compiled.push(CompiledTrigger {
                spec: t,
                webhook_path,
            });
        }
        Ok(Self { triggers: compiled })
    }

    pub fn webhooks(&self) -> impl Iterator<Item = &CompiledTrigger> {
        self.triggers.iter().filter(|t| t.webhook_path.is_some())
    }
}

fn store_feature(store: &StoreSpec) -> &'static str {
    match store {
        StoreSpec::S3 { .. } | StoreSpec::Gcs { .. } => "triggers-object-store",
    }
}

fn queue_feature(queue: &QueueSpec) -> &'static str {
    match queue {
        QueueSpec::Redis { .. } => "triggers-redis",
        QueueSpec::Kafka { .. } => "triggers-kafka",
    }
}

/// Validates that non-optional string fields in a `StoreSpec` are non-empty.
fn validate_store(name: &str, store: &StoreSpec) -> Result<(), String> {
    match store {
        StoreSpec::S3 { bucket, .. } => {
            if bucket.trim().is_empty() {
                return Err(format!("triggers: '{name}' store bucket must not be empty"));
            }
        }
        StoreSpec::Gcs { bucket, .. } => {
            if bucket.trim().is_empty() {
                return Err(format!("triggers: '{name}' store bucket must not be empty"));
            }
        }
    }
    Ok(())
}

/// Validates that non-optional string fields in a `QueueSpec` are non-empty.
fn validate_queue(name: &str, queue: &QueueSpec) -> Result<(), String> {
    match queue {
        QueueSpec::Redis { url, key, .. } => {
            if url.trim().is_empty() {
                return Err(format!("triggers: '{name}' queue url must not be empty"));
            }
            if key.trim().is_empty() {
                return Err(format!("triggers: '{name}' queue key must not be empty"));
            }
        }
        QueueSpec::Kafka {
            brokers,
            topic,
            group,
        } => {
            if brokers.trim().is_empty() {
                return Err(format!(
                    "triggers: '{name}' queue brokers must not be empty"
                ));
            }
            if topic.trim().is_empty() {
                return Err(format!("triggers: '{name}' queue topic must not be empty"));
            }
            if group.trim().is_empty() {
                return Err(format!("triggers: '{name}' queue group must not be empty"));
            }
        }
    }
    Ok(())
}

/// Validate a `dataset_updated` trigger (#1184).
fn validate_dataset_updated(t: &TriggerSpec) -> Result<(), String> {
    use super::dataset_state::{Params, reference_id};
    let TriggerKind::DatasetUpdated {
        datasets,
        max_wait_secs,
        quiet_secs,
        within_secs,
        max_chain_depth,
        poll_interval_secs,
        poll_timeout_secs,
        ..
    } = &t.kind
    else {
        return Ok(());
    };
    let name = &t.name;
    if datasets.is_empty() {
        return Err(format!(
            "triggers: '{name}' datasets must name at least one dataset"
        ));
    }
    let mut seen = HashSet::new();
    for d in datasets {
        if d.trim().is_empty() {
            return Err(format!("triggers: '{name}' has an empty dataset reference"));
        }
        if d.chars().any(char::is_control) {
            return Err(format!(
                "triggers: '{name}' dataset reference holds a control character"
            ));
        }
        if !seen.insert(reference_id(d)) {
            return Err(format!(
                "triggers: '{name}' lists dataset '{}' twice (a catalog id and its URI name the \
                 same dataset)",
                crate::serve::history::catalog::display_uri(d.trim())
            ));
        }
    }
    if *poll_interval_secs == 0 {
        return Err(format!(
            "triggers: '{name}' poll_interval_secs must be >= 1"
        ));
    }
    validate_poll_timeout(name, *poll_timeout_secs)?;
    if *within_secs == 0 {
        return Err(format!("triggers: '{name}' within_secs must be >= 1"));
    }
    if *max_chain_depth == 0 {
        return Err(format!("triggers: '{name}' max_chain_depth must be >= 1"));
    }
    const DAY: u64 = 86_400;
    if *quiet_secs > DAY || max_wait_secs.is_some_and(|m| m > 7 * DAY) || *within_secs > 365 * DAY {
        return Err(format!(
            "triggers: '{name}' quiet_secs, max_wait_secs or within_secs is out of range \
             (quiet_secs <= 1 day, max_wait_secs <= 7 days, within_secs <= 365 days)"
        ));
    }
    if let Some(m) = max_wait_secs
        && m < quiet_secs
    {
        return Err(format!(
            "triggers: '{name}' max_wait_secs ({m}) must be >= quiet_secs ({quiet_secs})"
        ));
    }
    if let Some(p) = Params::from_kind(&t.kind)
        && p.max_wait_secs > 7 * DAY
    {
        return Err(format!(
            "triggers: '{name}' max_wait_secs (10 x quiet_secs by default) must be <= 7 days"
        ));
    }
    Ok(())
}

fn validate_poll_timeout(name: &str, secs: Option<u64>) -> Result<(), String> {
    if secs == Some(0) {
        return Err(format!(
            "triggers: '{name}' poll_timeout_secs must be >= 1 (omit it for the default)"
        ));
    }
    Ok(())
}

/// Returns Ok if the named feature is compiled in; else a clear error naming it.
fn require_feature(trigger: &str, feature: &str) -> Result<(), String> {
    let compiled = match feature {
        "triggers" => cfg!(feature = "triggers"),
        "triggers-object-store" => cfg!(feature = "triggers-object-store"),
        "triggers-redis" => cfg!(feature = "triggers-redis"),
        "triggers-kafka" => cfg!(feature = "triggers-kafka"),
        "templates" => cfg!(feature = "templates"),
        "tenants" => cfg!(feature = "tenants"),
        _ => true,
    };
    if compiled {
        Ok(())
    } else {
        Err(format!(
            "triggers: '{trigger}' requires a build with the `{feature}` feature"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(yaml: &str) -> TriggersFile {
        crate::yaml::from_str(yaml).unwrap()
    }

    fn compile_err(yaml: &str) -> String {
        CompiledTriggers::compile(file(yaml)).unwrap_err()
    }

    #[test]
    fn an_object_arrival_cap_of_zero_is_refused() {
        let err = compile_err(
            "version: 1\ntriggers:\n  - name: t\n    type: object_arrival\n    max_objects_per_poll: 0\n    store: { type: s3, bucket: b }\n    config: ./x.yaml\n",
        );
        assert!(err.contains("max_objects_per_poll must be >= 1"), "{err}");
    }

    #[test]
    fn config_template_and_tenants_are_validated() {
        let base = "version: 1\ntriggers:\n  - name: t\n    type: webhook\n";
        assert!(
            compile_err(&format!(
                "{base}    config: ./x.yaml\n    template: {{ id: a }}\n"
            ))
            .contains("both")
        );
        assert!(compile_err(base).contains("needs a `config` or a `template`"));
        assert!(
            compile_err(&format!("{base}    template: {{ id: \" \" }}\n"))
                .contains("template id is empty")
        );
        #[cfg(feature = "templates")]
        {
            CompiledTriggers::compile(file(&format!(
                "{base}    template: {{ id: tpl, allow_untested: true }}\n"
            )))
            .expect("allowed, with a warning");
            #[cfg(feature = "tenants")]
            assert!(
                compile_err(&format!(
                    "{base}    template: {{ id: tpl, allow_untested: true }}\n    tenants: all\n"
                ))
                .contains("never runs a version")
            );
        }
        assert!(
            compile_err(&format!("{base}    config: ./x.yaml\n    tenants: every\n"))
                .contains("\"all\"")
        );
        let ok = CompiledTriggers::compile(file(&format!(
            "{base}    template: {{ id: tpl }}\n    tenants: all\n"
        )))
        .unwrap();
        assert!(ok.triggers[0].spec.template.is_some());
    }

    #[test]
    fn static_run_labels_are_checked_at_load() {
        let base = "version: 1\ntriggers:\n  - name: t\n    type: webhook\n    config: ./x.yaml\n    run:\n      labels:\n";
        assert!(compile_err(&format!("{base}        template: x\n")).contains("set by the server"));
        let long = "k".repeat(64);
        assert!(compile_err(&format!("{base}        {long}: v\n")).contains("run.labels"));
        CompiledTriggers::compile(file(&format!("{base}        team: data\n"))).unwrap();
    }

    #[test]
    fn rejects_duplicate_names() {
        let f = file(
            "version: 1\ntriggers:\n  - { name: a, type: webhook, config: ./x.yaml }\n  - { name: a, type: webhook, config: ./y.yaml }\n",
        );
        let err = CompiledTriggers::compile(f).unwrap_err();
        assert!(err.contains("duplicate trigger name 'a'"), "{err}");
    }

    #[test]
    fn rejects_bad_version() {
        let f = file("version: 2\ntriggers: []\n");
        assert!(
            CompiledTriggers::compile(f)
                .unwrap_err()
                .contains("version")
        );
    }

    #[test]
    fn webhook_gets_path_and_collisions_rejected() {
        // Two webhooks with distinct names → distinct paths, both compile.
        let f = file(
            "version: 1\ntriggers:\n  - { name: a, type: webhook, config: ./x.yaml }\n  - { name: b, type: webhook, config: ./y.yaml }\n",
        );
        let c = CompiledTriggers::compile(f).unwrap();
        assert_eq!(c.webhooks().count(), 2);
        assert_eq!(
            c.triggers[0].webhook_path.as_deref(),
            Some("/v1/triggers/a")
        );
        assert_eq!(
            c.triggers[1].webhook_path.as_deref(),
            Some("/v1/triggers/b")
        );
    }

    #[test]
    fn rejects_zero_threshold() {
        let f = file(
            "version: 1\ntriggers:\n  - name: q\n    type: queue_depth\n    config: ./x.yaml\n    threshold: 0\n    queue: { type: redis, url: \"redis://x\", key: k }\n",
        );
        // Only assert the threshold check when the redis backend is compiled;
        // otherwise the missing-feature error fires first (also acceptable).
        let err = CompiledTriggers::compile(f).unwrap_err();
        assert!(
            err.contains("threshold must be >= 1") || err.contains("triggers-redis"),
            "{err}"
        );
    }

    /// #1190 SERVE-AUTO-L5: a zero run timeout would cancel every run at once.
    #[test]
    fn rejects_a_zero_run_timeout() {
        let err = compile_err(
            "version: 1\ntriggers:\n  - name: w\n    type: webhook\n    config: ./x.yaml\n    run:\n      timeout_secs: 0\n",
        );
        // The bound moved into `check_run_timeout` (one message for every
        // entry that takes a run timeout): zero is still refused, with it.
        assert!(
            err.contains("run.timeout_secs must be between 1 and"),
            "{err}"
        );
    }

    #[test]
    fn rejects_a_zero_poll_timeout() {
        for kind in [
            "object_arrival\n    store: { type: s3, bucket: b }",
            "queue_depth\n    queue: { type: redis, url: \"redis://x\", key: k }",
        ] {
            let err = compile_err(&format!(
                "version: 1\ntriggers:\n  - name: p\n    type: {kind}\n    config: ./x.yaml\n    poll_timeout_secs: 0\n"
            ));
            assert!(err.contains("poll_timeout_secs must be >= 1"), "{err}");
        }
    }

    #[test]
    fn rejects_empty_webhook_methods() {
        let f = file(
            "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    config: ./x.yaml\n    methods: []\n",
        );
        let err = CompiledTriggers::compile(f).unwrap_err();
        assert!(err.contains("methods must not be empty"), "{err}");
    }

    #[test]
    fn rejects_empty_bucket() {
        let f = file(
            "version: 1\ntriggers:\n  - name: obj\n    type: object_arrival\n    config: ./x.yaml\n    store: { type: s3, bucket: \"\" }\n",
        );
        let err = CompiledTriggers::compile(f).unwrap_err();
        assert!(
            err.contains("store bucket must not be empty") || err.contains("triggers-object-store"),
            "{err}"
        );
    }

    #[test]
    fn rejects_empty_redis_url() {
        let f = file(
            "version: 1\ntriggers:\n  - name: q\n    type: queue_depth\n    config: ./x.yaml\n    queue: { type: redis, url: \"\", key: k }\n",
        );
        let err = CompiledTriggers::compile(f).unwrap_err();
        assert!(
            err.contains("queue url must not be empty") || err.contains("triggers-redis"),
            "{err}"
        );
    }

    #[test]
    fn rejects_name_with_slash() {
        let f = file(
            "version: 1\ntriggers:\n  - { name: \"foo/bar\", type: webhook, config: ./x.yaml }\n",
        );
        let err = CompiledTriggers::compile(f).unwrap_err();
        assert!(err.contains("invalid trigger name 'foo/bar'"), "{err}");
    }

    fn dataset(extra: &str) -> String {
        format!(
            "version: 1\ntriggers:\n  - name: t\n    type: dataset_updated\n    config: ./x.yaml\n{extra}"
        )
    }

    #[test]
    fn a_dataset_trigger_compiles_with_defaults() {
        let c = CompiledTriggers::compile(file(&dataset(
            "    datasets: [3f9a1c0b7d2e4a61, 'bigquery://proj/warehouse/customers']\n",
        )))
        .unwrap();
        assert_eq!(c.triggers[0].kind_label(), "dataset_updated");
        let p = super::super::dataset_state::Params::from_kind(&c.triggers[0].spec.kind).unwrap();
        assert_eq!(p.quiet_secs, 60);
        assert_eq!(p.max_wait_secs, 600, "10 x quiet_secs by default");
        assert_eq!(p.within_secs, 86_400);
        assert_eq!((p.min_records, p.max_quarantined), (1, 0));
        assert!(p.require_completed_run);
        assert_eq!(p.max_chain_depth, 8);
        assert_eq!(p.poll_interval_secs, 15);
        assert_eq!(p.datasets[0], "3f9a1c0b7d2e4a61");
        assert_eq!(p.datasets[1].len(), 16);
    }

    #[test]
    fn a_dataset_trigger_refuses_bad_settings() {
        let none = compile_err(&dataset("    datasets: []\n"));
        assert!(none.contains("at least one dataset"), "{none}");
        let empty = compile_err(&dataset("    datasets: [' ']\n"));
        assert!(empty.contains("empty dataset reference"), "{empty}");
        let twice = compile_err(&dataset(
            "    datasets: [3f9a1c0b7d2e4a61, 3f9a1c0b7d2e4a61]\n",
        ));
        assert!(twice.contains("twice"), "{twice}");
        // A URI and the id it hashes to are the same dataset.
        let uri = "s3://b/p";
        let id = crate::serve::history::catalog::dataset_id(uri);
        let same = compile_err(&dataset(&format!("    datasets: ['{uri}', {id}]\n")));
        assert!(same.contains("twice"), "{same}");
        for (field, msg) in [
            ("poll_interval_secs: 0", "poll_interval_secs must be >= 1"),
            ("poll_timeout_secs: 0", "poll_timeout_secs must be >= 1"),
            ("within_secs: 0", "within_secs must be >= 1"),
            ("max_chain_depth: 0", "max_chain_depth must be >= 1"),
            (
                "quiet_secs: 100\n    max_wait_secs: 10",
                "max_wait_secs (10) must be >= quiet_secs (100)",
            ),
            ("quiet_secs: 90000", "out of range"),
            ("max_wait_secs: 700000", "out of range"),
        ] {
            let err = compile_err(&dataset(&format!("    datasets: [a1]\n    {field}\n")));
            assert!(err.contains(msg), "{field}: {err}");
        }
    }

    #[test]
    fn any_with_several_datasets_is_allowed() {
        CompiledTriggers::compile(file(&dataset(
            "    datasets: [a1, b2]\n    wait_for: any\n",
        )))
        .unwrap();
    }

    #[test]
    fn a_dataset_trigger_needs_a_pipeline_like_any_other() {
        let err = compile_err(
            "version: 1\ntriggers:\n  - name: t\n    type: dataset_updated\n    datasets: [a1]\n",
        );
        assert!(err.contains("needs a `config` or a `template`"), "{err}");
    }
    #[test]
    fn a_dataset_reference_with_a_control_character_is_refused() {
        let err = compile_err(&dataset("    datasets: [\"a\\u0007b\"]\n"));
        assert!(err.contains("holds a control character"), "{err}");
    }

    #[test]
    fn the_default_max_wait_is_held_to_seven_days() {
        // quiet_secs is allowed up to a day, but the default max wait is ten
        // times it, which is past the seven-day ceiling.
        let err = compile_err(&dataset("    datasets: [a1]\n    quiet_secs: 70000\n"));
        assert!(
            err.contains("10 x quiet_secs by default") && err.contains("<= 7 days"),
            "{err}"
        );
        // An explicit max wait inside the ceiling is accepted for the same quiet period.
        CompiledTriggers::compile(file(&dataset(
            "    datasets: [a1]\n    quiet_secs: 70000\n    max_wait_secs: 80000\n",
        )))
        .unwrap();
    }
}
