//! `faucet preview` — run only the source side of the first root row and emit
//! the first N records to stdout as JSON Lines.
//!
//! Child rows can't be previewed in isolation in v1: they need parent records
//! to resolve `${parent.path}` tokens. Preview the parent first, then point
//! the child at a `${file:...}` fixture if you need to drive it standalone.

use crate::cli::PreviewArgs;
use crate::error::{CliError, CliResult};
// Used only by the `sink-stdout` build's `run` (the other build refuses).
#[cfg(feature = "sink-stdout")]
use crate::config::PipelineConfig;
#[cfg(feature = "sink-stdout")]
use crate::expand::{NodeRole, expand};
#[cfg(feature = "sink-stdout")]
use crate::registry::build_source;
#[cfg(feature = "sink-stdout")]
use crate::transforms::compile_transforms;
#[cfg(feature = "sink-stdout")]
use faucet_core::stage::compile_stage;

#[cfg(feature = "sink-stdout")]
use faucet_core::{Pipeline, Sink};

/// Execute the `preview` subcommand.
#[cfg(feature = "sink-stdout")]
pub async fn run(args: PreviewArgs) -> CliResult<()> {
    use faucet_sink_stdout::{StdoutFormat, StdoutSink, StdoutSinkConfig};
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());
    let path = match args.config {
        Some(p) => p,
        None => crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?,
    };
    let cfg = PipelineConfig::from_path_async(&path, profile.as_deref()).await?;
    let auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;

    // Topology mode (#71/#72): preview the source side of each source node.
    if crate::topology::is_topology(&cfg) {
        return crate::topology::preview(&cfg, &auth, args.limit, args.allow_side_effects).await;
    }

    let cfg = crate::partition::resolve_runtime(&cfg).await?;
    let nodes = expand(&cfg)?;
    // Apply runtime row selection so `preview` previews the first root of the
    // selected run set (#370/#371/#376/#377).
    let selection =
        crate::select::RunSelection::from_args(&args.selection, cfg.selection.as_ref())?;
    let nodes = crate::select::select_nodes(
        nodes,
        &selection,
        !cfg.matrix.is_empty() || cfg.partition.is_some(),
    )?;
    let first_root = nodes
        .iter()
        .find(|n| matches!(n.role, NodeRole::Root))
        .ok_or_else(|| CliError::ParseConfig {
            path: std::path::PathBuf::from("(preview)"),
            message: "no root rows in matrix to preview".to_owned(),
        })?;
    tracing::info!(row = %first_root.id, "previewing first root row");

    let mut source_cfg = first_root.source.config.clone();
    // `${now.*}` resolves to the current instant, as it does for a run
    // (#1190 GAP1-L4).
    crate::executor::resolve_now_inplace(&mut source_cfg, chrono::Utc::now().fixed_offset())?;
    crate::preview_sample::bound_batch_size(&first_root.source.kind, &mut source_cfg, args.limit);
    let source = build_source(&first_root.source.kind, source_cfg, &auth, None).await?;
    let compiled = compile_transforms(&first_root.transforms)?
        .iter()
        .map(compile_stage)
        .collect::<Result<Vec<_>, _>>()?;
    let sample = crate::preview_sample::sample_with(
        source.as_ref(),
        &compiled,
        args.limit,
        crate::preview_sample::PREVIEW_TIMEOUT,
        args.allow_side_effects,
    )
    .await?;
    if sample.timed_out {
        tracing::warn!(
            records = sample.records.len(),
            "preview stopped after {}s before reaching --limit",
            crate::preview_sample::PREVIEW_TIMEOUT.as_secs()
        );
    }
    #[cfg(feature = "masking")]
    let limited = crate::preview_sample::mask(sample.records, first_root.masking.as_ref())?;
    #[cfg(not(feature = "masking"))]
    let limited = sample.records;
    let sink = StdoutSink::new(
        StdoutSinkConfig::new()
            .format(StdoutFormat::JsonLines)
            .flush_per_record(true),
    );
    sink.write_batch(&limited).await?;
    sink.flush().await?;

    let _ = std::marker::PhantomData::<Pipeline<'_, dyn faucet_core::Source, dyn Sink>>;
    Ok(())
}

#[cfg(not(feature = "sink-stdout"))]
pub async fn run(_args: PreviewArgs) -> CliResult<()> {
    Err(CliError::UnknownConnector {
        kind: "sink",
        name: "stdout".into(),
        available: "(preview requires faucet-cli to be built with the 'sink-stdout' feature)"
            .into(),
    })
}

#[cfg(all(test, feature = "source-csv", feature = "sink-stdout"))]
mod tests {
    #[tokio::test]
    async fn preview_selects_a_partition_generated_without_a_matrix() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("input-0.csv"), "id\n42\n").unwrap();
        let config = dir.path().join("preview.yaml");
        std::fs::write(&config, format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: '{}/input-${{partition.id}}.csv' }} }}\n  sink: {{ type: stdout, config: {{}} }}\npartition: {{ kind: offset, total: 1, chunk_size: 1 }}\n",
            dir.path().display(),
        )).unwrap();
        let cfg = crate::config::PipelineConfig::from_path_async(&config, None)
            .await
            .unwrap();
        let resolved = crate::partition::resolve_runtime(&cfg).await.unwrap();
        let generated = crate::expand::expand(&resolved).unwrap();
        assert_eq!(generated.len(), 1);
        super::run(crate::cli::PreviewArgs {
            config: Some(config),
            limit: 1,
            env_file: None,
            no_env_file: true,
            profile: None,
            selection: crate::cli::SelectionArgs {
                select: vec![generated[0].id.clone()],
                ..Default::default()
            },
            allow_side_effects: false,
        })
        .await
        .unwrap();
    }
}
