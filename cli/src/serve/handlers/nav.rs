//! `GET /v1/nav/counts` (#1190, SERVE-API-M4): the sidebar's badge numbers in
//! one cheap read, instead of a request per badge from every open tab.
//!
//! A number is `null` when the principal may not read that resource, the
//! feature is not built in, or the source failed (the badge is hidden, as the
//! console does today on a failed call). Cached 5 seconds per (tenant scope,
//! role): a display value, never something that decides.

use crate::serve::error::ServeError;
use crate::serve::rbac::{AuthContext, Permission};
use crate::serve::state::ServerState;
use axum::Json;
use axum::extract::{Extension, Query, State};
use serde::Deserialize;
use serde_json::{Value, json};

/// `?tenant=` narrows the counts to one tenant (an unscoped principal's
/// switcher); a scoped principal always gets its own.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NavQuery {
    #[serde(default)]
    pub tenant: Option<String>,
}

pub async fn nav_counts(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Query(q): Query<NavQuery>,
) -> Result<Json<Value>, ServeError> {
    let tenant = actor.tenant_filter(q.tenant)?;
    // An id no tenant can have never reaches the cache key: a made-up
    // `?tenant=` value must not be able to crowd real pollers out of it.
    if let Some(t) = tenant.as_deref() {
        crate::serve::history::tenants::validate_tenant_id(t).map_err(ServeError::BadConfig)?;
    }
    let key = format!(
        "{}|{:?}|{}",
        tenant.as_deref().unwrap_or("*"),
        actor.role,
        actor.tenant.is_some()
    );
    // While the history is degraded the counts are read fresh, never from the
    // cache: a cached template count would hide that the registry is down.
    if state.history().degraded() {
        return Ok(Json(
            Box::pin(compute(&state, &actor, tenant.as_deref())).await,
        ));
    }
    let counts = state
        .caches()
        .nav_counts
        .get_within(
            key,
            0,
            crate::serve::read_cache::BUILD_LIMIT,
            || ServeError::Unavailable("the counts could not be read in time".into()),
            || async {
                // Boxed: the chain under `compute` is deep enough to overflow
                // the compiler's auto-trait evaluation when inlined.
                Ok::<_, ServeError>(Box::pin(compute(&state, &actor, tenant.as_deref())).await)
            },
        )
        .await?;
    Ok(Json(counts.as_ref().clone()))
}

fn soft<T>(what: &str, r: Result<T, ServeError>) -> Option<T> {
    r.map_err(|e| tracing::warn!(what, error = %e, "nav counts: a source could not be read"))
        .ok()
}

async fn compute(state: &ServerState, actor: &AuthContext, tenant: Option<&str>) -> Value {
    let can = |p: Permission| actor.role.grants(p);
    let scoped = actor.tenant.is_some();
    let history = state.history();

    let runs_active = if can(Permission::RunRead) {
        use crate::serve::history::{ListFilter, RunStatus};
        soft(
            "runs",
            history
                .count_by_status(&ListFilter {
                    status: vec![RunStatus::Running, RunStatus::Sharded],
                    tenant: tenant.map(str::to_string),
                    ..Default::default()
                })
                .await
                .map(|c| c.values().sum::<u64>())
                .map_err(ServeError::from),
        )
    } else {
        None
    };

    let changes_pending = if can(Permission::ChangeRead) {
        soft(
            "changes",
            crate::serve::changes::counts(
                state,
                &crate::serve::changes::ChangeListFilter {
                    tenant: tenant.map(str::to_string),
                    ..Default::default()
                },
            )
            .await
            .map(|c| c.get("pending").copied().unwrap_or(0)),
        )
    } else {
        None
    };

    #[cfg(all(feature = "schedule", feature = "templates"))]
    let schedules = if can(Permission::ScheduleRead) {
        soft(
            "schedules",
            crate::serve::schedules::service::list(state, actor, tenant)
                .await
                .map(|l| l.schedules.len()),
        )
    } else {
        None
    };
    #[cfg(not(all(feature = "schedule", feature = "templates")))]
    let schedules: Option<usize> = None;

    #[cfg(feature = "feeds")]
    let feeds = if can(Permission::FeedRead) {
        soft(
            "feeds",
            crate::serve::feeds::service::count(state, actor, tenant).await,
        )
    } else {
        None
    };
    #[cfg(not(feature = "feeds"))]
    let feeds: Option<usize> = None;

    #[cfg(feature = "catalog")]
    let datasets = if can(Permission::CatalogRead) && !scoped {
        soft(
            "datasets",
            history
                .catalog_list_datasets(&crate::serve::history::catalog::CatalogListFilter {
                    limit: 1,
                    ..Default::default()
                })
                .await
                .map(|p| p.total.unwrap_or(p.datasets.len()))
                .map_err(ServeError::from),
        )
    } else {
        None
    };
    #[cfg(not(feature = "catalog"))]
    let datasets: Option<usize> = None;

    #[cfg(feature = "templates")]
    let templates = if can(Permission::TemplateRead) && !scoped {
        soft(
            "templates",
            crate::serve::handlers::templates::cached_list(state)
                .await
                .map(|l| l.len()),
        )
    } else {
        None
    };
    #[cfg(not(feature = "templates"))]
    let templates: Option<usize> = None;

    let tenants = if can(Permission::TenantRead) && !scoped {
        soft(
            "tenants",
            history
                .tenant_list()
                .await
                .map(|t| t.len())
                .map_err(ServeError::from),
        )
    } else {
        None
    };

    json!({
        "runs_active": runs_active,
        "changes_pending": changes_pending,
        "schedules": schedules,
        "feeds": feeds,
        "datasets": datasets,
        "templates": templates,
        "tenants": tenants,
    })
}
