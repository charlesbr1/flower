//! Admin-only acquisition of one group in a distributed restore point.
//! Requests follow normal group routing and leader forwarding. Each pins
//! after a linearizable leader fence, including idle groups.

use std::time::Duration;

use axum::Router;
use axum::extract::{Json, State};
use axum::routing::post;
use flower_backup::driver::capture::{RecoveryBase, RecoveryProbe, RecoveryRange, RecoverySegment};
use flower_backup::{BackupError, Driver};
use flower_cluster::node::Node;
use futures_util::{StreamExt, TryStreamExt, stream};

use crate::api::{ApiError, AppState};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/recovery/probe", post(probe))
        .route("/v1/admin/recovery/base", post(base))
        .route("/v1/admin/recovery/archive", post(archive))
}

async fn source(state: &AppState) -> Result<&Driver, ApiError> {
    state.node.ensure_leader().await.map_err(ApiError::node)?;
    state
        .backup
        .as_deref()
        .filter(|driver| driver.captures_replica(state.node.group(), state.node.engine()))
        .ok_or_else(|| ApiError::Unavailable("backup not configured for this replica".into()))
}

fn failure(error: BackupError) -> ApiError {
    ApiError::Failure {
        code: "recovery_capture".into(),
        message: error.to_string(),
    }
}

async fn probe(State(state): State<AppState>) -> Result<Json<RecoveryProbe>, ApiError> {
    source(&state)
        .await?
        .recovery_probe(state.node.group())
        .await
        .map(Json)
        .map_err(failure)
}

/// Check every voter and learner before opening distributed history or
/// extending it across a membership change. A legacy member can retain keys
/// for the old archive but retire a key used solely by a distributed point.
async fn attest_members(node: &Node) -> Result<(), ApiError> {
    let mut membership = node.membership();
    if membership.voter_configs.len() != 1 {
        return Err(ApiError::Unavailable(format!(
            "{}: membership is changing",
            node.group()
        )));
    }
    let peers = node.peer_client();
    membership.nodes.remove(&node.id());
    stream::iter(membership.nodes)
        .map(|(id, addr)| async move {
            let refusal = |detail: &str| ApiError::Unavailable(format!(
                "{} member {id}: cannot attest --multi-group-recovery ({detail}); enable it on every voter and learner before creating the point",
                node.group()
            ));
            let info = peers.info(id, &addr, Duration::from_secs(3)).await
                .map_err(|detail| refusal(&detail))?;
            if info.id != id || !info.initialized || info.rejoining || !info.recovery_v1 {
                return Err(refusal("member is unready, lacks a configured driver, or runs an older release"));
            }
            Ok(())
        })
        .buffer_unordered(4)
        .try_collect::<Vec<_>>().await?;
    node.ensure_leader().await.map_err(ApiError::node)?;
    if node.membership().log_id != membership.log_id {
        return Err(ApiError::Unavailable(format!(
            "{}: membership changed during capability check; retry",
            node.group()
        )));
    }
    Ok(())
}

async fn base(State(state): State<AppState>) -> Result<Json<RecoveryBase>, ApiError> {
    let source = source(&state).await?;
    let membership = state.node.membership().log_id;
    attest_members(&state.node).await?;
    let base = source
        .capture_recovery_base(state.node.group())
        .await
        .map_err(failure)?;
    if state.node.membership().log_id != membership {
        return Err(ApiError::Unavailable(format!(
            "{}: membership changed during base capture; retry",
            state.node.group()
        )));
    }
    Ok(Json(base))
}

async fn archive(
    State(state): State<AppState>,
    Json(range): Json<RecoveryRange>,
) -> Result<Json<Vec<RecoverySegment>>, ApiError> {
    let segments = source(&state)
        .await?
        .capture_recovery_range(state.node.group(), &range)
        .await
        .map_err(failure)?;
    if segments.iter().any(|s| !s.membership.is_empty()) {
        attest_members(&state.node).await?;
    }
    Ok(Json(segments))
}
