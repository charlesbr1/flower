//! Admin-only acquisition of one group in a distributed restore point.
//! Requests follow normal group routing and leader forwarding. Each pins
//! after a linearizable leader fence, including idle groups.

use axum::Router;
use axum::extract::{Json, State};
use axum::routing::post;
use flower_backup::driver::capture::{RecoveryBase, RecoveryProbe, RecoveryRange, RecoverySegment};
use flower_backup::{BackupError, Driver};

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
        .filter(|driver| driver.captures_engine(state.node.engine()))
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

async fn base(State(state): State<AppState>) -> Result<Json<RecoveryBase>, ApiError> {
    source(&state)
        .await?
        .capture_recovery_base(state.node.group())
        .await
        .map(Json)
        .map_err(failure)
}

async fn archive(
    State(state): State<AppState>,
    Json(range): Json<RecoveryRange>,
) -> Result<Json<Vec<RecoverySegment>>, ApiError> {
    source(&state)
        .await?
        .capture_recovery_range(state.node.group(), &range)
        .await
        .map(Json)
        .map_err(failure)
}
