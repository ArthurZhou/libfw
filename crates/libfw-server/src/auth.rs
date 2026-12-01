//! Bearer-token extraction and authorization rejections.

use std::sync::Arc;

use axum::extract::{FromRef, FromRequestParts};
use axum::http::request::Parts;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use libfw_core::auth::AuthError;
use libfw_core::claims::TokenClaims;

use crate::ServerState;

/// A request rejection caused by missing/invalid credentials.
#[derive(Debug, thiserror::Error)]
pub enum AuthRejection {
    /// `401 Unauthorized` — missing or unverifiable token.
    #[error("{0}")]
    Unauthorized(String),
    /// `403 Forbidden` — valid token but insufficient rights.
    ///
    /// The embedded `path` is echoed into the response body, so it must be
    /// the **client-visible** (shadow) path — never a server-side storage
    /// path, which a translating codec is meant to hide.
    #[error("permission denied: {action} on `{path}`")]
    Forbidden { path: String, action: String },
}

impl From<AuthError> for AuthRejection {
    fn from(err: AuthError) -> Self {
        match err {
            AuthError::MissingToken => AuthRejection::Unauthorized("missing bearer token".into()),
            AuthError::Invalid(msg) => AuthRejection::Unauthorized(format!("invalid token: {msg}")),
            AuthError::Expired => AuthRejection::Unauthorized("token expired".into()),
            AuthError::Forbidden { path, action } => {
                AuthRejection::Forbidden { path, action: action.to_string() }
            }
        }
    }
}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        match self {
            AuthRejection::Unauthorized(msg) => {
                let mut resp = (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({ "error": msg })),
                )
                    .into_response();
                resp.headers_mut().insert(
                    header::WWW_AUTHENTICATE,
                    header::HeaderValue::from_static("Bearer"),
                );
                resp
            }
            AuthRejection::Forbidden { path, action } => (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({
                    "error": format!("permission denied: {action} on `{path}`")
                })),
            )
                .into_response(),
        }
    }
}

/// Extracts and verifies the `Authorization: Bearer <token>` header.
///
/// Verification is delegated to [`ServerState::verifier`]; path-level
/// authorization happens in the handler via
/// [`ServerState::authorize`].
pub struct BearerClaims(pub TokenClaims);

impl<S> FromRequestParts<S> for BearerClaims
where
    S: Send + Sync,
    Arc<ServerState>: axum::extract::FromRef<S>,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let state = Arc::<ServerState>::from_ref(state);
        let header_value = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| AuthRejection::Unauthorized("missing bearer token".into()))?;
        let mut parts_iter = header_value
            .trim()
            .splitn(2, |c: char| c.is_ascii_whitespace());
        let scheme = parts_iter.next().unwrap_or("");
        let token = parts_iter.next().unwrap_or("").trim();
        if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
            return Err(AuthRejection::Unauthorized(
                "malformed authorization header".into(),
            ));
        }
        let claims = state
            .verifier
            .verify(token)
            .map_err(AuthRejection::from)?;
        Ok(BearerClaims(claims))
    }
}
