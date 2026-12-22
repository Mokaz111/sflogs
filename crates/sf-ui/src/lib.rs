//! Embedded query UI. Assets stay in this crate so the API can build without them.
#![forbid(unsafe_code)]

use axum::Router;
use axum::http::{HeaderValue, header};
use axum::response::{Html, IntoResponse};
use axum::routing::get;

const INDEX: &str = include_str!("../assets/index.html");

pub fn router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route("/select", get(index))
        .route("/select/", get(index))
        .route("/ui", get(index))
        .route("/ui/", get(index))
        .route("/select/ui", get(index))
        .route("/select/ui/", get(index))
}

async fn index() -> impl IntoResponse {
    (
        [
            (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            ),
        ],
        Html(INDEX),
    )
}

pub fn asset_bytes() -> usize {
    INDEX.len()
}
