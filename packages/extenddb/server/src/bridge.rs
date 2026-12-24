//! The HTTP client of the bridge Worker.

use std::time::Duration;

use extenddb_storage::error::StorageError;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// The version of the requests and the answers. The bridge refuses each other version.
const PROTOCOL: &str = "v1";

pub struct Bridge {
    http: reqwest::Client,
    url: String,
}

#[derive(Deserialize)]
struct Failure {
    error: FailureDetails,
}

#[derive(Deserialize)]
struct FailureDetails {
    code: String,
    message: String,
    retryable: bool,
}

impl Bridge {
    pub fn new(url: &str, secret: &str) -> Result<Self, String> {
        let mut authorization = HeaderValue::from_str(&format!("Bearer {secret}"))
            .map_err(|_| "the secret of the FokosDB bridge must be printable ASCII".to_owned())?;
        authorization.set_sensitive(true);
        let http = reqwest::Client::builder()
            .default_headers(HeaderMap::from_iter([(AUTHORIZATION, authorization)]))
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| format!("the client of the FokosDB bridge: {e}"))?;
        Ok(Self {
            http,
            url: format!("{}/{PROTOCOL}", url.trim_end_matches('/')),
        })
    }

    /// Sends one request. It never sends a request again, because a write can apply before its answer
    /// is lost, and an `ADD` would then apply two times.
    pub async fn call<Answer: DeserializeOwned>(
        &self,
        operation: &str,
        request: &impl Serialize,
    ) -> Result<Answer, StorageError> {
        let transient =
            |e: reqwest::Error| StorageError::Transient(format!("FokosDB bridge {operation}: {e}"));
        let response = self
            .http
            .post(format!("{}/{operation}", self.url))
            .json(request)
            .send()
            .await
            .map_err(transient)?;
        let status = response.status();
        let body = response.bytes().await.map_err(transient)?;
        if status.is_success() {
            return serde_json::from_slice(&body).map_err(|e| {
                StorageError::Internal(format!("FokosDB bridge {operation}: bad answer: {e}"))
            });
        }
        // An answer with no error object is not from the bridge: Cloudflare or a proxy made it.
        let Ok(Failure { error }) = serde_json::from_slice(&body) else {
            let message = format!("FokosDB bridge {operation}: HTTP {status}");
            return Err(if status.is_server_error() {
                StorageError::Transient(message)
            } else {
                StorageError::Internal(message)
            });
        };
        let message = format!(
            "FokosDB bridge {operation}: {}: {}",
            error.code, error.message
        );
        Err(if error.retryable {
            StorageError::Transient(message)
        } else {
            StorageError::Internal(message)
        })
    }
}
