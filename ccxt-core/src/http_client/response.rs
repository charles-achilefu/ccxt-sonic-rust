use crate::error::{Error, ParseError, Result};
use crate::json::{self, JsonValue, LegacyJsonValue};
use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::{Response, StatusCode};
use sonic_rs::JsonValueTrait;
use std::time::Duration;
use tracing::{debug, error, info, instrument, warn};

use super::builder::HttpClient;
use super::headers::headers_to_json;

/// The body of a bounded HTTP response after ingress classification.
#[derive(Debug)]
pub enum HttpResponseBody {
    /// A JSON response parsed once into the canonical Sonic DOM.
    Json(JsonValue),
    /// A non-JSON response preserved as lossy UTF-8 text.
    Text(String),
    /// An empty response body.
    Empty,
}

impl HttpResponseBody {
    /// Returns the canonical JSON body when the response contained JSON.
    pub fn as_json(&self) -> Option<&JsonValue> {
        match self {
            Self::Json(value) => Some(value),
            Self::Text(_) | Self::Empty => None,
        }
    }

    /// Consumes the response body and requires canonical JSON.
    pub fn into_json(self) -> Result<JsonValue> {
        match self {
            Self::Json(value) => Ok(value),
            Self::Text(_) => Err(Error::from(ParseError::invalid_format(
                "response_body",
                "expected JSON response but received text",
            ))),
            Self::Empty => Err(Error::from(ParseError::invalid_format(
                "response_body",
                "expected JSON response but received an empty body",
            ))),
        }
    }

    fn text_for_error(&self) -> String {
        match self {
            Self::Json(value) => sonic_rs::to_string(value).unwrap_or_default(),
            Self::Text(text) => text.clone(),
            Self::Empty => String::new(),
        }
    }
}

/// A native HTTP response with status and headers separate from its body.
#[derive(Debug)]
pub struct HttpResponse {
    /// HTTP status returned by the server.
    pub status: StatusCode,
    /// HTTP response headers.
    pub headers: HeaderMap,
    /// Parsed or classified response body.
    pub body: HttpResponseBody,
}

impl HttpResponse {
    /// Returns the canonical JSON body when present.
    pub fn json(&self) -> Option<&JsonValue> {
        self.body.as_json()
    }

    /// Consumes the response and requires a canonical JSON body.
    pub fn into_json(self) -> Result<JsonValue> {
        self.body.into_json()
    }

    /// Converts this native response at an explicit legacy/public boundary.
    pub fn into_legacy_value(self, include_response_headers: bool) -> Result<LegacyJsonValue> {
        let mut value = match self.body {
            HttpResponseBody::Json(value) => json::to_legacy(&value)?,
            HttpResponseBody::Text(text) => LegacyJsonValue::String(text),
            HttpResponseBody::Empty => LegacyJsonValue::String(String::new()),
        };

        if include_response_headers && let LegacyJsonValue::Object(ref mut object) = value {
            object.insert("responseHeaders".to_owned(), headers_to_json(&self.headers));
        }

        Ok(value)
    }
}

impl HttpClient {
    #[instrument(name = "http_process_response_with_limit", skip(self, response), fields(status, url = %url
    ))]
    pub(crate) async fn process_response_with_limit(
        &self,
        response: Response,
        url: &str,
    ) -> Result<HttpResponse> {
        let status = response.status();
        let headers = response.headers().clone();
        let max_size = self.config().max_response_size;

        tracing::Span::current().record("status", status.as_u16());

        if let Some(content_length) = response.content_length()
            && content_length > max_size as u64
        {
            warn!(
                url = %url,
                content_length = content_length,
                max_size = max_size,
                "Response exceeds size limit (Content-Length check)"
            );
            return Err(Error::invalid_request(format!(
                "Response size {content_length} bytes exceeds limit {max_size} bytes"
            )));
        }

        let body_bytes = self
            .stream_response_with_limit(response, url, max_size)
            .await?;

        const BODY_PREVIEW_SIZE: usize = 200;

        let body = if body_bytes.is_empty() {
            HttpResponseBody::Empty
        } else if let Ok(value) = crate::json::from_slice(&body_bytes) {
            HttpResponseBody::Json(value)
        } else {
            HttpResponseBody::Text(String::from_utf8_lossy(&body_bytes).into_owned())
        };

        let body_preview: String = if body_bytes.len() <= BODY_PREVIEW_SIZE {
            String::from_utf8_lossy(&body_bytes).to_string()
        } else {
            String::from_utf8_lossy(&body_bytes[..BODY_PREVIEW_SIZE]).to_string()
        };

        debug!(
            status = %status,
            body_length = body_bytes.len(),
            body_preview = %body_preview,
            "HTTP response received"
        );

        if !status.is_success() {
            let err = Self::handle_http_error(status, &headers, &body);
            error!(
                status = status.as_u16(),
                error = %err,
                body_preview = %body_preview,
                "HTTP error response"
            );
            return Err(err);
        }

        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }

    async fn stream_response_with_limit(
        &self,
        response: Response,
        url: &str,
        max_size: usize,
    ) -> Result<Vec<u8>> {
        use futures_util::StreamExt;

        #[allow(clippy::cast_possible_truncation)]
        let initial_capacity = response
            .content_length()
            .map_or(64 * 1024, |len| std::cmp::min(len as usize, max_size));

        let mut stream = response.bytes_stream();
        let mut body = Vec::with_capacity(initial_capacity);
        let mut accumulated_size: usize = 0;

        while let Some(chunk_result) = stream.next().await {
            let chunk = chunk_result.map_err(|e| {
                error!(
                    error = %e,
                    "Failed to read response chunk"
                );
                Error::network(format!("Failed to read response chunk: {e}"))
            })?;

            accumulated_size = accumulated_size.saturating_add(chunk.len());

            if accumulated_size > max_size {
                warn!(
                    url = %url,
                    accumulated_size = accumulated_size,
                    max_size = max_size,
                    "Response exceeds size limit during streaming"
                );
                return Err(Error::invalid_request(format!(
                    "Response size {accumulated_size} bytes exceeds limit {max_size} bytes (streaming)"
                )));
            }

            body.extend_from_slice(&chunk);
        }

        // Shrink buffer if we over-allocated significantly (more than 25% unused)
        // This helps with memory efficiency for responses smaller than expected
        if body.capacity() > body.len() + body.len() / 4 {
            body.shrink_to_fit();
        }

        Ok(body)
    }

    #[instrument(
        name = "http_handle_error",
        skip(headers, body),
        fields(status = status.as_u16())
    )]
    fn handle_http_error(
        status: StatusCode,
        headers: &HeaderMap,
        body: &HttpResponseBody,
    ) -> Error {
        const BODY_PREVIEW_SIZE: usize = 200;
        let body_text = body.text_for_error();
        let body_preview: String = body_text.chars().take(BODY_PREVIEW_SIZE).collect();

        // Try to extract exchange-specific error code and message from JSON body
        let json = body.as_json();
        let exchange_code = json
            .and_then(|value| value.get("code"))
            .and_then(JsonValue::as_i64);
        let exchange_msg = json
            .and_then(|value| value.get("msg"))
            .and_then(JsonValue::as_str)
            .map(std::string::ToString::to_string);

        match status {
            StatusCode::BAD_REQUEST => {
                info!(body_preview = %body_preview, "Bad request error");
                if let (Some(code), Some(msg)) = (exchange_code, &exchange_msg) {
                    Error::exchange(code.to_string(), msg)
                } else {
                    Error::invalid_request(body_text.clone())
                }
            }
            StatusCode::UNAUTHORIZED => {
                warn!("Authentication error: Unauthorized");
                if let Some(ref msg) = exchange_msg {
                    Error::authentication(msg.clone())
                } else {
                    Error::authentication("Unauthorized")
                }
            }
            StatusCode::FORBIDDEN => {
                warn!("Authentication error: Forbidden");
                if let Some(ref msg) = exchange_msg {
                    Error::authentication(msg.clone())
                } else {
                    Error::authentication("Forbidden")
                }
            }
            StatusCode::NOT_FOUND => {
                info!("Resource not found");
                Error::invalid_request("Not found")
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let retry_after = headers
                    .get(RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok());

                if let Some(seconds) = retry_after {
                    warn!(
                        retry_after_seconds = seconds,
                        "Rate limit exceeded with retry-after header"
                    );
                    Error::rate_limit(
                        format!("Rate limit exceeded, retry after {seconds} seconds"),
                        Some(Duration::from_secs(seconds)),
                    )
                } else {
                    warn!("Rate limit exceeded without retry-after header");
                    Error::rate_limit("Rate limit exceeded, please retry later", None)
                }
            }
            // HTTP 418 - Binance uses this for IP bans
            status if status.as_u16() == 418 => {
                error!(body_preview = %body_preview, "IP banned (HTTP 418)");
                if let (Some(code), Some(msg)) = (exchange_code, &exchange_msg) {
                    Error::exchange(code.to_string(), format!("IP banned: {msg}"))
                } else {
                    Error::exchange("418", format!("IP banned: {body_text}"))
                }
            }
            StatusCode::INTERNAL_SERVER_ERROR => {
                error!(body_preview = %body_preview, "Internal server error");
                Error::exchange("500", "Internal server error")
            }
            StatusCode::SERVICE_UNAVAILABLE => {
                error!(body_preview = %body_preview, "Service unavailable");
                Error::exchange("503", "Service unavailable")
            }
            StatusCode::GATEWAY_TIMEOUT => {
                error!("Gateway timeout");
                Error::from(crate::error::NetworkError::Timeout)
            }
            _ => {
                error!(
                    status = status.as_u16(),
                    body_preview = %body_preview,
                    "Unhandled HTTP error"
                );
                if let (Some(code), Some(msg)) = (exchange_code, &exchange_msg) {
                    Error::exchange(code.to_string(), msg)
                } else {
                    Error::network(format!("HTTP {status} error: {body_text}"))
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::format_push_string)]
mod tests {
    use super::*;
    use crate::http_client::HttpConfig;
    use crate::retry_strategy::RetryConfig;
    use sonic_rs::JsonValueTrait;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn serve_once(response: String) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 2048];
            let _ = stream.read(&mut request).await.unwrap();
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        });
        (format!("http://{address}/test"), task)
    }

    fn client(max_response_size: usize, return_response_headers: bool) -> HttpClient {
        HttpClient::new(HttpConfig {
            enable_rate_limit: false,
            max_response_size,
            return_response_headers,
            retry_config: Some(RetryConfig {
                max_retries: 0,
                ..RetryConfig::default()
            }),
            ..HttpConfig::default()
        })
        .unwrap()
    }

    fn response(status: &str, headers: &[(&str, &str)], body: &str) -> String {
        let mut result = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        for (name, value) in headers {
            result.push_str(&format!("{name}: {value}\r\n"));
        }
        result.push_str("\r\n");
        result.push_str(body);
        result
    }

    #[tokio::test]
    async fn native_json_and_legacy_headers_use_explicit_boundaries() {
        let body = r#"{"ok":true}"#;
        let (url, server) = serve_once(response(
            "200 OK",
            &[("Content-Type", "application/json"), ("X-Used-Weight", "7")],
            body,
        ))
        .await;

        let native = client(1024, false).get_native(&url, None).await.unwrap();
        assert_eq!(native.status, StatusCode::OK);
        assert_eq!(native.headers["x-used-weight"], "7");
        assert_eq!(native.json().unwrap()["ok"].as_bool(), Some(true));
        assert!(native.json().unwrap().get("responseHeaders").is_none());
        server.await.unwrap();

        let (url, server) = serve_once(response(
            "200 OK",
            &[("Content-Type", "application/json"), ("X-Used-Weight", "7")],
            body,
        ))
        .await;
        let legacy = client(1024, true).get(&url, None).await.unwrap();
        assert_eq!(legacy["ok"], true);
        assert_eq!(legacy["responseHeaders"]["x-used-weight"], "7");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn native_http_classifies_empty_and_enforces_size_limit() {
        let (url, server) = serve_once(response("204 No Content", &[], "")).await;
        let native = client(1024, false).get_native(&url, None).await.unwrap();
        assert!(matches!(native.body, HttpResponseBody::Empty));
        server.await.unwrap();

        let oversized = "0123456789";
        let (url, server) = serve_once(response("200 OK", &[], oversized)).await;
        let error = client(5, false).get_native(&url, None).await.unwrap_err();
        assert!(error.to_string().contains("exceeds limit"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn native_http_inspects_json_and_text_errors_and_real_retry_header() {
        let (url, server) = serve_once(response(
            "400 Bad Request",
            &[("Content-Type", "application/json")],
            r#"{"code":-1121,"msg":"Invalid symbol"}"#,
        ))
        .await;
        let error = client(1024, false)
            .get_native(&url, None)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Exchange(_)));
        assert!(error.to_string().contains("Invalid symbol"));
        server.await.unwrap();

        let (url, server) = serve_once(response("400 Bad Request", &[], "plain failure")).await;
        let error = client(1024, false)
            .get_native(&url, None)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InvalidRequest(_)));
        assert!(error.to_string().contains("plain failure"));
        server.await.unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, "3".parse().unwrap());
        let body = HttpResponseBody::Json(
            crate::json::from_slice(br#"{"code":-1003,"msg":"slow down"}"#).unwrap(),
        );
        let error = HttpClient::handle_http_error(StatusCode::TOO_MANY_REQUESTS, &headers, &body);
        assert_eq!(error.retry_after(), Some(Duration::from_secs(3)));
    }
}
