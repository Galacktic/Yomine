//! Word image lookup via Brave Search Image API for Audiobook mode.

use std::{
    collections::HashMap,
    sync::{
        LazyLock,
        Mutex,
    },
    time::{
        Duration,
        Instant,
        SystemTime,
        UNIX_EPOCH,
    },
};

use reqwest::Client;
use serde::Deserialize;

const ENDPOINT: &str = "https://api.search.brave.com/res/v1/images/search";
const SEARCH_TIMEOUT: Duration = Duration::from_secs(10);
const IMAGE_TIMEOUT: Duration = Duration::from_secs(8);
const MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(1100);
const MAX_IMAGE_BYTES: usize = 8 * 1024 * 1024;
const CACHE_LIMIT: usize = 512;

static HTTP_CLIENT: LazyLock<Client> = LazyLock::new(|| {
    Client::builder()
        .user_agent("Yomine/0.8")
        .build()
        .expect("failed to create Brave Search HTTP client")
});

static IMAGE_CLIENT: LazyLock<Client> = LazyLock::new(|| {
    Client::builder()
        .user_agent("Yomine/0.8")
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() >= 5 {
                return attempt.stop();
            }
            if is_allowed_image_url(attempt.url().as_str(), cfg!(test)) {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }))
        .build()
        .expect("failed to create Brave Image HTTP client")
});

static RATE_GATE: tokio::sync::Mutex<Option<Instant>> = tokio::sync::Mutex::const_new(None);

type CachedImage = Option<(Vec<u8>, &'static str)>;
static CACHE: LazyLock<Mutex<HashMap<String, CachedImage>>> = LazyLock::new(Mutex::default);
static LAST_USAGE: LazyLock<Mutex<Option<BraveUsage>>> = LazyLock::new(Mutex::default);

/// One Brave Search API rate-limit window parsed from response headers.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BraveRateWindow {
    pub window_secs: u64,
    pub limit: u64,
    pub remaining: u64,
    pub reset_secs: u64,
}

/// Latest observed Brave Search API quota/rate-limit snapshot from response headers.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BraveUsage {
    pub windows: Vec<BraveRateWindow>,
    pub updated_at_ms: i64,
}

/// Returns the most recently observed Brave Search API rate limits without calling the API.
pub fn last_usage() -> Option<BraveUsage> {
    LAST_USAGE.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

#[derive(Deserialize)]
struct SearchResponse {
    #[serde(default)]
    results: Vec<ImageResult>,
}

#[derive(Deserialize)]
struct ImageResult {
    properties: Option<ImageProperties>,
    thumbnail: Option<Thumbnail>,
}

#[derive(Deserialize)]
struct ImageProperties {
    url: Option<String>,
}

#[derive(Deserialize)]
struct Thumbnail {
    src: Option<String>,
}

/// Fetches a single image for `query` from Brave Image Search.
///
/// Returns `Ok(None)` when no API key is configured, no results are found, or none of the
/// returned candidates can be downloaded as a supported image. Returns `Err` only when Brave
/// rejects the API key so an invalid key isn't silently ignored.
pub async fn search_image(
    api_key: &str,
    query: &str,
) -> Result<Option<(Vec<u8>, &'static str)>, String> {
    search_image_at(ENDPOINT, api_key, query, true).await
}

/// Verifies that `api_key` is accepted by Brave Search Image API and returns its latest
/// observed rate-limit headers.
pub async fn test_key(api_key: &str) -> Result<Option<BraveUsage>, String> {
    let key = api_key.trim();
    if key.is_empty() {
        return Err("Enter a Brave Search API key first.".into());
    }
    let _ = fetch_candidates(ENDPOINT, key, "猫", false).await.map_err(|e| e.message)?;
    Ok(last_usage())
}

async fn search_image_at(
    endpoint: &str,
    api_key: &str,
    query: &str,
    use_cache: bool,
) -> Result<Option<(Vec<u8>, &'static str)>, String> {
    let key = api_key.trim();
    let query = query.trim();
    if key.is_empty() || query.is_empty() {
        return Ok(None);
    }
    if use_cache {
        if let Some(cached) = CACHE.lock().unwrap_or_else(|e| e.into_inner()).get(query).cloned() {
            return Ok(cached);
        }
    }

    let results = match fetch_candidates(endpoint, key, query, true).await {
        Ok(results) => results,
        Err(err) if err.is_auth => return Err(err.message),
        Err(_) => return Ok(None),
    };

    let mut found = None;
    'outer: for item in results.into_iter().take(5) {
        let urls = [
            item.properties.and_then(|p| p.url),
            item.thumbnail.and_then(|t| t.src),
        ];
        for url in urls.into_iter().flatten() {
            if let Some(image) = download_image(&url).await {
                found = Some(image);
                break 'outer;
            }
        }
    }

    if use_cache {
        let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
        if cache.len() >= CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(query.to_string(), found.clone());
    }
    Ok(found)
}

struct SearchError {
    is_auth: bool,
    message: String,
}

async fn wait_rate_limit() {
    let mut last = RATE_GATE.lock().await;
    if let Some(prev) = *last {
        let elapsed = prev.elapsed();
        if elapsed < MIN_REQUEST_INTERVAL {
            tokio::time::sleep(MIN_REQUEST_INTERVAL - elapsed).await;
        }
    }
    *last = Some(Instant::now());
}

fn record_rate_limits(headers: &reqwest::header::HeaderMap) {
    if let Some(usage) = parse_rate_limits(headers) {
        *LAST_USAGE.lock().unwrap_or_else(|e| e.into_inner()) = Some(usage);
    }
}

fn parse_rate_limits(headers: &reqwest::header::HeaderMap) -> Option<BraveUsage> {
    let parse_u64s = |name: &str| -> Vec<u64> {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(',').filter_map(|p| p.trim().parse::<u64>().ok()).collect())
            .unwrap_or_default()
    };
    let limits = parse_u64s("x-ratelimit-limit");
    let remaining = parse_u64s("x-ratelimit-remaining");
    let resets = parse_u64s("x-ratelimit-reset");
    let policy_windows: Vec<u64> = headers
        .get("x-ratelimit-policy")
        .and_then(|v| v.to_str().ok())
        .map(|s| {
            s.split(',')
                .filter_map(|part| {
                    part.split(';')
                        .find_map(|kv| kv.trim().strip_prefix("w="))
                        .and_then(|w| w.trim().parse::<u64>().ok())
                })
                .collect()
        })
        .unwrap_or_default();

    let count = limits.len().min(remaining.len());
    if count == 0 {
        return None;
    }
    let windows = (0..count)
        .map(|i| BraveRateWindow {
            window_secs: policy_windows.get(i).copied().unwrap_or_else(|| if i == 0 { 1 } else { 2_592_000 }),
            limit: limits[i],
            remaining: remaining[i],
            reset_secs: resets.get(i).copied().unwrap_or(0),
        })
        .collect();
    let updated_at_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Some(BraveUsage { windows, updated_at_ms })
}

async fn fetch_candidates(
    endpoint: &str,
    api_key: &str,
    query: &str,
    throttle: bool,
) -> Result<Vec<ImageResult>, SearchError> {
    for attempt in 0..2 {
        if throttle {
            wait_rate_limit().await;
        }
        let response = HTTP_CLIENT
            .get(endpoint)
            .query(&[("q", query), ("count", "5")])
            .header("Accept", "application/json")
            .header("X-Subscription-Token", api_key)
            .timeout(SEARCH_TIMEOUT)
            .send()
            .await
            .map_err(|e| SearchError {
                is_auth: false,
                message: e.to_string().replace(api_key, "[redacted]"),
            })?;

        let status = response.status();
        record_rate_limits(response.headers());
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(SearchError {
                is_auth: true,
                message: "Brave Search API rejected the API key. Check your key in Local Media settings."
                    .into(),
            });
        }
        if status.as_u16() == 429 && attempt == 0 && throttle {
            tokio::time::sleep(MIN_REQUEST_INTERVAL).await;
            continue;
        }
        if !status.is_success() {
            return Err(SearchError {
                is_auth: false,
                message: format!("Brave Search API returned HTTP {}", status.as_u16()),
            });
        }
        let body: SearchResponse = response.json().await.map_err(|e| SearchError {
            is_auth: false,
            message: e.to_string().replace(api_key, "[redacted]"),
        })?;
        return Ok(body.results);
    }
    Ok(Vec::new())
}

fn is_allowed_image_url(url: &str, allow_local: bool) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return false;
    };
    if !matches!(parsed.scheme(), "https" | "http") {
        return false;
    }
    if allow_local {
        return true;
    }
    let Some(host) = parsed.host_str() else {
        return false;
    };
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => {
                !(v4.is_loopback()
                    || v4.is_private()
                    || v4.is_link_local()
                    || v4.is_unspecified()
                    || v4.is_multicast())
            }
            std::net::IpAddr::V6(v6) => {
                !(v6.is_loopback()
                    || v6.is_unspecified()
                    || v6.is_multicast()
                    || v6.is_unique_local()
                    || v6.is_unicast_link_local())
            }
        };
    }
    let d = host.to_ascii_lowercase();
    d != "localhost" && !d.ends_with(".localhost") && !d.ends_with(".local")
}

async fn download_image(url: &str) -> Option<(Vec<u8>, &'static str)> {
    if !is_allowed_image_url(url, cfg!(test)) {
        return None;
    }
    let mut response = IMAGE_CLIENT.get(url).timeout(IMAGE_TIMEOUT).send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    if !is_allowed_image_url(response.url().as_str(), cfg!(test)) {
        return None;
    }
    if response.content_length().is_some_and(|len| len > MAX_IMAGE_BYTES as u64) {
        return None;
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_ascii_lowercase);
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len().saturating_add(chunk.len()) > MAX_IMAGE_BYTES {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return None;
    }
    let ext = image_extension(&bytes, content_type.as_deref())?;
    Some((bytes, ext))
}

fn image_extension(bytes: &[u8], content_type: Option<&str>) -> Option<&'static str> {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("jpg");
    }
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("png");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("gif");
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("webp");
    }
    let mime = content_type?.split(';').next()?.trim();
    match mime {
        "image/jpeg" | "image/jpg" => Some("jpg"),
        "image/png" => Some("png"),
        "image/webp" => Some("webp"),
        "image/gif" => Some("gif"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{
        AsyncBufReadExt,
        AsyncWriteExt,
        BufReader,
    };

    use super::*;

    async fn mock_server(
        handler: impl Fn(&str) -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
        expected: usize,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut paths = Vec::new();
            for _ in 0..expected {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut first = String::new();
                reader.read_line(&mut first).await.unwrap();
                let path = first.split_whitespace().nth(1).unwrap_or("/").to_string();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                let (status, content_type, body) = handler(&path);
                paths.push(path);
                let head = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let mut stream = reader.into_inner();
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
            paths
        });
        (format!("http://{addr}"), task)
    }

    #[tokio::test]
    async fn downloads_thumbnail_when_primary_image_fails() {
        let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00];
        let png_clone = png.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_clone = base.clone();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut first = String::new();
                reader.read_line(&mut first).await.unwrap();
                let path = first.split_whitespace().nth(1).unwrap_or("/").to_string();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                let (status, content_type, body): (u16, &str, Vec<u8>) =
                    if path.starts_with("/search") {
                        let json = json!({
                            "results": [{
                                "properties": { "url": format!("{base_clone}/broken.jpg") },
                                "thumbnail": { "src": format!("{base_clone}/thumb.png") }
                            }]
                        })
                        .to_string();
                        (200, "application/json", json.into_bytes())
                    } else if path == "/broken.jpg" {
                        (403, "text/plain", b"forbidden".to_vec())
                    } else {
                        (200, "image/png", png_clone.clone())
                    };
                let head = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let mut stream = reader.into_inner();
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        });

        let found = search_image_at(&format!("{base}/search"), "test-key", "猫", false)
            .await
            .unwrap();
        assert_eq!(found, Some((png, "png")));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn empty_results_return_none() {
        let (base, task) = mock_server(
            |_| (200, "application/json", br#"{"results":[]}"#.to_vec()),
            1,
        )
        .await;
        let found = search_image_at(&base, "test-key", "存在しない語", false).await.unwrap();
        assert!(found.is_none());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn unauthorized_key_errors_without_exposing_key() {
        let (base, task) =
            mock_server(|_| (401, "application/json", br#"{"error":"bad key"}"#.to_vec()), 1)
                .await;
        let err = search_image_at(&base, "secret-brave-key", "猫", false).await.unwrap_err();
        assert!(!err.contains("secret-brave-key"));
        task.await.unwrap();
    }

    #[test]
    fn public_image_url_filter_blocks_ssrf_targets() {
        assert!(is_allowed_image_url("https://imgs.search.brave.com/cat.jpg", false));
        assert!(!is_allowed_image_url("http://127.0.0.1:8765/", false));
        assert!(!is_allowed_image_url("http://localhost:8080/a.png", false));
        assert!(!is_allowed_image_url("http://169.254.169.254/latest/meta-data/", false));
        assert!(!is_allowed_image_url("http://10.0.0.5/secret.png", false));
        assert!(!is_allowed_image_url("http://[::1]/a.png", false));
        assert!(!is_allowed_image_url("file:///etc/passwd", false));
    }

    #[test]
    fn parses_brave_rate_limit_headers_for_burst_and_monthly_windows() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-ratelimit-limit", "50, 2000".parse().unwrap());
        headers.insert("x-ratelimit-remaining", "49, 1950".parse().unwrap());
        headers.insert("x-ratelimit-reset", "1, 1868310".parse().unwrap());
        headers.insert("x-ratelimit-policy", "50;w=1, 2000;w=2678400".parse().unwrap());

        let usage = parse_rate_limits(&headers).unwrap();
        assert_eq!(
            usage.windows,
            vec![
                BraveRateWindow { window_secs: 1, limit: 50, remaining: 49, reset_secs: 1 },
                BraveRateWindow {
                    window_secs: 2_678_400,
                    limit: 2000,
                    remaining: 1950,
                    reset_secs: 1_868_310,
                },
            ]
        );
    }
}
