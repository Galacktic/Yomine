use std::{
    fs::File,
    io::{
        BufWriter,
        Read,
        Write,
    },
    path::Path,
    time::Duration,
};

use reqwest::{
    blocking::{
        Client,
        Response,
    },
    header::{
        ACCEPT_ENCODING,
        USER_AGENT,
    },
};

use crate::core::YomineError;

pub fn http_client() -> Result<Client, YomineError> {
    Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .map_err(|e| YomineError::Custom(format!("HTTP client build failed: {e}")))
}

pub fn download_with_progress(
    client: &Client,
    url: &str,
    path: &Path,
    label: &str,
    message_callback: Option<&(dyn Fn(String) + Send)>,
) -> Result<(), YomineError> {
    let mut attempts: usize = 0;
    loop {
        attempts += 1;

        let resp = client
            .get(url)
            .header(USER_AGENT, "yomine/1.0 (+reqwest)")
            .header(ACCEPT_ENCODING, "identity")
            .send();

        let mut resp = match resp {
            Ok(r) => r,
            Err(e) => {
                if attempts < 3 {
                    std::thread::sleep(Duration::from_secs(2 * attempts as u64));
                    continue;
                }
                return Err(YomineError::Custom(format!("Failed HTTP GET {}: {}", url, e)));
            }
        };

        ensure_success(&resp)?;

        let mut writer = BufWriter::new(File::create(path).map_err(|e| {
            YomineError::Custom(format!("Create download file {:?} failed: {}", path, e))
        })?);

        // Get content length for progress reporting
        let total_size = resp.content_length();
        let mut downloaded = 0u64;
        let mut read_error: Option<String> = None;

        // Read in chunks and report progress
        let mut buffer = [0; 8192]; // 8KB chunks
        loop {
            match resp.read(&mut buffer) {
                Ok(0) => break, // EOF
                Ok(bytes_read) => {
                    writer.write_all(&buffer[..bytes_read]).map_err(|e| {
                        YomineError::Custom(format!("Failed to write to file: {}", e))
                    })?;

                    downloaded += bytes_read as u64;

                    // Report progress if callback is provided
                    if let Some(ref callback) = message_callback {
                        let progress_msg = if let Some(total_bytes) = total_size {
                            format!(
                                "Downloading {}: {:.1}MB/{:.1}MB ({:.1}%)",
                                label,
                                downloaded as f64 / 1_048_576.0,
                                total_bytes as f64 / 1_048_576.0,
                                (downloaded as f64 / total_bytes as f64) * 100.0
                            )
                        } else {
                            format!(
                                "Downloading {}: {:.1}MB",
                                label,
                                downloaded as f64 / 1_048_576.0
                            )
                        };
                        callback(progress_msg);
                    }
                }
                Err(e) => {
                    read_error = Some(format!("Failed to read response: {}", e));
                    break;
                }
            }
        }

        let truncated = total_size.is_some_and(|expected| downloaded < expected);
        if read_error.is_none() && downloaded > 0 && !truncated {
            writer
                .flush()
                .map_err(|e| YomineError::Custom(format!("Failed to flush file: {}", e)))?;
            return Ok(());
        }

        drop(writer);
        let _ = std::fs::remove_file(path);

        if attempts < 3 {
            std::thread::sleep(Duration::from_secs(2 * attempts as u64));
            continue;
        }

        return Err(YomineError::Custom(match read_error {
            Some(err) => err,
            None if truncated => format!(
                "Incomplete download: got {} of {} bytes",
                downloaded,
                total_size.unwrap_or(0)
            ),
            None => "Failed to download any data".to_string(),
        }));
    }
}

/// GET a small text resource (a manifest or a dictionary's update index).
pub fn fetch_text(url: &str) -> Result<String, YomineError> {
    let client = http_client()?;
    let resp = client
        .get(url)
        .header(USER_AGENT, "yomine/1.0 (+reqwest)")
        .send()
        .map_err(|e| YomineError::Custom(format!("Failed HTTP GET {}: {}", url, e)))?;
    ensure_success(&resp)?;
    resp.text().map_err(|e| YomineError::Custom(format!("Failed to read body of {}: {}", url, e)))
}

pub fn try_download_from_urls(
    urls: &[&str],
    download_path: &Path,
    cleanup_paths: &[&Path],
    label: &str,
    progress_callback: Option<&(dyn Fn(String) + Send)>,
) -> Result<(), String> {
    use std::fs;

    if urls.is_empty() {
        return Err("No URLs provided".to_string());
    }

    let mut all_errors = Vec::new();

    for (index, url) in urls.iter().enumerate() {
        for path in cleanup_paths {
            fs::remove_file(path).ok();
            fs::remove_dir_all(path).ok();
        }

        if let Some(callback) = progress_callback {
            callback(format!("Downloading from source {} of {}...", index + 1, urls.len()));
        }

        let client = match http_client() {
            Ok(c) => c,
            Err(e) => {
                all_errors.push(format!(
                    "Source {}: Failed to create HTTP client - {}",
                    index + 1,
                    e
                ));
                continue;
            }
        };

        match download_with_progress(&client, url, download_path, label, progress_callback) {
            Ok(_) => match download_path.metadata() {
                Ok(metadata) if metadata.len() > 0 => {
                    if let Some(callback) = progress_callback {
                        callback("Download successful".to_string());
                    }
                    return Ok(());
                }
                Ok(_) => {
                    all_errors.push(format!("Source {}: Downloaded file is empty", index + 1));
                    continue;
                }
                Err(e) => {
                    all_errors.push(format!(
                        "Source {}: Failed to verify download - {}",
                        index + 1,
                        e
                    ));
                    continue;
                }
            },
            Err(e) => {
                all_errors.push(format!("Source {}: Download failed - {}", index + 1, e));
                if let Some(callback) = progress_callback {
                    callback(format!("Failed from source {}, trying next...", index + 1));
                }
                continue;
            }
        }
    }

    Err(all_errors.join("\n"))
}

fn ensure_success(resp: &Response) -> Result<(), YomineError> {
    if !resp.status().is_success() {
        return Err(YomineError::Custom(format!(
            "HTTP error {} from {}",
            resp.status(),
            resp.url()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        io::{
            Read,
            Write,
        },
        net::TcpListener,
        sync::{
            atomic::{
                AtomicUsize,
                Ordering,
            },
            Arc,
        },
    };

    use super::*;

    #[test]
    fn truncated_download_fails_and_removes_partial_file() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);

        let handle = std::thread::spawn(move || {
            for _ in 0..3 {
                if let Ok((mut stream, _)) = listener.accept() {
                    hits_clone.fetch_add(1, Ordering::SeqCst);
                    let mut req = [0u8; 512];
                    let _ = stream.read(&mut req);
                    // Claim 100 bytes but send only 5 bytes before closing.
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nhello",
                    );
                }
            }
        });

        let dir = std::env::temp_dir().join(format!("yomine-http-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("partial.bin");

        let url = format!("http://{addr}/file.bin");
        let client = Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
        let result = download_with_progress(&client, &url, &path, "test", None);

        handle.join().unwrap();
        assert!(result.is_err(), "truncated response must error: {result:?}");
        assert!(!path.exists(), "partial file should be removed after failure");
        assert_eq!(hits.load(Ordering::SeqCst), 3, "should retry 3 times before failing");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
