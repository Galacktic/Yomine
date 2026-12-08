//! AnkiConnect's protocol, which Tsunagi's shim also answers.

use std::{
    collections::HashMap,
    net::{
        Ipv4Addr,
        Ipv6Addr,
        SocketAddr,
    },
    sync::LazyLock,
    time::Duration,
};

use reqwest::Client;
use serde::{
    de::DeserializeOwned,
    Deserialize,
};
use serde_json::json;

use super::{
    client::{
        files,
        setup_problem,
        Anki,
        AnkiError,
        Attachment,
        AttachmentKind,
        CreateOutcome,
        DuplicateCheckNote,
        NewNote,
        NoteInfo,
        PROBE_TIMEOUT,
    },
    connection::base_url,
    types::Model,
};
use crate::core::settings::AnkiConnectionSettings;

static HTTP_CLIENT: LazyLock<Client> = LazyLock::new(|| {
    let loopback =
        [SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), SocketAddr::from((Ipv6Addr::LOCALHOST, 0))];
    Client::builder()
        // AnkiConnect closes each response without a Connection: close header.
        .pool_max_idle_per_host(0)
        // AnkiConnect binds IPv4 only; trying ::1 first stalls each request 300ms on Windows.
        .resolve_to_addrs("localhost", &loopback)
        .build()
        .expect("failed to create Anki HTTP client")
});

#[derive(Deserialize)]
struct Field {
    value: String,
    #[serde(default)]
    order: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Note {
    note_id: u64,
    fields: HashMap<String, Field>,
    model_name: String,
    cards: Vec<u64>,
}

impl From<Note> for NoteInfo {
    fn from(note: Note) -> Self {
        let mut ordered: Vec<(u32, String, String)> = note
            .fields
            .into_iter()
            .map(|(name, field)| (field.order, name, field.value))
            .collect();
        ordered.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let field_order = ordered.iter().map(|(_, name, _)| name.clone()).collect();
        let fields = ordered.into_iter().map(|(_, name, value)| (name, value)).collect();
        NoteInfo {
            id: note.note_id,
            note_type: note.model_name,
            fields,
            field_order,
            cards: note.cards,
        }
    }
}

#[derive(Deserialize)]
struct Response<T> {
    result: Option<T>,
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum MultiItem<T> {
    Wrapped(Response<T>),
    Bare(T),
}

fn action_body(
    connection: &AnkiConnectionSettings,
    action: &str,
    params: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut body = serde_json::Map::new();
    body.insert("action".to_string(), serde_json::Value::String(action.to_string()));
    body.insert("version".to_string(), serde_json::Value::Number((6).into()));

    if let Some(params) = params {
        body.insert("params".to_string(), params);
    }

    if !connection.api_key.is_empty() {
        body.insert("key".to_string(), serde_json::Value::String(connection.api_key.clone()));
    }
    serde_json::Value::Object(body)
}

fn build_request(
    connection: &AnkiConnectionSettings,
    action: &str,
    params: Option<serde_json::Value>,
) -> reqwest::RequestBuilder {
    let body = action_body(connection, action, params);
    HTTP_CLIENT.post(format!("{}/", base_url(connection))).json(&body)
}

/// The result, which may be absent without an error (`deleteNotes` answers null).
async fn send<T: DeserializeOwned>(
    anki: &Anki,
    timeout: Option<Duration>,
    action: &str,
    params: Option<serde_json::Value>,
) -> Result<Option<T>, AnkiError> {
    let transport = |error: reqwest::Error| {
        let message = anki.redact(error.to_string());
        if error.is_connect() {
            AnkiError::NotSent(message)
        } else if error.is_timeout() {
            AnkiError::TimedOut(message)
        } else {
            AnkiError::Unconfirmed(message)
        }
    };
    let mut request = build_request(&anki.connection, action, params);
    if let Some(timeout) = timeout.or(anki.timeout) {
        request = request.timeout(timeout);
    }
    let response: Response<T> =
        request.send().await.map_err(transport)?.json().await.map_err(transport)?;
    match response.error {
        Some(error) => Err(AnkiError::Rejected(anki.redact(error))),
        None => Ok(response.result),
    }
}

async fn request<T: DeserializeOwned>(
    anki: &Anki,
    action: &str,
    params: Option<serde_json::Value>,
) -> Result<T, AnkiError> {
    send(anki, None, action, params)
        .await?
        .ok_or_else(|| AnkiError::Unconfirmed("Anki returned no result".into()))
}

async fn request_empty(
    anki: &Anki,
    action: &str,
    params: Option<serde_json::Value>,
) -> Result<(), AnkiError> {
    send::<serde_json::Value>(anki, None, action, params).await.map(|_| ())
}

pub(super) async fn version(anki: &Anki) -> Result<u32, AnkiError> {
    send(anki, Some(PROBE_TIMEOUT), "version", None)
        .await?
        .ok_or_else(|| AnkiError::Unconfirmed("Anki returned no result".into()))
}

pub(super) async fn active_profile(anki: &Anki) -> Result<String, AnkiError> {
    request(anki, "getActiveProfile", None).await
}

pub(super) async fn decks(anki: &Anki) -> Result<Vec<String>, AnkiError> {
    request(anki, "deckNames", None).await
}

/// Fetches all note types and their fields.
///
/// Batches `modelFieldNames` through AnkiConnect's `multi` action so loading many note
/// types only makes one connection after `modelNamesAndIds` instead of overflowing
/// AnkiConnect's small (`listen(5)`) socket backlog. Falls back sequentially when `multi`
/// is unsupported.
pub(super) async fn note_types(anki: &Anki) -> Result<Vec<Model>, AnkiError> {
    let model_ids: HashMap<String, u64> = request(anki, "modelNamesAndIds", None).await?;
    if model_ids.is_empty() {
        return Ok(Vec::new());
    }
    let models: Vec<(String, u64)> = model_ids.into_iter().collect();

    if let Some(batched) = note_types_multi(anki, &models).await? {
        return Ok(batched);
    }

    let mut result = Vec::with_capacity(models.len());
    for (name, id) in models {
        let fields = request(anki, "modelFieldNames", Some(json!({ "modelName": name }))).await?;
        result.push(Model { name, id, fields, sample_note: None });
    }
    Ok(result)
}

async fn note_types_multi(
    anki: &Anki,
    models: &[(String, u64)],
) -> Result<Option<Vec<Model>>, AnkiError> {
    let actions: Vec<serde_json::Value> = models
        .iter()
        .map(|(name, _)| {
            action_body(&anki.connection, "modelFieldNames", Some(json!({ "modelName": name })))
        })
        .collect();
    let items = match send::<Vec<MultiItem<Vec<String>>>>(
        anki,
        None,
        "multi",
        Some(json!({ "actions": actions })),
    )
    .await
    {
        Ok(Some(items)) if items.len() == models.len() => items,
        Ok(_) | Err(AnkiError::Rejected(_) | AnkiError::Unconfirmed(_)) => return Ok(None),
        Err(error @ (AnkiError::NotSent(_) | AnkiError::TimedOut(_))) => return Err(error),
    };

    let mut out = Vec::with_capacity(models.len());
    for ((name, id), item) in models.iter().zip(items) {
        let fields = match item {
            MultiItem::Bare(fields) => fields,
            MultiItem::Wrapped(Response { error: Some(error), .. }) => {
                return Err(AnkiError::Rejected(anki.redact(error)));
            }
            MultiItem::Wrapped(Response { result: Some(fields), error: None }) => fields,
            MultiItem::Wrapped(Response { result: None, error: None }) => {
                return Err(AnkiError::Unconfirmed("Anki returned no result".into()));
            }
        };
        out.push(Model { name: name.clone(), id: *id, fields, sample_note: None });
    }
    Ok(Some(out))
}

pub(super) async fn find_notes(anki: &Anki, query: &str) -> Result<Vec<u64>, AnkiError> {
    request(anki, "findNotes", Some(json!({ "query": query }))).await
}

pub(super) async fn notes(anki: &Anki, ids: &[u64]) -> Result<Vec<NoteInfo>, AnkiError> {
    let notes: Vec<Note> = request(anki, "notesInfo", Some(json!({ "notes": ids }))).await?;
    Ok(notes.into_iter().map(NoteInfo::from).collect())
}

pub(super) async fn intervals(anki: &Anki, card_ids: &[u64]) -> Result<Vec<i32>, AnkiError> {
    request(anki, "getIntervals", Some(json!({ "cards": card_ids }))).await
}

pub(super) async fn existing(anki: &Anki, ids: &[u64]) -> Result<Vec<u64>, AnkiError> {
    let mut found = Vec::new();
    for chunk in ids.chunks(500) {
        let query =
            format!("nid:{}", chunk.iter().map(u64::to_string).collect::<Vec<_>>().join(","));
        found.extend(checked_note_ids(find_notes(anki, &query).await?, chunk)?);
    }
    found.sort_unstable();
    found.dedup();
    Ok(found)
}

fn checked_note_ids(result: Vec<u64>, requested: &[u64]) -> Result<Vec<u64>, AnkiError> {
    if result.iter().any(|id| !requested.contains(id)) {
        return Err(AnkiError::Unconfirmed("Anki returned unexpected note IDs".into()));
    }
    Ok(result)
}

pub(super) async fn delete(anki: &Anki, ids: &[u64]) -> Result<(), AnkiError> {
    request_empty(anki, "deleteNotes", Some(json!({ "notes": ids }))).await
}

pub(super) async fn create_note(anki: &Anki, note: &NewNote) -> Result<CreateOutcome, AnkiError> {
    let params = json!({
        "note": {
            "deckName": note.deck,
            "modelName": note.note_type,
            "fields": note.fields,
            "tags": note.tags,
            "audio": files(&note.attachments, AttachmentKind::Audio),
            "picture": files(&note.attachments, AttachmentKind::Picture),
            "options": { "allowDuplicate": false }
        }
    });
    match send(anki, None, "addNote", Some(params)).await {
        Ok(Some(id)) => Ok(CreateOutcome::Created(id)),
        Ok(None) => Err(AnkiError::Unconfirmed("Anki returned no note ID".into())),
        Err(AnkiError::Rejected(reason)) if reason.contains("duplicate") => {
            Ok(CreateOutcome::Duplicate)
        }
        Err(AnkiError::Rejected(reason)) => {
            Ok(CreateOutcome::Rejected { setup: setup_problem(&reason), reason })
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn can_add_notes(
    anki: &Anki,
    notes: &[DuplicateCheckNote],
) -> Result<Vec<bool>, AnkiError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CheckDetail {
        can_add: bool,
        #[serde(default)]
        error: Option<String>,
    }

    let payload: Vec<serde_json::Value> = notes
        .iter()
        .map(|n| {
            json!({
                "deckName": n.deck,
                "modelName": n.model,
                "fields": n.fields,
                "options": {
                    "allowDuplicate": false,
                    "duplicateScope": n.scope,
                }
            })
        })
        .collect();
    let results: Vec<CheckDetail> =
        request(anki, "canAddNotesWithErrorDetail", Some(json!({ "notes": payload }))).await?;
    Ok(results
        .into_iter()
        .map(|r| {
            !r.can_add
                && r.error
                    .as_deref()
                    .is_some_and(|msg| msg.to_ascii_lowercase().contains("duplicate"))
        })
        .collect())
}

async fn update_fields(
    anki: &Anki,
    note_id: u64,
    fields: &HashMap<String, String>,
) -> Result<(), AnkiError> {
    request_empty(
        anki,
        "updateNoteFields",
        Some(json!({ "note": { "id": note_id, "fields": fields } })),
    )
    .await
}

pub(super) async fn attach(
    anki: &Anki,
    note_id: u64,
    attachments: &[Attachment],
) -> Result<(), AnkiError> {
    let note = notes(anki, &[note_id]).await?.into_iter().next();
    let note = note.ok_or_else(|| AnkiError::Rejected("Anki no longer has this note".into()))?;
    let mut references = Vec::new();
    for attachment in attachments {
        let stored = store_media(anki, &attachment.filename, &attachment.data).await?;
        let reference = match attachment.kind {
            AttachmentKind::Audio => format!("[sound:{stored}]"),
            AttachmentKind::Picture => format!("<img src=\"{stored}\">"),
        };
        references.extend(attachment.fields.iter().map(|f| (f.clone(), reference.clone())));
    }
    update_fields(anki, note_id, &with_references(&note.fields, references)).await
}

/// The fields `references` go in, each with its reference appended unless it's already
/// there, so attaching a file again doesn't add it twice.
fn with_references(
    note: &HashMap<String, String>,
    references: Vec<(String, String)>,
) -> HashMap<String, String> {
    let mut fields: HashMap<String, String> = HashMap::new();
    for (field, reference) in references {
        let value =
            fields.entry(field).or_insert_with_key(|f| note.get(f).cloned().unwrap_or_default());
        if !value.contains(&reference) {
            value.push_str(&reference);
        }
    }
    fields
}

pub(super) async fn store_media(
    anki: &Anki,
    filename: &str,
    base64_data: &str,
) -> Result<String, AnkiError> {
    request(anki, "storeMediaFile", Some(json!({ "filename": filename, "data": base64_data })))
        .await
}

pub(super) async fn media(anki: &Anki, filename: &str) -> Result<Option<String>, AnkiError> {
    // A missing file answers `false`.
    let result: Option<serde_json::Value> =
        send(anki, None, "retrieveMediaFile", Some(json!({ "filename": filename }))).await?;
    Ok(result.and_then(|v| v.as_str().map(str::to_string)))
}

pub(super) async fn browse(anki: &Anki, query: &str) -> Result<(), AnkiError> {
    request_empty(anki, "guiBrowse", Some(json!({ "query": query }))).await
}

pub(super) async fn select_card(anki: &Anki, card_id: u64) -> Result<(), AnkiError> {
    request_empty(anki, "guiSelectCard", Some(json!({ "card": card_id }))).await
}

#[cfg(test)]
mod tests {
    use futures::{
        stream,
        StreamExt,
        TryStreamExt,
    };
    use serde_json::json;

    use super::*;

    #[test]
    fn attaching_keeps_the_field_and_adds_each_file_once() {
        let audio = "[sound:yomine-a.mp3]".to_string();
        let picture = "<img src=\"yomine-b.jpg\">".to_string();
        let note = HashMap::from([("Media".to_string(), audio.clone())]);
        let refs =
            vec![("Media".to_string(), picture.clone()), ("Media".to_string(), audio.clone())];
        assert_eq!(with_references(&note, refs)["Media"], format!("{audio}{picture}"));
    }

    #[test]
    fn undo_lookup_does_not_confuse_errors_with_deleted_notes() {
        assert!(checked_note_ids(vec![99], &[42]).is_err());
        assert!(checked_note_ids(vec![], &[42]).unwrap().is_empty());
    }

    async fn server(
        response: serde_json::Value,
    ) -> (Anki, tokio::task::JoinHandle<serde_json::Value>) {
        use tokio::io::{
            AsyncBufReadExt,
            AsyncReadExt,
            AsyncWriteExt,
            BufReader,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.2:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.unwrap();
            let body = serde_json::from_slice(&body).unwrap();
            let response = response.to_string();
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", response.len(), response).as_bytes()).await.unwrap();
            body
        });
        (
            super::super::probe(AnkiConnectionSettings {
                host: "127.0.0.2".into(),
                port: std::num::NonZeroU16::new(port).unwrap(),
                api_key: "draft-key".into(),
            }),
            task,
        )
    }

    #[tokio::test]
    async fn draft_probe_uses_its_own_connection_without_changing_the_active_one() {
        let original = super::super::connection::active();
        let (anki, request) = server(json!({ "result": 6, "error": null })).await;
        assert_eq!(anki.version().await.unwrap(), 6);
        assert_eq!(
            request.await.unwrap(),
            json!({ "action": "version", "version": 6, "key": "draft-key" })
        );
        assert!(original == super::super::connection::active());
    }

    #[tokio::test]
    async fn authentication_and_missing_results_fail_without_exposing_the_key() {
        for response in [
            json!({ "result": null, "error": "invalid key: draft-key" }),
            json!({ "result": null, "error": null }),
        ] {
            let (anki, request) = server(response).await;
            let error = anki.version().await.unwrap_err().to_string();
            assert!(!error.contains("draft-key"));
            request.await.unwrap();
        }
    }

    #[tokio::test]
    async fn draft_model_lookup_escapes_the_note_type_name() {
        let (anki, request) = server(json!({ "result": [], "error": null })).await;
        assert!(anki.sample_note("Model \"A\"").await.unwrap().is_none());
        let request = request.await.unwrap();
        assert_eq!(request["action"], "findNotes");
        assert_eq!(request["params"]["query"], "note:\"Model \\\"A\\\"\"");
    }

    #[test]
    fn default_requests_keep_the_unauthenticated_protocol() {
        let request =
            build_request(&AnkiConnectionSettings::default(), "version", None).build().unwrap();
        assert_eq!(request.url().as_str(), "http://localhost:8765/");
        assert_eq!(request.method(), reqwest::Method::POST);
        let body: serde_json::Value =
            serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
        assert_eq!(body, json!({ "action": "version", "version": 6 }));
    }

    #[test]
    fn custom_connection_sends_key_at_the_top_level() {
        let connection = AnkiConnectionSettings {
            host: "192.168.1.20".into(),
            port: std::num::NonZeroU16::new(18765).unwrap(),
            api_key: " key-\"with\\escapes ".into(),
        };
        for (action, params) in
            [("version", None), ("findNotes", Some(json!({ "query": "deck:Default" })))]
        {
            let request = build_request(&connection, action, params.clone()).build().unwrap();
            assert_eq!(request.url().as_str(), "http://192.168.1.20:18765/");
            let body: serde_json::Value =
                serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
            assert_eq!(body["action"], action);
            assert_eq!(body["version"], 6);
            assert_eq!(body["key"], connection.api_key);
            assert_eq!(body.get("params"), params.as_ref());
        }
    }

    #[test]
    fn requests_support_hostnames_and_ipv6() {
        for (host, expected) in [
            ("anki.local", "http://anki.local:8765/"),
            ("::1", "http://[::1]:8765/"),
            ("[2001:db8::1]", "http://[2001:db8::1]:8765/"),
        ] {
            let connection = AnkiConnectionSettings { host: host.into(), ..Default::default() };
            let request = build_request(&connection, "version", None).build().unwrap();
            assert_eq!(request.url().as_str(), expected);
        }
    }

    #[tokio::test]
    async fn localhost_reaches_an_ipv4_server_that_closes_every_connection() {
        use tokio::io::{
            AsyncBufReadExt,
            AsyncReadExt,
            AsyncWriteExt,
            BufReader,
        };
        const REQUESTS: usize = 16;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            for _ in 0..REQUESTS {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut stream = BufReader::new(stream);
                    let mut length = 0;
                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).await.unwrap();
                        if line == "\r\n" {
                            break;
                        }
                        if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    stream.read_exact(&mut vec![0; length]).await.unwrap();
                    let body = r#"{"result":6,"error":null}"#;
                    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                    stream.write_all(format!("{head}{body}").as_bytes()).await.unwrap();
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                });
            }
        });
        let connection = AnkiConnectionSettings {
            host: "localhost".into(),
            port: std::num::NonZeroU16::new(port).unwrap(),
            api_key: String::new(),
        };
        let responses: Vec<Response<u32>> = stream::iter(0..REQUESTS)
            .map(|_| async {
                build_request(&connection, "version", None).send().await?.json().await
            })
            .buffer_unordered(8)
            .try_collect()
            .await
            .unwrap();
        assert!(responses.iter().all(|r| r.result == Some(6)));
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .expect("every request must open its own connection")
            .unwrap();
    }

    async fn sequential_server(
        handler: impl Fn(serde_json::Value) -> serde_json::Value + Send + Sync + 'static,
        expected_requests: usize,
        api_key: &str,
    ) -> (Anki, tokio::task::JoinHandle<Vec<serde_json::Value>>) {
        use tokio::io::{
            AsyncBufReadExt,
            AsyncReadExt,
            AsyncWriteExt,
            BufReader,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let mut requests = Vec::with_capacity(expected_requests);
            for _ in 0..expected_requests {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    assert!(stream.read_line(&mut line).await.unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                stream.read_exact(&mut body).await.unwrap();
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let response = handler(body.clone()).to_string();
                requests.push(body);
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            response.len(),
                            response
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
            requests
        });
        (
            super::super::probe(AnkiConnectionSettings {
                host: "127.0.0.1".into(),
                port: std::num::NonZeroU16::new(port).unwrap(),
                api_key: api_key.into(),
            }),
            task,
        )
    }

    #[tokio::test]
    async fn note_types_uses_multi_and_preserves_api_key() {
        let (anki, requests) = sequential_server(
            |req| match req["action"].as_str().unwrap() {
                "modelNamesAndIds" => {
                    json!({ "result": { "Lapis": 100, "Kaishi": 200 }, "error": null })
                }
                "multi" => {
                    let results: Vec<serde_json::Value> = req["params"]["actions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|sub| {
                            assert_eq!(sub["key"], "secret-key");
                            assert_eq!(sub["version"], 6);
                            let fields = match sub["params"]["modelName"].as_str().unwrap() {
                                "Lapis" => json!(["Expression", "ExpressionReading"]),
                                "Kaishi" => json!(["Word", "Word Reading"]),
                                other => panic!("unexpected model {other}"),
                            };
                            json!({ "result": fields, "error": null })
                        })
                        .collect();
                    json!({ "result": results, "error": null })
                }
                other => panic!("unexpected action {other}"),
            },
            2,
            "secret-key",
        )
        .await;

        let mut models = anki.note_types().await.unwrap();
        models.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].name, "Kaishi");
        assert_eq!(models[0].id, 200);
        assert_eq!(models[0].fields, vec!["Word", "Word Reading"]);
        assert_eq!(models[1].name, "Lapis");
        assert_eq!(models[1].id, 100);
        assert_eq!(models[1].fields, vec!["Expression", "ExpressionReading"]);

        let seen = requests.await.unwrap();
        assert_eq!(seen[0]["action"], "modelNamesAndIds");
        assert_eq!(seen[1]["action"], "multi");
    }

    #[tokio::test]
    async fn note_types_falls_back_sequentially_when_multi_is_unsupported() {
        let (anki, requests) = sequential_server(
            |req| match req["action"].as_str().unwrap() {
                "modelNamesAndIds" => {
                    json!({ "result": { "A": 1, "B": 2, "C": 3 }, "error": null })
                }
                "multi" => json!({ "result": null, "error": "unsupported action" }),
                "modelFieldNames" => {
                    let name = req["params"]["modelName"].as_str().unwrap();
                    json!({ "result": [format!("{name}1"), format!("{name}2")], "error": null })
                }
                other => panic!("unexpected action {other}"),
            },
            5,
            "",
        )
        .await;

        let mut models = anki.note_types().await.unwrap();
        models.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].fields, vec!["A1", "A2"]);
        assert_eq!(models[1].fields, vec!["B1", "B2"]);
        assert_eq!(models[2].fields, vec!["C1", "C2"]);
        assert_eq!(requests.await.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn note_types_returns_empty_when_no_models_exist() {
        let (anki, requests) =
            sequential_server(|_| json!({ "result": {}, "error": null }), 1, "").await;

        let models = anki.note_types().await.unwrap();
        assert!(models.is_empty());
        assert_eq!(requests.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn can_add_notes_flags_duplicates_and_notes_preserve_field_order() {
        let (anki, requests) = sequential_server(
            |req| match req["action"].as_str().unwrap() {
                "notesInfo" => json!({
                    "result": [{
                        "noteId": 42,
                        "modelName": "Japanese-75658",
                        "cards": [101],
                        "fields": {
                            "Expression": { "value": "<b>一つ</b>だ。", "order": 7 },
                            "Vocabulary-Kanji": { "value": "一つ", "order": 0 },
                            "Vocabulary-Kana": { "value": "ひとつ", "order": 2 }
                        }
                    }],
                    "error": null
                }),
                "canAddNotesWithErrorDetail" => json!({
                    "result": [
                        { "canAdd": false, "error": "cannot create note because it is a duplicate" },
                        { "canAdd": true }
                    ],
                    "error": null
                }),
                other => panic!("unexpected action {other}"),
            },
            2,
            "",
        )
        .await;

        let notes = anki.notes(&[42]).await.unwrap();
        assert_eq!(
            notes[0].field_order,
            vec!["Vocabulary-Kanji", "Vocabulary-Kana", "Expression"]
        );

        let checks = vec![
            DuplicateCheckNote {
                deck: "Core".into(),
                model: "JP-ImmersionNote".into(),
                fields: HashMap::from([("Expression".into(), "仮病".into())]),
                scope: "deck",
            },
            DuplicateCheckNote {
                deck: "Core".into(),
                model: "JP-ImmersionNote".into(),
                fields: HashMap::from([("Expression".into(), "未知".into())]),
                scope: "deck",
            },
        ];
        assert_eq!(anki.duplicate_checks(&checks).await.unwrap(), vec![true, false]);
        assert_eq!(requests.await.unwrap().len(), 2);
    }
}
