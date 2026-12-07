//! adzol fork: live dictation through a model on the speech server that
//! streams natively (STT Hub stream sessions, `"streaming": true` in its
//! `/models` listing). Audio goes to the server while recording and the text
//! comes back as it is decoded. Models that don't stream use the single batch
//! request as before; nothing here imitates streaming for them.
//!
//! Protocol (STT Hub):
//!   POST   {base}/audio/streams          form: model, language -> {"id"}
//!   POST   {base}/audio/streams/{id}     PCM s16le 16 kHz mono -> {"text", "delta"}
//!   POST   {base}/audio/streams/{id}/finish                   -> {"text"}
//!   DELETE {base}/audio/streams/{id}

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::Mutex;
use std::time::Duration;

use log::{debug, info, warn};
use tauri::AppHandle;

use crate::settings::RemoteSpeechProvider;

/// Audio per request: 300 ms at 16 kHz.
const PACKET_SAMPLES: usize = 4_800;

enum Msg {
    Audio(Vec<f32>),
    Finish(Sender<Option<String>>),
    Cancel,
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static TX: Mutex<Option<Sender<Msg>>> = Mutex::new(None);

/// A live server stream belongs to the current recording.
pub fn is_active() -> bool {
    ACTIVE.load(Ordering::Relaxed)
}

/// Start streaming the coming recording to `model` on the server.
pub fn start(
    app: &AppHandle,
    provider: RemoteSpeechProvider,
    api_key: String,
    model: String,
    language: Option<String>,
) {
    cancel();
    let (tx, rx) = mpsc::channel();
    *TX.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    ACTIVE.store(true, Ordering::Relaxed);
    let app = app.clone();
    let spawned = std::thread::Builder::new()
        .name("remote-stream".into())
        .spawn(move || run(app, provider, api_key, model, language, rx));
    if let Err(e) = spawned {
        warn!("Could not start the remote stream thread: {}", e);
        let _ = take();
    }
}

/// Recorder frames (16 kHz mono). A relaxed load when no stream is open.
pub fn feed(frame: &[f32]) {
    if !ACTIVE.load(Ordering::Relaxed) {
        return;
    }
    if let Some(tx) = TX.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
        let _ = tx.send(Msg::Audio(frame.to_vec()));
    }
}

/// The stream's final text. `None` when there was no stream or it failed;
/// the caller then sends the recording as one batch request.
pub fn finish(timeout: Duration) -> Option<String> {
    let tx = take()?;
    let (reply_tx, reply_rx) = mpsc::channel();
    tx.send(Msg::Finish(reply_tx)).ok()?;
    reply_rx.recv_timeout(timeout).ok().flatten()
}

/// Drop the live stream without a result (cancel, failed start, no audio).
pub fn cancel() {
    if let Some(tx) = take() {
        let _ = tx.send(Msg::Cancel);
    }
}

fn take() -> Option<Sender<Msg>> {
    ACTIVE.store(false, Ordering::Relaxed);
    TX.lock().unwrap_or_else(|e| e.into_inner()).take()
}

struct Server {
    client: reqwest::Client,
    base: String,
    api_key: String,
}

impl Server {
    fn auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.api_key.trim().is_empty() {
            request
        } else {
            request.bearer_auth(self.api_key.trim())
        }
    }

    async fn json(request: reqwest::RequestBuilder) -> Result<serde_json::Value, String> {
        let response = request.send().await.map_err(|e| e.to_string())?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(format!("HTTP {}: {}", status, body.chars().take(200).collect::<String>()));
        }
        response.json().await.map_err(|e| e.to_string())
    }

    fn open(&self, model: &str, language: Option<&str>) -> Result<String, String> {
        let mut form = reqwest::multipart::Form::new().text("model", model.to_string());
        if let Some(language) = language {
            form = form.text("language", language.to_string());
        }
        // The model may still be loading on the server: frames queue meanwhile.
        let request = self
            .auth(self.client.post(format!("{}/audio/streams", self.base)))
            .multipart(form)
            .timeout(Duration::from_secs(180));
        let body = tauri::async_runtime::block_on(Self::json(request))?;
        body.get("id")
            .and_then(|id| id.as_str())
            .map(str::to_string)
            .ok_or_else(|| "no stream id in the reply".to_string())
    }

    fn send(&self, id: &str, pcm: &[f32]) -> Result<String, String> {
        let bytes: Vec<u8> = pcm
            .iter()
            .flat_map(|s| ((s.clamp(-1.0, 1.0) * 32767.0) as i16).to_le_bytes())
            .collect();
        let request = self
            .auth(self.client.post(format!("{}/audio/streams/{}", self.base, id)))
            .header("Content-Type", "application/octet-stream")
            .body(bytes)
            .timeout(Duration::from_secs(30));
        let body = tauri::async_runtime::block_on(Self::json(request))?;
        Ok(body.get("text").and_then(|t| t.as_str()).unwrap_or_default().to_string())
    }

    fn finish(&self, id: &str) -> Result<String, String> {
        let request = self
            .auth(self.client.post(format!("{}/audio/streams/{}/finish", self.base, id)))
            .timeout(Duration::from_secs(30));
        let body = tauri::async_runtime::block_on(Self::json(request))?;
        Ok(body.get("text").and_then(|t| t.as_str()).unwrap_or_default().to_string())
    }

    fn close(&self, id: &str) {
        let request = self
            .auth(self.client.delete(format!("{}/audio/streams/{}", self.base, id)))
            .timeout(Duration::from_secs(5));
        let _ = tauri::async_runtime::block_on(request.send());
    }
}

fn run(
    app: AppHandle,
    provider: RemoteSpeechProvider,
    api_key: String,
    model: String,
    language: Option<String>,
    rx: Receiver<Msg>,
) {
    let server = Server {
        client: reqwest::Client::new(),
        base: provider.base_url.trim().trim_end_matches('/').to_string(),
        api_key,
    };
    let mut id = match server.open(&model, language.as_deref()) {
        Ok(id) => {
            info!("Remote stream {} opened on '{}'", id, model);
            Some(id)
        }
        Err(e) => {
            warn!("Remote stream unavailable ({}); the recording will be sent in one request", e);
            None
        }
    };
    let mut pending: Vec<f32> = Vec::new();
    let mut text = String::new();

    loop {
        let msg = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(msg) => Some(msg),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => {
                if let Some(id) = &id {
                    server.close(id);
                }
                return;
            }
        };
        match msg {
            Some(Msg::Audio(pcm)) => {
                if id.is_some() {
                    pending.extend_from_slice(&pcm);
                }
            }
            Some(Msg::Finish(reply)) => {
                let result = id.as_ref().and_then(|stream_id| {
                    if !pending.is_empty() {
                        if let Err(e) = server.send(stream_id, &pending) {
                            warn!("Remote stream failed on the last audio: {}", e);
                            server.close(stream_id);
                            return None;
                        }
                    }
                    match server.finish(stream_id) {
                        Ok(final_text) => {
                            info!("Remote stream {} finished ({} chars)", stream_id, final_text.len());
                            Some(final_text)
                        }
                        Err(e) => {
                            warn!("Remote stream finish failed: {}", e);
                            None
                        }
                    }
                });
                let _ = reply.send(result);
                return;
            }
            Some(Msg::Cancel) => {
                if let Some(id) = &id {
                    server.close(id);
                    debug!("Remote stream {} cancelled", id);
                }
                return;
            }
            None => {}
        }
        // Send in ~300 ms packets; a burst queued during a request goes in one.
        if pending.len() >= PACKET_SAMPLES {
            if let Some(stream_id) = id.clone() {
                match server.send(&stream_id, &pending) {
                    Ok(updated) => {
                        if updated != text {
                            text = updated;
                            crate::managers::transcription::emit_stream_text(&app, text.trim(), "");
                        }
                    }
                    Err(e) => {
                        warn!("Remote stream failed ({}); the recording will be sent in one request", e);
                        server.close(&stream_id);
                        id = None;
                    }
                }
            }
            pending.clear();
        }
    }
}
