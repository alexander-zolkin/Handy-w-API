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
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use log::{debug, info, warn};
use tauri::{AppHandle, Emitter};

use crate::managers::transcription::ModelStateEvent;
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

    /// `(loaded, loading)` of `model` from the `/models` listing; `None` when the
    /// server can't be reached or doesn't report load state (then nothing waits).
    fn model_state(&self, model: &str) -> Option<(bool, bool)> {
        let request = self
            .auth(self.client.get(format!("{}/models", self.base)))
            .timeout(Duration::from_secs(3));
        let body = tauri::async_runtime::block_on(Self::json(request)).ok()?;
        let entry = body
            .get("data")?
            .as_array()?
            .iter()
            .find(|e| e.get("id").and_then(|v| v.as_str()) == Some(model))?;
        let loaded = entry.get("loaded")?.as_bool()?;
        let loading = entry.get("loading").and_then(|v| v.as_bool()).unwrap_or(false);
        Some((loaded, loading))
    }

    fn request_load(&self, model: &str) -> Result<(), String> {
        let form = reqwest::multipart::Form::new().text("model", model.to_string());
        let request = self
            .auth(self.client.post(format!("{}/models/load", self.base)))
            .multipart(form)
            .timeout(Duration::from_secs(10));
        tauri::async_runtime::block_on(Self::json(request)).map(|_| ())
    }

    /// Ask the server to load `model` and wait until it reports it loaded.
    fn load_and_wait(&self, model: &str, timeout: Duration) -> Result<(), String> {
        self.request_load(model)?;
        let started = Instant::now();
        loop {
            std::thread::sleep(Duration::from_millis(400));
            match self.model_state(model) {
                Some((true, _)) => return Ok(()),
                Some((false, true)) => {}
                Some((false, false)) if started.elapsed() > Duration::from_secs(3) => {
                    return Err("the server could not load the model (see its log)".to_string())
                }
                None if started.elapsed() > Duration::from_secs(10) => {
                    return Err("the speech server stopped answering".to_string())
                }
                _ => {}
            }
            if started.elapsed() > timeout {
                return Err(format!("the model did not load within {}s", timeout.as_secs()));
            }
        }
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


// ---------------------------------------------------------------- model readiness

/// A server model load is in progress for the current dictation.
static MODEL_LOADING: AtomicBool = AtomicBool::new(false);
static LOAD_GATE: (Mutex<()>, Condvar) = (Mutex::new(()), Condvar::new());

fn emit_model_state(app: &AppHandle, event_type: &str, model: &str, error: Option<String>) {
    let _ = app.emit(
        "model-state-changed",
        ModelStateEvent {
            event_type: event_type.to_string(),
            model_id: Some(model.to_string()),
            model_name: Some(model.to_string()),
            error,
        },
    );
}

/// Makes sure `model` is loaded on the server before the user starts talking.
/// `true` when it already is (or the server doesn't report load state).
/// Otherwise the load starts now, Handy shows its own "Loading model" state
/// (the same one as a local cold start), and `false` is returned:
/// [`wait_until_loaded`] holds the "speak now" cue until the model is ready.
pub fn ensure_loaded(
    app: &AppHandle,
    provider: &RemoteSpeechProvider,
    api_key: &str,
    model: &str,
) -> bool {
    if crate::tray::remote_model_loaded(model) {
        return true;
    }
    let server = Server {
        client: reqwest::Client::new(),
        base: provider.base_url.trim().trim_end_matches('/').to_string(),
        api_key: api_key.to_string(),
    };
    match server.model_state(model) {
        Some((false, _)) => {}
        _ => return true,
    }
    {
        let _gate = LOAD_GATE.0.lock().unwrap_or_else(|e| e.into_inner());
        if MODEL_LOADING.swap(true, Ordering::SeqCst) {
            return false; // a load for an earlier press is already being watched
        }
    }
    info!("Server model '{}' is not loaded; loading it before recording", model);
    emit_model_state(app, "loading_started", model, None);
    let app = app.clone();
    let model = model.to_string();
    let _ = std::thread::Builder::new()
        .name("remote-model-load".into())
        .spawn(move || {
            let started = Instant::now();
            let result = server.load_and_wait(&model, Duration::from_secs(180));
            match &result {
                Ok(()) => {
                    info!("Server model '{}' ready after {:.1}s", model, started.elapsed().as_secs_f32());
                    emit_model_state(&app, "loading_completed", &model, None);
                }
                Err(e) => {
                    warn!("Server model '{}' failed to load: {}", model, e);
                    emit_model_state(&app, "loading_failed", &model, Some(e.clone()));
                }
            }
            {
                let _gate = LOAD_GATE.0.lock().unwrap_or_else(|e| e.into_inner());
                MODEL_LOADING.store(false, Ordering::SeqCst);
            }
            LOAD_GATE.1.notify_all();
            tauri::async_runtime::block_on(crate::tray::refresh_remote_models(&app));
        });
    false
}

/// Blocks while a server model load started by [`ensure_loaded`] is running.
pub fn wait_until_loaded(timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut gate = LOAD_GATE.0.lock().unwrap_or_else(|e| e.into_inner());
    while MODEL_LOADING.load(Ordering::SeqCst) {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        gate = LOAD_GATE
            .1
            .wait_timeout(gate, deadline - now)
            .unwrap_or_else(|e| e.into_inner())
            .0;
    }
}
