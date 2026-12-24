//! Speaking, and living beside a microphone.
//!
//! - Edge TTS neural voices (any voice name with "Neural", e.g. th-TH-NiwatNeural) are fetched with the
//!   `edge-tts` CLI and played with afplay; other names go to macOS `say` as before.
//! - While speaking, the voice-call mic is muted the way the dustboy voice call expects: the flag file
//!   /tmp/voice-call.mute exists, and each spoken window is appended to /tmp/voice-call.spoke.
//! - Each spoken line is appended to /tmp/voice-call.said.log ("[HH:MM:SS] said (voice): text"),
//!   which OrbListen shows on the board's screen.
//! - Interrupt: POST /stop, or "INT" on UDP 50072 (the board, when the human taps the middle of its
//!   screen), stops the line now and skips everything queued.

use std::fs::OpenOptions;
use std::io::Write;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::state::AppState;

pub const MUTE: &str = "/tmp/voice-call.mute";
pub const SPOKE: &str = "/tmp/voice-call.spoke";
pub const SAID: &str = "/tmp/voice-call.said.log";
pub const INTERRUPT_PORT: u16 = 50072;
pub const DEFAULT_VOICE: &str = "th-TH-NiwatNeural";

static PLAYING: Mutex<Option<Child>> = Mutex::new(None);
static CUT_MS: AtomicU64 = AtomicU64::new(0);

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn append(path: &str, line: &str) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(f, "{}", line);
    }
}

/// A Finder-launched app has a bare PATH, so look where `uv tool install edge-tts` puts it first.
fn edge_tts() -> String {
    let home = std::env::var("HOME").unwrap_or_default();
    for p in [format!("{home}/.local/bin/edge-tts"), "/opt/homebrew/bin/edge-tts".to_string()] {
        if std::path::Path::new(&p).exists() {
            return p;
        }
    }
    "edge-tts".to_string()
}

/// Build the command that speaks: an Edge mp3 played by afplay, or `say`.
fn player(text: &str, voice: &str, rate: u32, id: u64) -> (Command, String, Option<String>) {
    if voice.contains("Neural") {
        let mp3 = format!("/tmp/voice-tray-{id}.mp3");
        let edge_rate = std::env::var("VOICE_TRAY_EDGE_RATE").unwrap_or_else(|_| "+20%".to_string());
        let ok = Command::new(edge_tts())
            .args(["--voice", voice, "--rate", &edge_rate, "--text", text, "--write-media", &mp3])
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false);
        if ok {
            let mut c = Command::new("afplay");
            c.arg(&mp3);
            return (c, voice.to_string(), Some(mp3));
        }
    }
    let say_voice = if voice.contains("Neural") { "Kanya" } else { voice };   // Edge failed: a local Thai voice
    let mut c = Command::new("say");
    c.args(["-v", say_voice, "-r", &rate.to_string(), "--", text]);
    (c, say_voice.to_string(), None)
}

/// Speak one line, muting the voice-call mic around it. Returns false when it was cut off.
pub fn speak(text: &str, voice: &str, rate: u32, id: u64, queued_at_ms: u64) -> bool {
    if queued_at_ms < CUT_MS.load(Ordering::SeqCst) {
        return false;                                     // queued before the last interrupt
    }
    let (mut cmd, used, mp3) = player(text, voice, rate, id);
    let _ = std::fs::write(MUTE, b"");
    let t0 = now_ms();
    if let Ok(child) = cmd.spawn() {
        if let Ok(mut p) = PLAYING.lock() {
            *p = Some(child);
        }
        loop {                                            // poll, so stop() can take the lock and kill it
            let done = PLAYING.lock().map(|mut p| match p.as_mut() {
                Some(c) => !matches!(c.try_wait(), Ok(None)),
                None => true,
            }).unwrap_or(true);
            if done { break; }
            std::thread::sleep(Duration::from_millis(20));
        }
        if let Ok(mut p) = PLAYING.lock() {
            *p = None;
        }
    }
    let t1 = now_ms();
    let cut = t0 < CUT_MS.load(Ordering::SeqCst);
    append(SPOKE, &format!("{} {}", t0 as f64 / 1000.0, t1 as f64 / 1000.0));
    let mark = if cut { " [ตัดโดยการแตะ]" } else { "" };
    append(SAID, &format!("[{}] said ({}): {}{}", chrono::Local::now().format("%H:%M:%S"), used, text, mark));
    if let Some(f) = mp3 {
        let _ = std::fs::remove_file(f);
    }
    !cut
}

/// Nothing left to say: let the mic hear again.
pub fn unmute() {
    let _ = std::fs::remove_file(MUTE);
}

/// Stop the line playing now and skip everything queued. Returns how many queued lines were skipped.
pub fn stop(state: &Arc<AppState>) -> usize {
    CUT_MS.store(now_ms(), Ordering::SeqCst);
    if let Ok(mut p) = PLAYING.lock() {
        if let Some(c) = p.as_mut() {
            let _ = c.kill();
        }
    }
    let mut skipped = 0;
    if let Ok(mut t) = state.timeline.lock() {
        for e in t.iter_mut().filter(|e| e.status == "queued") {
            e.status = "skipped".to_string();
            skipped += 1;
        }
    }
    unmute();
    skipped
}

/// The board's middle-of-screen tap arrives as "INT" on UDP 50072.
pub fn listen_interrupts(state: Arc<AppState>) {
    std::thread::spawn(move || {
        let Ok(sock) = std::net::UdpSocket::bind(("0.0.0.0", INTERRUPT_PORT)) else {
            eprintln!("interrupt port {INTERRUPT_PORT} busy (speaker.py running?)");
            return;
        };
        let mut buf = [0u8; 64];
        while let Ok((n, _)) = sock.recv_from(&mut buf) {
            if buf[..n].starts_with(b"INT") {
                let skipped = stop(&state);
                append(SAID, &format!("[{}] interrupted by touch ({} skipped)",
                                      chrono::Local::now().format("%H:%M:%S"), skipped));
            }
        }
    });
}
