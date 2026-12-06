//! luna-mornye: the sidecar that lets Luna (C#, .NET Framework) use the Mornye backend.
//!
//! It is a thin JSON-lines bridge over Mornye's desktop C ABI (`mornye_init`, `mornye_call`,
//! `mornye_cancel`, `mornye_subscribe`). Luna sends the same method names and argument shapes
//! that Mornye's Flutter app sends, so Luna and Mornye share one backend contract.
//! The full contract is `engine/BRIDGE.md`.

use base64::Engine as _;
use serde_json::{Value, json};
use std::io::{BufRead, Write};

/// The Mornye commit this build links. Keep in step with `engine/Cargo.toml`.
const MORNYE_REV: &str = "299321ddaf145a60f985af6993b9b5e2b6038601";
/// The Mornye app version this build targets. Reported to extensions on init.
const MORNYE_APP_VERSION: &str = "5.5.1";

fn main() {
    let arg = std::env::args().nth(1).unwrap_or_default();
    match arg.as_str() {
        "--version" => println!(
            "luna-mornye {} (mornye {})",
            env!("CARGO_PKG_VERSION"),
            &MORNYE_REV[..7]
        ),
        "--methods" => println!("{}", json!(mornye_desktop::implemented_methods())),
        "rpc" => rpc(),
        _ => {
            eprintln!("usage: luna-mornye --version | --methods | rpc");
            std::process::exit(2);
        }
    }
}

/// Writes one JSON line to stdout. The stdout lock keeps lines from different threads whole.
fn emit(line: &Value) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

/// Turns one callback buffer into the `data` (JSON) or `b64` (binary) field of a reply line.
fn reply_line(id: u64, kind: i32, bytes: &[u8]) -> Value {
    if kind == mornye_desktop::kind::BINARY_RESULT {
        return json!({"id": id, "kind": kind, "b64": base64::engine::general_purpose::STANDARD.encode(bytes)});
    }
    let data = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice::<Value>(bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(bytes).into_owned()))
    };
    json!({"id": id, "kind": kind, "data": data})
}

/// Mornye calls this from its worker threads. It copies the buffer, frees it, and prints one line.
extern "C" fn on_callback(id: u64, kind: i32, data: *const u8, len: usize) {
    let bytes = if data.is_null() || len == 0 {
        Vec::new()
    } else {
        // SAFETY: Mornye passes a buffer of exactly `len` bytes that stays valid until mornye_free.
        let copy = unsafe { std::slice::from_raw_parts(data, len) }.to_vec();
        // SAFETY: the pointer and length come from this callback and are freed exactly once.
        unsafe { mornye_desktop::mornye_free(data as *mut u8, len) };
        copy
    };
    emit(&reply_line(id, kind, &bytes));
}

/// Set by the first `init`. Mornye drops calls made before init without a reply, so the bridge answers them itself.
static INITIALIZED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Handles one request line. Returns an error text for a malformed request.
fn handle(line: &str) -> Result<(), String> {
    // .NET Framework writers may start the stream with a UTF-8 byte order mark.
    let line = line.trim_start_matches('\u{feff}');
    let request: Value = serde_json::from_str(line).map_err(|e| format!("not JSON: {e}"))?;
    let op = request["op"].as_str().unwrap_or("");
    if op != "init" && !INITIALIZED.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(format!("{op} before init"));
    }
    match op {
        "init" => {
            if !request["config"].is_object() {
                return Err("init needs a config object".into());
            }
            INITIALIZED.store(true, std::sync::atomic::Ordering::SeqCst);
            let mut cfg = request["config"].clone();
            if let Some(obj) = cfg.as_object_mut() {
                obj.insert("app_version".into(), json!(MORNYE_APP_VERSION));
            }
            let config = cfg.to_string();
            // SAFETY: pointer and length describe a live String for the duration of the call.
            unsafe {
                mornye_desktop::mornye_init(Some(on_callback), config.as_ptr(), config.len())
            };
            emit(&json!({"id": 0, "kind": "ready"}));
        }
        "call" => {
            let id = request["id"].as_u64().ok_or("call needs a numeric id")?;
            let method = request["method"].as_str().ok_or("call needs a method")?;
            if id == 0 {
                return Err("id 0 is reserved for pushed events".into());
            }
            let method = std::ffi::CString::new(method).map_err(|_| "method contains NUL")?;
            let args = match &request["args"] {
                Value::Null => String::new(),
                args => args.to_string(),
            };
            // SAFETY: all pointers describe live, correctly sized buffers for the duration of the call.
            unsafe {
                mornye_desktop::mornye_call(
                    id,
                    method.as_ptr(),
                    args.as_ptr(),
                    args.len(),
                    std::ptr::null(),
                    0,
                )
            };
        }
        "cancel" => mornye_desktop::mornye_cancel(request["id"].as_u64().ok_or("cancel needs an id")?),
        "subscribe" => mornye_desktop::mornye_subscribe(kind_of(&request)?),
        "unsubscribe" => mornye_desktop::mornye_unsubscribe(kind_of(&request)?),
        _ => return Err(format!("unknown op: {op}")),
    }
    Ok(())
}

fn kind_of(request: &Value) -> Result<i32, String> {
    request["kind"]
        .as_i64()
        .and_then(|k| i32::try_from(k).ok())
        .ok_or_else(|| "needs a numeric kind".to_string())
}

/// The reply for a rejected request. A rejected `call` with a usable id is answered as an error of that id,
/// so Luna never waits for an id that will not be answered; everything else is a `bad_request` on id 0.
fn rejection(line: &str, message: String) -> Value {
    let request: Value = serde_json::from_str(line.trim_start_matches('\u{feff}')).unwrap_or(Value::Null);
    match request["id"].as_u64() {
        Some(id) if id != 0 && request["op"] == "call" => {
            json!({"id": id, "kind": mornye_desktop::kind::ERROR, "data": {"code": "bad_request", "message": message, "details": null}})
        }
        _ => json!({"id": 0, "kind": "bad_request", "data": message}),
    }
}

/// Reads requests until stdin closes. Luna owns this process: when Luna exits or kills it,
/// stdin closes and the sidecar exits, so no orphan process stays behind. Calls still running
/// at that moment get no reply (see BRIDGE.md, "Lifetime").
fn rpc() {
    let mut input = std::io::stdin().lock();
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        match input.read_until(b'\n', &mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        // Invalid UTF-8 must not end the bridge: it becomes a rejected line instead.
        let line = String::from_utf8_lossy(&buffer);
        let line = line.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
        if line.is_empty() {
            continue;
        }
        if let Err(message) = handle(line) {
            emit(&rejection(line, message));
        }
    }
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_reply_is_parsed() {
        let line = reply_line(7, 0, br#"{"ok":true}"#);
        assert_eq!(line["id"], 7);
        assert_eq!(line["data"]["ok"], true);
    }

    #[test]
    fn non_json_reply_is_kept_as_text() {
        let line = reply_line(1, 1, b"plain text");
        assert_eq!(line["data"], "plain text");
    }

    #[test]
    fn binary_reply_is_base64() {
        let line = reply_line(2, mornye_desktop::kind::BINARY_RESULT, &[0xff, 0x00]);
        assert_eq!(line["b64"], "/wA=");
        assert!(line.get("data").is_none());
    }

    #[test]
    fn bad_requests_are_rejected() {
        assert!(handle("not json").is_err());
        assert!(handle(r#"{"op":"call","method":"x"}"#).is_err());
        assert!(handle(r#"{"op":"call","id":0,"method":"x"}"#).is_err());
        assert!(handle(r#"{"op":"nope"}"#).is_err());
        assert!(handle(r#"{"op":"subscribe"}"#).is_err());
    }

    #[test]
    fn byte_order_mark_is_ignored_and_calls_need_init() {
        let error = handle("\u{feff}{\"op\":\"call\",\"id\":1,\"method\":\"x\"}").unwrap_err();
        assert_eq!(error, "call before init");
    }

    #[test]
    fn rejected_call_is_answered_on_its_own_id() {
        let line = r#"{"op":"call","id":9,"method":"x"}"#;
        let reply = rejection(line, "call before init".into());
        assert_eq!(reply["id"], 9);
        assert_eq!(reply["kind"], mornye_desktop::kind::ERROR);
        assert_eq!(reply["data"]["code"], "bad_request");
        let reply = rejection("garbage", "not JSON".into());
        assert_eq!(reply["id"], 0);
        assert_eq!(reply["kind"], "bad_request");
    }

    #[test]
    fn init_needs_a_config_object() {
        assert_eq!(handle(r#"{"op":"init"}"#).unwrap_err(), "init needs a config object");
    }
}
