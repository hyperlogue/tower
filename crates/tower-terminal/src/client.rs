type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
use std::{
    io,
    path::Path,
    time::{Duration, Instant},
};
use tower_pal::LocalTerminal;
use tower_pool_proto::{self as wire, Frame, Reply, Request, Rgb, Size};
use tower_protocol::AttachInfo;

pub async fn attach(info: AttachInfo) -> Result<()> {
    attach_with_terminal(info, LocalTerminal::open()?).await
}
pub async fn attach_with_terminal(info: AttachInfo, terminal: LocalTerminal) -> Result<()> {
    let mut socket = tower_pal::connect(Path::new(&info.pool_socket)).await?;
    let capabilities = tokio::time::timeout(
        Duration::from_secs(5),
        wire::hello_capabilities(&mut socket),
    )
    .await??;
    if info.clipboard.is_some() && !capabilities.iter().any(|c| c == "clipboard.images.v1") {
        return Err("This pool does not support clipboard attachments".into());
    }
    // Watched from before the terminal is measured, so that a change of
    // size while the session is attached to is sent once it has been.
    let mut resize = tower_pal::terminal_resize_signal()?;
    let size = dimensions(&terminal)?;
    wire::write(
        &mut socket,
        &Request::Attach {
            term: tower_pal::environment()
                .get("TERM")
                .cloned()
                .unwrap_or_else(|| "xterm-256color".into()),
            name: info.pool_session,
            size,
            clipboard: info.clipboard,
        },
    )
    .await?;
    // A refused attach ends here, before anything is asked of the terminal.
    wire::read(&mut socket).await?.json::<Reply>()?.checked()?;
    // The session answers programs that ask for the terminal's colours, so
    // it has to be told them. The answers arrive as input.
    terminal.write(b"\x1b]10;?\x1b\\\x1b]11;?\x1b\\").await?;
    let (mut read, mut write) = tokio::io::split(socket);
    let output = async {
        loop {
            match wire::read(&mut read).await? {
                Frame::Data(bytes) => terminal.write(&bytes).await?,
                Frame::Json(bytes) => {
                    match serde_json::from_slice::<Reply>(&bytes)
                        .map_err(io::Error::other)?
                        .checked()?
                    {
                        Reply::Exited { .. } => return Ok::<_, io::Error>(()),
                        Reply::Clipboard {
                            code: Some(code), ..
                        } => {
                            let code: String = code
                                .chars()
                                .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
                                .take(80)
                                .collect();
                            let notice = format!(
                                "\r\n[tower: image paste failed: {code}; pending input \
                                 discarded]\r\n"
                            );
                            terminal.write(notice.as_bytes()).await?;
                        }
                        _ => {}
                    }
                }
                Frame::Unknown => {}
            }
        }
    };
    let input = async {
        let mut buf = [0; 8192];
        let mut detach = Detach {
            reports: 2,
            ..Detach::default()
        };
        loop {
            let mut bytes = Vec::new();
            let end = tokio::select! {
                result = terminal.read(&mut buf) => {
                    let count = result?;
                    count == 0 || detach.push(&buf[..count], &mut bytes)
                }
                _ = resize.recv() => {
                    wire::write(
                        &mut write,
                        &Request::Resize {
                            size: dimensions(&terminal)?,
                        },
                    )
                    .await?;
                    false
                }
                _ = tokio::time::sleep_until(detach.deadline.unwrap_or_else(Instant::now).into()),
                    if detach.deadline.is_some() =>
                {
                    detach.expire(&mut bytes);
                    false
                }
            };
            if !bytes.is_empty() {
                wire::data(&mut write, &bytes).await?;
            }
            if std::mem::take(&mut detach.reported) {
                let [foreground, background] = detach.colors;
                let colors = Request::Colors {
                    foreground,
                    background,
                };
                wire::write(&mut write, &colors).await?;
            }
            if end {
                wire::write(&mut write, &Request::Detach).await?;
                return Ok::<_, io::Error>(());
            }
        }
    };
    // Keep the frame reader alive across input and resize events: cancelling a
    // partial length-prefixed read would lose stream alignment.
    tokio::select! {
        result = output => result?,
        result = input => result?,
        result = tower_pal::shutdown_signal() => result?,
    }
    Ok(())
}
/// The terminal's size, whatever it is: the pool keeps a session within
/// the size one may have and shows it in a corner of a larger terminal.
fn dimensions(terminal: &LocalTerminal) -> io::Result<Size> {
    let (rows, cols) = terminal.size()?;
    Ok(Size { rows, cols })
}

/// Whether `bytes` are a terminal's answer to a colour query, such as
/// `ESC ] 11 ; rgb:1e1e/1e1e/2e2e ESC \`: `Some(None)` while they may still
/// become one, then which colour it is and its value.
fn color_report(bytes: &[u8]) -> Option<Option<(usize, Rgb)>> {
    const HEADS: [&[u8]; 2] = [b"\x1b]10;rgb:", b"\x1b]11;rgb:"];
    let which = HEADS
        .iter()
        .position(|head| head.starts_with(&bytes[..bytes.len().min(head.len())]))?;
    let Some(body) = bytes.strip_prefix(HEADS[which]) else {
        return Some(None);
    };
    let end = body
        .iter()
        .position(|b| !(b.is_ascii_hexdigit() || *b == b'/'))
        .unwrap_or(body.len());
    let (value, terminator) = body.split_at(end);
    match terminator {
        b"" | b"\x1b" if value.len() <= 14 => Some(None),
        b"\x07" | b"\x1b\\" => {
            // One to four hexadecimal digits for each of the three.
            let mut parts = std::str::from_utf8(value).ok()?.split('/').map(|part| {
                let scale = (1u32 << (4 * part.len().clamp(1, 4))) - 1;
                let part = u16::from_str_radix(part, 16).ok()?;
                Some((u32::from(part) * 0xffff / scale) as u16)
            });
            let rgb = [parts.next()??, parts.next()??, parts.next()??];
            parts.next().is_none().then_some(Some((which, rgb)))
        }
        _ => None,
    }
}

/// One of the detach keys: Ctrl+Space, its release, and Ctrl+Q.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Chord {
    Start,
    Release,
    End,
}
/// Which detach key `bytes` are, as a terminal encodes it: `Some(None)` while
/// they may still become one. The byte a key has always sent, the form of
/// the kitty keyboard protocol (`CSI key ; modifiers : event u`) and that of
/// xterm's modifyOtherKeys (`CSI 27 ; modifiers ; key ~`) are all read.
fn chord(bytes: &[u8]) -> Option<Option<Chord>> {
    match bytes {
        b"\0" => return Some(Some(Chord::Start)),
        b"\x11" => return Some(Some(Chord::End)),
        _ => {}
    }
    let Some(body) = bytes.strip_prefix(b"\x1b[") else {
        return b"\x1b[".starts_with(bytes).then_some(None);
    };
    let parameter = |b: &u8| b.is_ascii_digit() || matches!(b, b';' | b':');
    let (parameters, last) = match body.split_last() {
        Some((last, parameters)) if !parameter(last) => (parameters, Some(*last)),
        _ => (body, None),
    };
    if parameters.len() > 24 || !parameters.iter().all(parameter) {
        return None;
    }
    let Some(last) = last else {
        // Only what begins like one of the keys is held back.
        let first = parameters.split(|b| !b.is_ascii_digit()).next()?;
        let whole = first.len() < parameters.len();
        return [b"32".as_slice(), b"113", b"27"]
            .iter()
            .any(|key| {
                if whole {
                    *key == first
                } else {
                    key.starts_with(first)
                }
            })
            .then_some(None);
    };
    // Fields between semicolons, each a number and its sub-parameters; one
    // left empty has the value 1.
    let mut fields = parameters.split(|b| *b == b';').map(|field| {
        let mut numbers = field.split(|b| *b == b':').map(|number| {
            std::str::from_utf8(number)
                .ok()
                .and_then(|number| number.parse::<u32>().ok())
                .unwrap_or(1)
        });
        (numbers.next().unwrap_or(1), numbers.next().unwrap_or(1))
    });
    let (key, modifiers, event) = match last {
        b'u' => {
            let (key, _) = fields.next()?;
            let (modifiers, event) = fields.next().unwrap_or((1, 1));
            (key, modifiers, event)
        }
        b'~' if fields.next()?.0 == 27 => {
            let (modifiers, _) = fields.next()?;
            (fields.next()?.0, modifiers, 1)
        }
        _ => return None,
    };
    // Caps Lock and Num Lock are modifiers too, and say nothing of the key.
    let held = modifiers.wrapping_sub(1) & !(64 | 128);
    let control = held == 4;
    match (key, event) {
        (32, 1) if control => Some(Some(Chord::Start)),
        (32, 3) if control || held == 0 => Some(Some(Chord::Release)),
        (113, 1) if control => Some(Some(Chord::End)),
        _ => None,
    }
}

/// Takes the detach keys, and the terminal's colour reports, out of the input.
#[derive(Default)]
struct Detach {
    pending: Vec<u8>,
    paste: bool,
    prefix: Vec<u8>,
    deadline: Option<Instant>,
    /// How many colour reports the terminal has yet to send.
    reports: u8,
    /// The foreground and background it reported, and whether one is new.
    colors: [Option<Rgb>; 2],
    reported: bool,
}
impl Detach {
    fn push(&mut self, input: &[u8], out: &mut Vec<u8>) -> bool {
        for &byte in input {
            self.pending.push(byte);
            self.deadline = Some(Instant::now() + Duration::from_millis(50));
            loop {
                let paste_marker = if self.paste {
                    b"\x1b[201~"
                } else {
                    b"\x1b[200~"
                };
                if self.pending == paste_marker {
                    out.append(&mut self.prefix);
                    out.append(&mut self.pending);
                    self.paste = !self.paste;
                    self.prefix.clear();
                    break;
                }
                if !self.paste && self.reports > 0 {
                    match color_report(&self.pending) {
                        Some(Some((which, rgb))) => {
                            self.colors[which] = Some(rgb);
                            self.reported = true;
                            self.reports -= 1;
                            self.pending.clear();
                            break;
                        }
                        Some(None) => break,
                        None => {}
                    }
                }
                let chord = if self.paste {
                    None
                } else {
                    chord(&self.pending)
                };
                match chord {
                    Some(Some(Chord::Release)) if !self.prefix.is_empty() => {
                        self.prefix.append(&mut self.pending);
                        self.deadline = Some(Instant::now() + Duration::from_secs(1));
                        break;
                    }
                    Some(Some(Chord::End)) if !self.prefix.is_empty() => return true,
                    Some(Some(Chord::Start)) => {
                        if !self.prefix.is_empty() {
                            out.append(&mut self.prefix);
                        }
                        self.prefix = std::mem::take(&mut self.pending);
                        self.deadline = Some(Instant::now() + Duration::from_secs(1));
                        break;
                    }
                    _ => {}
                }
                let possible = paste_marker.starts_with(&self.pending) || chord == Some(None);
                if possible || self.pending.is_empty() {
                    break;
                }
                if !self.prefix.is_empty() {
                    out.append(&mut self.prefix);
                    self.prefix.clear();
                }
                out.push(self.pending.remove(0));
            }
        }
        if self.pending.is_empty() && self.prefix.is_empty() {
            self.deadline = None;
        }
        false
    }
    fn expire(&mut self, out: &mut Vec<u8>) {
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            if !self.prefix.is_empty() {
                out.append(&mut self.prefix);
                self.prefix.clear();
            }
            out.append(&mut self.pending);
            self.deadline = None;
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn detach_handles_fragmented_kitty_keys_but_not_pasted_keys() {
        for keys in [
            b"\0\x11".as_slice(),
            b"\x1b[32;5u\x1b[113;5u",
            b"\x1b[32;5u\x1b[32;5:3u\x1b[113;5u",
            // Num Lock, then Caps Lock, is on.
            b"\x1b[32;133u\x1b[32;129:3u\x1b[113;133u",
            b"\x1b[32;69:1u\x1b[113:81;69:1u",
            // xterm's modifyOtherKeys.
            b"\x1b[27;5;32~\x1b[27;5;113~",
        ] {
            let mut d = Detach::default();
            let mut out = Vec::new();
            for &b in &keys[..keys.len() - 1] {
                assert!(!d.push(&[b], &mut out));
            }
            assert!(d.push(&keys[keys.len() - 1..], &mut out));
            assert!(out.is_empty());
        }
        let mut d = Detach::default();
        let mut out = Vec::new();
        let paste = b"\x1b[200~\0\x11\x1b[201~";
        assert!(!d.push(paste, &mut out));
        assert_eq!(out, paste);
        let mut d = Detach::default();
        let mut out = Vec::new();
        let keys = b"\x1b[32;5uX";
        assert!(!d.push(keys, &mut out));
        assert_eq!(out, keys);
        // Other keys, and the second key without the first, are input.
        for keys in [
            b"\x1b[32;6u\x1b[113;5u".as_slice(),
            b"\x1b[113;5u",
            b"\x1b[32;5:3u",
            b"\x1b[27;5;65~\x1b[27;5;113~",
            b"\x1b[32;5u\x1b[113;5:3u",
            b"\x1b[3~\x1b[1;5A\x1b[27u\x11",
        ] {
            let mut d = Detach::default();
            let mut out = Vec::new();
            for &b in keys {
                assert!(!d.push(&[b], &mut out), "{keys:?}");
            }
            d.deadline = Some(Instant::now());
            d.expire(&mut out);
            assert_eq!(out, keys);
        }
    }
    #[test]
    fn colour_reports_are_taken_out_of_the_input_and_nothing_else_is() {
        let mut d = Detach {
            reports: 2,
            ..Detach::default()
        };
        let mut out = Vec::new();
        // The reports arrive in pieces, around and between typed keys.
        for piece in [
            b"a\x1b]10;rgb:ffff/8080".as_slice(),
            b"/0000\x1b",
            b"\\b\x1b]11;rgb:1e/2e/",
            b"ff\x07c",
        ] {
            assert!(!d.push(piece, &mut out));
        }
        assert_eq!(out, b"abc");
        assert_eq!(
            d.colors,
            [Some([0xffff, 0x8080, 0]), Some([0x1e1e, 0x2e2e, 0xffff])]
        );
        assert!(d.reported && d.reports == 0 && d.deadline.is_none());
        // Both have come: the same bytes are now input like any other.
        let report = b"\x1b]11;rgb:0000/0000/0000\x07";
        d.push(report, &mut out);
        assert_eq!(out[3..], report[..]);

        // A paste is never read as a report, nor is what only begins like one.
        for input in [
            b"\x1b[200~\x1b]10;rgb:1/2/3\x07\x1b[201~".as_slice(),
            b"\x1b]10;rgb:1/2\x07",
            b"\x1b]10;rgb:1/2/3/4\x07",
            b"\x1b]10;rgb:12345/2/3\x07",
            b"\x1b]12;rgb:1/2/3\x07",
            b"\x1b]x",
        ] {
            let mut d = Detach {
                reports: 2,
                ..Detach::default()
            };
            let mut out = Vec::new();
            assert!(!d.push(input, &mut out));
            assert_eq!(out, input);
            assert!(!d.reported);
        }
        // An unfinished report is input once the wait for the rest is over.
        let mut d = Detach {
            reports: 2,
            ..Detach::default()
        };
        let mut out = Vec::new();
        d.push(b"\x1b]10;rgb:12", &mut out);
        assert!(out.is_empty());
        d.deadline = Some(Instant::now());
        d.expire(&mut out);
        assert_eq!(out, b"\x1b]10;rgb:12");
    }
}
