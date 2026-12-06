use std::time::{Duration, Instant};
const MAX_PENDING: usize = 1024 * 1024;
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Unit {
    pub bytes: Vec<u8>,
    pub paste: bool,
}
impl Unit {
    fn key(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            paste: false,
        }
    }
    /// Whether a person typed or pasted this. A terminal also sends what
    /// nobody typed: focus changes, mouse events and answers to queries.
    pub(crate) fn typed(&self) -> bool {
        self.paste
            || !matches!(
                self.bytes.as_slice(),
                // Focus gained and lost, and a mouse event in the old form.
                b"\x1b[I" | b"\x1b[O" | b"\x1b[M"
                    // Mouse events, and replies marked as private.
                    | [27, b'[', b'<' | b'?' | b'>', ..]
                    // Replies that are strings.
                    | [27, b']' | b'P' | b'_' | b'^' | b'X', ..]
            )
    }
}
#[derive(Default)]
pub(crate) struct Input {
    pending: Vec<u8>,
    paste: bool,
    paste_end: usize,
    deadline: Option<Instant>,
}
impl Input {
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
    pub(crate) fn push(&mut self, bytes: &[u8], now: Instant) -> Result<Vec<Unit>, ()> {
        let mut out = Vec::new();
        let mut plain = Vec::new();
        for &b in bytes {
            if !self.paste && self.pending.is_empty() && b != 27 && b < 128 {
                if b == 0x16 {
                    if !plain.is_empty() {
                        out.push(Unit::key(std::mem::take(&mut plain)));
                    }
                    out.push(Unit::key(vec![b]));
                } else {
                    plain.push(b);
                }
                continue;
            }
            if !plain.is_empty() {
                out.push(Unit::key(std::mem::take(&mut plain)));
            }
            self.pending.push(b);
            self.deadline = Some(now + Duration::from_millis(50));
            if self.pending.len() > MAX_PENDING {
                return Err(());
            }
            let done = if self.paste {
                let end = b"\x1b[201~";
                self.paste_end = if b == end[self.paste_end] {
                    self.paste_end + 1
                } else {
                    usize::from(b == 27)
                };
                self.paste_end == end.len()
            } else {
                let p = &self.pending;
                match p.as_slice() {
                    [27] => false,
                    [27, b'[', ..] => p.len() > 2 && (0x40..=0x7e).contains(&b),
                    [27, b'O', ..] => p.len() > 2,
                    [27, b']', ..] => p.len() > 2 && (b == 7 || p.ends_with(b"\x1b\\")),
                    [27, b'P' | b'_' | b'^' | b'X', ..] => p.len() > 2 && p.ends_with(b"\x1b\\"),
                    [27, first, ..] => p.len() > utf8_len(*first),
                    [first, ..] => p.len() >= utf8_len(*first),
                    [] => false,
                }
            };
            if done {
                if !self.paste && self.pending == b"\x1b[200~" {
                    self.paste = true;
                    self.paste_end = 0;
                } else {
                    out.push(Unit {
                        bytes: std::mem::take(&mut self.pending),
                        paste: self.paste,
                    });
                    self.paste = false;
                    self.deadline = None;
                }
            }
        }
        if !plain.is_empty() {
            out.push(Unit::key(plain));
        }
        Ok(out)
    }
    pub(crate) fn expire(&mut self, now: Instant) -> Option<Unit> {
        if self.deadline.is_some_and(|d| now >= d) {
            self.deadline = None;
            Some(Unit {
                bytes: std::mem::take(&mut self.pending),
                paste: self.paste,
            })
        } else {
            None
        }
    }
}
fn utf8_len(b: u8) -> usize {
    match b {
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    impl PartialEq<Vec<u8>> for Unit {
        fn eq(&self, other: &Vec<u8>) -> bool {
            self.bytes == *other
        }
    }
    #[test]
    fn reports_from_a_terminal_are_not_typed() {
        let now = Instant::now();
        let typed = |bytes: &[u8]| {
            let units = Input::default().push(bytes, now).unwrap();
            assert_eq!(units.len(), 1, "{bytes:?}");
            units[0].typed()
        };
        for report in [
            b"\x1b[I".as_slice(),
            b"\x1b[O",
            b"\x1b[<35;10;4M",
            b"\x1b[<0;10;4m",
            b"\x1b[?62;22c",
            b"\x1b[>0;1;0c",
            b"\x1b[?2026;2$y",
            b"\x1b]11;rgb:1e1e/1e1e/2e2e\x1b\\",
            b"\x1bP1+r544e\x1b\\",
        ] {
            assert!(!typed(report), "{report:?}");
        }
        for key in [
            b"a".as_slice(),
            b"\r",
            b"\x1b[A",
            b"\x1b[32;5u",
            b"\x1bOP",
            "中".as_bytes(),
            b"\x1b[200~\x1b[I\x1b[201~",
        ] {
            assert!(typed(key), "{key:?}");
        }
    }
    #[test]
    fn timed_out_paste_remains_paste_through_a_split_end_marker() {
        let mut input = Input::default();
        let now = Instant::now();
        assert!(input.push(b"\x1b[200~draft", now).unwrap().is_empty());
        assert!(input.expire(now + Duration::from_millis(51)).unwrap().paste);
        assert!(input.push(b"\x16\x1b[20", now).unwrap().is_empty());
        assert!(input.expire(now + Duration::from_millis(51)).unwrap().paste);
        let units = input.push(b"1~\x16", now).unwrap();
        assert!(units[0].paste);
        assert_eq!(units[0].bytes, b"1~");
        assert!(!units[1].paste);
        assert_eq!(units[1].bytes, b"\x16");
    }
    #[test]
    fn frames_keys_strings_paste_and_utf8_without_interleaving() {
        let now = Instant::now();
        let mut a = Input::default();
        for bytes in [
            b"\x1bOA".as_slice(),
            b"\x1b]title\x07",
            b"\x1bPdata\x1b\\",
            b"\x1b]title\x1b\\",
        ] {
            for &byte in &bytes[..bytes.len() - 1] {
                assert!(a.push(&[byte], now).unwrap().is_empty());
            }
            assert_eq!(
                a.push(&bytes[bytes.len() - 1..], now).unwrap(),
                vec![bytes.to_vec()]
            );
        }
        assert!(a.push(b"\x1b[", now).unwrap().is_empty());
        assert_eq!(a.push(b"A", now).unwrap(), vec![b"\x1b[A".to_vec()]);
        assert!(a.push(b"\x1b[200~hello\x1b[", now).unwrap().is_empty());
        assert_eq!(
            a.push(b"201~", now).unwrap(),
            vec![b"\x1b[200~hello\x1b[201~".to_vec()]
        );
        assert!(a.push(&[0xe4, 0xb8], now).unwrap().is_empty());
        assert_eq!(
            a.push(&[0xad], now).unwrap(),
            vec!["中".as_bytes().to_vec()]
        );
        a.push(b"\x1bO", now).unwrap();
        assert_eq!(
            a.expire(now + Duration::from_millis(51))
                .map(|unit| unit.bytes),
            Some(b"\x1bO".to_vec())
        );
    }
}
