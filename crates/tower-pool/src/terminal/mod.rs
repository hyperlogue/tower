mod lexer;
mod program;
mod screen;
use lexer::{Lexer, Token};
use screen::{Clusters, Color, Screen, Style};
use std::{collections::VecDeque, fmt::Write};
use tower_pool_proto::{Program, Rgb, Scrollback, Size};

/// The private modes the terminal tracks, one bit each in this order.
const MODES: [u16; 15] = [
    1, 6, 7, 25, 1000, 1002, 1003, 1004, 1005, 1006, 1007, 1015, 1016, 2004, 2026,
];
const ORIGIN: u16 = 1 << 1;
const AUTOWRAP: u16 = 1 << 2;
const CURSOR: u16 = 1 << 3;
/// The DEC line-drawing characters, which replace `_` to `~`.
const LINE_DRAWING: &str = " ◆▒␉␌␍␊°±␤␋┘┐┌└┼⎺⎻─⎼⎽├┤┴┬│≤≥π≠£·";
/// The tab stops a terminal starts with: every eighth column.
fn tab_stops(columns: std::ops::Range<usize>) -> impl Iterator<Item = bool> {
    columns.map(|col| col % 8 == 0)
}
/// The column `n` tab stops from `col`, or the edge of the screen.
fn tab(stops: &[bool], mut col: usize, n: usize, forward: bool) -> usize {
    for _ in 0..n.min(stops.len()) {
        col = if forward {
            (col + 1..stops.len())
                .find(|col| stops[*col])
                .unwrap_or(stops.len() - 1)
        } else {
            (0..col).rev().find(|col| stops[*col]).unwrap_or(0)
        };
    }
    col
}
fn mode_bit(n: u16) -> Option<u16> {
    MODES.iter().position(|m| *m == n).map(|i| 1 << i)
}
/// Decimal numbers with `separator` between them; an empty one is zero.
fn numbers(raw: &[u8], separator: u8) -> Option<([u16; 32], usize)> {
    let mut values = [0u16; 32];
    let mut count = 0;
    for &b in raw {
        match b {
            b'0'..=b'9' => {
                values[count] = values[count]
                    .checked_mul(10)?
                    .checked_add(u16::from(b - b'0'))?;
            }
            b if b == separator && count + 1 < values.len() => count += 1,
            _ => return None,
        }
    }
    Some((values, count + 1))
}
#[derive(Default)]
struct Keyboard {
    flags: u16,
    saved: VecDeque<u16>,
}
impl Keyboard {
    fn apply(&mut self, kind: u8, p: &[u16]) {
        let n = p.first().copied().unwrap_or(0);
        let flags = n & 31;
        match kind {
            b'>' => {
                if self.saved.len() == 32 {
                    self.saved.pop_front();
                }
                self.saved.push_back(self.flags);
                self.flags = flags;
            }
            b'<' => {
                for _ in 0..n.clamp(1, 33) {
                    self.flags = self.saved.pop_back().unwrap_or(0);
                }
            }
            b'=' => match p.get(1).copied().unwrap_or(1).max(1) {
                1 => self.flags = flags,
                2 => self.flags |= flags,
                3 => self.flags &= !flags,
                _ => {}
            },
            _ => {}
        }
    }
    fn restore(&self, out: &mut String) {
        out.push_str("\x1b[<65535u");
        if let Some(first) = self.saved.front() {
            let _ = write!(out, "\x1b[={first}u");
            for flags in self
                .saved
                .iter()
                .skip(1)
                .chain(std::iter::once(&self.flags))
            {
                let _ = write!(out, "\x1b[>{flags}u");
            }
        } else {
            let _ = write!(out, "\x1b[={}u", self.flags);
        }
    }
}
/// What becomes of a control sequence a program wrote.
enum Effect {
    /// Attached clients receive it as written.
    Forward,
    /// The session answers it, and clients do not receive it.
    Reply(Vec<u8>),
    /// Clients receive these bytes in its place.
    Replace(Vec<u8>),
}
pub(crate) struct Output {
    pub bytes: Vec<u8>,
    pub replies: Vec<u8>,
}
pub(crate) struct Terminal {
    lexer: Lexer,
    screens: [Screen; 2],
    active: usize,
    keys: [Keyboard; 2],
    modes: u16,
    style: Style,
    keypad: bool,
    insert: bool,
    modify: u16,
    cursor_style: u16,
    clusters: Clusters,
    /// Whether G0 and G1 hold the line-drawing characters, and which of the
    /// two is in use.
    line_drawing: [bool; 2],
    shift: usize,
    /// Whether each column is a tab stop, and whether a program set any.
    tabs: Vec<bool>,
    tabs_set: bool,
    scrollback: Scrollback,
    programs: program::Programs,
    /// The last character printed, which a repeat request prints again.
    printed: Option<char>,
    /// The default foreground and background reported to programs.
    colors: [Rgb; 2],
    pub limited: bool,
}
impl Terminal {
    pub(crate) fn new(size: Size, scrollback: Scrollback) -> Self {
        let (rows, cols) = (size.rows as usize, size.cols as usize);
        Self {
            lexer: Lexer::default(),
            screens: [
                Screen::new(
                    rows,
                    cols,
                    scrollback.lines as usize,
                    usize::try_from(scrollback.bytes).unwrap_or(usize::MAX),
                ),
                Screen::new(rows, cols, 0, 0),
            ],
            active: 0,
            keys: Default::default(),
            modes: AUTOWRAP | CURSOR,
            style: Style::default(),
            keypad: false,
            insert: false,
            modify: 0,
            cursor_style: 0,
            clusters: Clusters::default(),
            line_drawing: [false; 2],
            shift: 0,
            tabs: tab_stops(0..cols).collect(),
            tabs_set: false,
            scrollback,
            programs: program::Programs::default(),
            printed: None,
            // A dark terminal, until a client tells what its own shows.
            colors: [[0xdddd; 3], [0x1111; 3]],
            limited: false,
        }
    }
    pub(crate) fn set_colors(&mut self, colors: [Option<Rgb>; 2]) {
        for (known, reported) in self.colors.iter_mut().zip(colors) {
            *known = reported.unwrap_or(*known);
        }
    }
    pub(crate) fn size(&self) -> Size {
        Size {
            rows: self.screens[0].rows as u16,
            cols: self.screens[0].cols as u16,
        }
    }
    pub(crate) fn resize(&mut self, size: Size) {
        // Only the main screen rewraps its lines.
        for (screen, reflow) in self.screens.iter_mut().zip([true, false]) {
            screen.resize(size.rows as usize, size.cols as usize, reflow);
        }
        // New columns have the stops a terminal starts with.
        self.tabs
            .extend(tab_stops(self.tabs.len()..size.cols as usize));
        self.tabs.truncate(size.cols as usize);
    }
    /// What the program last reported about itself (OSC 7501).
    pub(crate) fn program(&self) -> Option<&Program> {
        self.programs.summary()
    }
    /// The program exited: its unfinished work is over.
    pub(crate) fn finish(&mut self) {
        self.programs.finish();
    }
    /// The lines of scrollback held, and the bytes of cell storage of both
    /// screens with it.
    pub(crate) fn usage(&self) -> (usize, usize) {
        (
            self.screens[0].history(),
            self.screens.iter().map(Screen::bytes).sum(),
        )
    }
    /// Scrollback was dropped to stay within the limits.
    pub(crate) fn truncated(&self) -> bool {
        self.screens[0].truncated
    }
    pub(crate) fn mode(&self, n: u16) -> bool {
        mode_bit(n).is_some_and(|bit| self.modes & bit != 0)
    }
    fn set_mode(&mut self, n: u16, on: bool) {
        if let Some(bit) = mode_bit(n) {
            self.modes = if on {
                self.modes | bit
            } else {
                self.modes & !bit
            }
        }
    }
    /// Updates the screen from program output. `bytes` is what attached
    /// clients receive: the same output without the queries answered here in
    /// `replies`, clipboard reads, and bytes no terminal would print.
    pub(crate) fn process(&mut self, bytes: &[u8]) -> Output {
        let mut output = Output {
            bytes: Vec::with_capacity(bytes.len()),
            replies: Vec::new(),
        };
        // A full reset replaces the terminal but not the position in its input.
        let mut lexer = std::mem::take(&mut self.lexer);
        lexer.push(bytes, &mut |token| match token {
            Token::Text(text) => {
                output.bytes.extend_from_slice(text);
                self.print(text);
            }
            Token::Control(seq) => match self.control(seq) {
                Effect::Forward => output.bytes.extend_from_slice(seq),
                Effect::Reply(reply) => output.replies.extend(reply),
                Effect::Replace(bytes) => output.bytes.extend(bytes),
            },
            Token::String(seq) => match self.string(seq) {
                Some(reply) => output.replies.extend(reply),
                None => output.bytes.extend_from_slice(seq),
            },
            Token::Opaque(seq) => {
                self.limited = true;
                output.bytes.extend_from_slice(seq);
            }
        });
        self.lexer = lexer;
        output
    }
    fn print(&mut self, text: &[u8]) {
        if self.line_drawing[self.shift] && text.iter().any(|b| (b'_'..=b'~').contains(b)) {
            let drawn: String = String::from_utf8_lossy(text)
                .chars()
                .map(|ch| {
                    let index = u32::from(ch).checked_sub(u32::from('_'));
                    index
                        .and_then(|n| LINE_DRAWING.chars().nth(n as usize))
                        .unwrap_or(ch)
                })
                .collect();
            return self.print(drawn.as_bytes());
        }
        let wrap = self.modes & AUTOWRAP != 0;
        let screen = &mut self.screens[self.active];
        if let Some(last) = String::from_utf8_lossy(&text[text.len().saturating_sub(4)..])
            .chars()
            .next_back()
        {
            self.printed = Some(last);
        }
        // Text is whole characters, except that an ESC may have consumed
        // the first byte of one; what is left of it is not printable.
        for chunk in text.utf8_chunks() {
            let mut text = chunk.valid();
            while let Some(ch) = text.chars().next() {
                if ch.is_ascii() && !self.insert && !screen.after_cluster() {
                    let ascii = text
                        .bytes()
                        .position(|b| !b.is_ascii())
                        .unwrap_or(text.len());
                    screen.write_ascii(&text.as_bytes()[..ascii], self.style, wrap);
                    text = &text[ascii..];
                } else {
                    screen.put(ch, self.style, wrap, self.insert, &mut self.clusters);
                    text = &text[ch.len_utf8()..];
                }
            }
            if !chunk.invalid().is_empty() {
                screen.put(
                    '\u{fffd}',
                    self.style,
                    wrap,
                    self.insert,
                    &mut self.clusters,
                );
            }
        }
        self.limited |= screen.limited;
    }
    fn control(&mut self, b: &[u8]) -> Effect {
        if b.len() == 1 {
            let s = &mut self.screens[self.active];
            match b[0] {
                b'\r' => {
                    s.col = 0;
                    s.wrap = false;
                }
                b'\n' | 11 | 12 => s.newline(self.style),
                8 => {
                    s.col = s.col.saturating_sub(1);
                    s.wrap = false;
                }
                9 => {
                    s.col = tab(&self.tabs, s.col, 1, true);
                    s.wrap = false;
                }
                14 => self.shift = 1,
                15 => self.shift = 0,
                _ => {}
            }
            return Effect::Forward;
        }
        if b.starts_with(b"\x1b[") {
            return self.csi(b);
        }
        if b.len() == 2 {
            let s = &mut self.screens[self.active];
            match b[1] {
                b'7' => s.saved = (s.row, s.col, self.style),
                b'8' => {
                    s.row = s.saved.0.min(s.rows - 1);
                    s.col = s.saved.1.min(s.cols - 1);
                    self.style = s.saved.2;
                    s.wrap = false;
                }
                b'D' => s.newline(self.style),
                b'E' => {
                    s.col = 0;
                    s.newline(self.style);
                }
                b'H' => {
                    self.tabs[s.col] = true;
                    self.tabs_set = true;
                }
                b'M' => {
                    if s.row == s.top {
                        s.scroll_down(1, self.style);
                    } else {
                        s.row = s.row.saturating_sub(1);
                    }
                    s.wrap = false;
                }
                b'=' => self.keypad = true,
                b'>' => self.keypad = false,
                b'c' => {
                    let colors = self.colors;
                    *self = Self::new(self.size(), self.scrollback);
                    self.colors = colors;
                    // A client's terminal with more rows than the session
                    // would scroll at its own last row after the reset.
                    let rows = self.size().rows;
                    return Effect::Replace(format!("\x1bc\x1b[1;{rows}r").into_bytes());
                }
                _ => {}
            }
        } else if let [_, set @ (b'(' | b')'), characters] = *b {
            self.line_drawing[usize::from(set == b')')] = characters == b'0';
            self.limited |= !matches!(characters, b'0' | b'B');
        } else {
            self.limited = true;
        }
        Effect::Forward
    }
    fn csi(&mut self, b: &[u8]) -> Effect {
        let action = b[b.len() - 1];
        let body = &b[2..b.len() - 1];
        if action == b'q'
            && let Some(value) = body.strip_suffix(b" ")
        {
            // Without a number it is the terminal's own style, as zero is.
            let style = if value.is_empty() {
                Some(0)
            } else {
                std::str::from_utf8(value)
                    .ok()
                    .and_then(|text| text.parse::<u16>().ok())
            };
            match style {
                Some(style) if style <= 6 => self.cursor_style = style,
                _ => self.limited = true,
            }
            return Effect::Forward;
        }
        let prefix = body.first().copied().filter(|b| b"?<=>".contains(b));
        let raw = if prefix.is_some() { &body[1..] } else { body };
        if raw.ends_with(b"$") && action == b'p' {
            let Some(n) = std::str::from_utf8(&raw[..raw.len() - 1])
                .ok()
                .and_then(|n| n.parse::<u16>().ok())
            else {
                return Effect::Forward;
            };
            let private = prefix == Some(b'?');
            let set = match n {
                47 | 1047 | 1049 if private => Some(self.active == 1),
                4 if prefix.is_none() => Some(self.insert),
                _ if private && mode_bit(n).is_some() => Some(self.mode(n)),
                _ => None,
            };
            // Zero tells the program that the mode is not recognized, so it
            // does not rely on one that is not modelled here.
            let state = match set {
                Some(true) => 1,
                Some(false) => 2,
                None => 0,
            };
            let mark = if private { "?" } else { "" };
            return Effect::Reply(format!("\x1b[{mark}{n};{state}$y").into_bytes());
        }
        if action == b'm' && prefix.is_none() {
            self.sgr(raw);
            return Effect::Forward;
        }
        let Some((params, count)) = numbers(raw, b';') else {
            self.limited = true;
            return Effect::Forward;
        };
        let p = &params[..count];
        let n = p[0].max(1) as usize;
        if action == b'u' && prefix == Some(b'?') {
            return Effect::Reply(format!("\x1b[?{}u", self.keys[self.active].flags).into_bytes());
        }
        if action == b'c' {
            return Effect::Reply(if prefix == Some(b'>') {
                b"\x1b[>0;1;0c".to_vec()
            } else {
                b"\x1b[?62;22c".to_vec()
            });
        }
        if action == b'q' && prefix == Some(b'>') {
            return Effect::Reply(b"\x1bP>|tower\x1b\\".to_vec());
        }
        if action == b'n' {
            let s = &self.screens[self.active];
            // With origin mode the row counts from the top margin.
            let row = if self.modes & ORIGIN != 0 {
                s.row.saturating_sub(s.top)
            } else {
                s.row
            };
            return Effect::Reply(match p[0] {
                5 => b"\x1b[0n".to_vec(),
                6 => format!(
                    "\x1b[{}{};{}R",
                    if prefix == Some(b'?') { "?" } else { "" },
                    row + 1,
                    s.col + 1
                )
                .into_bytes(),
                _ => Vec::new(),
            });
        }
        if action == b't' {
            let s = &self.screens[self.active];
            return Effect::Reply(match p[0] {
                18 => format!("\x1b[8;{};{}t", s.rows, s.cols).into_bytes(),
                14 => b"\x1b[4;0;0t".to_vec(),
                _ => Vec::new(),
            });
        }
        if action == b'u' && prefix.is_some_and(|v| b"<=>".contains(&v)) {
            self.keys[self.active].apply(prefix.unwrap(), p);
            return Effect::Forward;
        }
        if action == b'm' {
            if prefix == Some(b'>') && p[0] == 4 {
                self.modify = p.get(1).copied().unwrap_or(0).min(2);
            }
            return Effect::Forward;
        }
        if matches!(action, b'h' | b'l') {
            for &mode in p {
                let set = action == b'h';
                if prefix == Some(b'?') {
                    match mode {
                        47 | 1047 | 1049 => {
                            if set && self.active == 0 {
                                if mode == 1049 {
                                    let s = &mut self.screens[0];
                                    s.saved = (s.row, s.col, self.style);
                                }
                                self.active = 1;
                                if mode != 47 {
                                    let size = self.size();
                                    self.screens[1] =
                                        Screen::new(size.rows as usize, size.cols as usize, 0, 0);
                                }
                            } else if !set && self.active == 1 {
                                self.active = 0;
                                if mode == 1049 {
                                    let s = &mut self.screens[0];
                                    s.row = s.saved.0.min(s.rows - 1);
                                    s.col = s.saved.1.min(s.cols - 1);
                                    self.style = s.saved.2;
                                }
                            }
                        }
                        1 | 6 | 7 | 25 | 1000 | 1002 | 1003 | 1004 | 1005 | 1006 | 1007 | 1015
                        | 1016 | 2004 | 2026 => {
                            if set && matches!(mode, 1000 | 1002 | 1003) {
                                for m in [1000, 1002, 1003] {
                                    self.set_mode(m, false);
                                }
                            }
                            self.set_mode(mode, set);
                            if mode == 6 {
                                let s = &mut self.screens[self.active];
                                s.row = if set { s.top } else { 0 };
                                s.col = 0;
                                s.wrap = false;
                            }
                        }
                        1048 => {
                            let s = &mut self.screens[self.active];
                            if set {
                                s.saved = (s.row, s.col, self.style);
                            } else {
                                s.row = s.saved.0.min(s.rows - 1);
                                s.col = s.saved.1.min(s.cols - 1);
                                self.style = s.saved.2;
                                s.wrap = false;
                            }
                        }
                        // A blinking cursor, and clusters measured as one
                        // character, which they are here: nothing to keep.
                        12 | 2027 => {}
                        _ => self.limited = true,
                    }
                } else if mode == 4 {
                    self.insert = set;
                } else {
                    self.limited = true;
                }
            }
            return Effect::Forward;
        }
        if prefix.is_some() {
            self.limited = true;
            return Effect::Forward;
        }
        if action == b'b' {
            if let Some(ch) = self.printed {
                let s = &self.screens[self.active];
                let text = String::from(ch).repeat(n.min(s.rows * s.cols));
                self.print(text.as_bytes());
            }
            return Effect::Forward;
        }
        let mut effect = Effect::Forward;
        let origin = self.modes & ORIGIN != 0;
        let s = &mut self.screens[self.active];
        // A relative move that starts inside the scroll region stops at its
        // margin, and one that starts outside at the edge of the screen.
        let up = s
            .row
            .saturating_sub(n)
            .max(if s.row >= s.top { s.top } else { 0 });
        let down = (s.row + n).min(if s.row <= s.bottom {
            s.bottom
        } else {
            s.rows - 1
        });
        match action {
            b'A' => s.row = up,
            b'B' => s.row = down,
            b'e' => s.row = (s.row + n).min(if origin { s.bottom } else { s.rows - 1 }),
            b'C' | b'a' => s.col = (s.col + n).min(s.cols - 1),
            b'D' => s.col = s.col.saturating_sub(n),
            b'E' => {
                s.row = down;
                s.col = 0;
            }
            b'F' => {
                s.row = up;
                s.col = 0;
            }
            b'G' | b'`' => s.col = (n - 1).min(s.cols - 1),
            b'I' => s.col = tab(&self.tabs, s.col, n, true),
            b'Z' => s.col = tab(&self.tabs, s.col, n, false),
            b'g' => {
                match p[0] {
                    0 => self.tabs[s.col] = false,
                    3 => self.tabs.fill(false),
                    _ => {}
                }
                self.tabs_set = true;
            }
            b'd' => {
                s.row = (n - 1 + if origin { s.top } else { 0 }).min(if origin {
                    s.bottom
                } else {
                    s.rows - 1
                });
            }
            b'H' | b'f' => {
                s.row = (n - 1 + if origin { s.top } else { 0 }).min(if origin {
                    s.bottom
                } else {
                    s.rows - 1
                });
                s.col = (p.get(1).copied().unwrap_or(1).max(1) as usize - 1).min(s.cols - 1);
            }
            b'J' => {
                s.erase_display(p[0], self.style);
                if p[0] == 3 {
                    self.screens[0].erase_history();
                }
            }
            b'K' => s.erase_line(p[0], self.style),
            b'@' | b'P' | b'X' => s.edit_chars(action, n, self.style),
            b'S' => s.scroll_up(n, self.style, true),
            b'T' => s.scroll_down(n, self.style),
            b'L' | b'M' => {
                if s.row >= s.top && s.row <= s.bottom {
                    let top = s.top;
                    s.top = s.row;
                    if action == b'L' {
                        s.scroll_down(n, self.style);
                    } else {
                        s.scroll_up(n, self.style, false);
                    }
                    s.top = top;
                }
            }
            b'r' => {
                // As in terminals, a bottom margin that is not given or is
                // beyond the screen is the last row.
                let top = n - 1;
                let bottom = p
                    .get(1)
                    .filter(|v| **v > 0)
                    .map_or(s.rows, |v| s.rows.min(*v as usize))
                    - 1;
                if top >= bottom {
                    // Without effect here, so no client may apply it: one
                    // with more rows than the session could.
                    return Effect::Reply(Vec::new());
                }
                s.top = top;
                s.bottom = bottom;
                s.row = if origin { top } else { 0 };
                s.col = 0;
                // The session's last row, not that of a client's terminal.
                effect = Effect::Replace(format!("\x1b[{};{}r", top + 1, bottom + 1).into_bytes());
            }
            b's' => s.saved = (s.row, s.col, self.style),
            b'u' => {
                s.row = s.saved.0.min(s.rows - 1);
                s.col = s.saved.1.min(s.cols - 1);
                self.style = s.saved.2;
            }
            b'q' => {}
            _ => self.limited = true,
        }
        self.screens[self.active].wrap = false;
        effect
    }
    /// Applies graphic renditions. Colons separate the sub-parameters of one
    /// attribute; a colour is also given as parameters of its own.
    fn sgr(&mut self, raw: &[u8]) {
        let mut attributes = raw.split(|b| *b == b';');
        while let Some(attribute) = attributes.next() {
            let Some((sub, count)) = numbers(attribute, b':') else {
                self.limited = true;
                continue;
            };
            let n = sub[0];
            match n {
                0 => self.style = Style::default(),
                1 => self.style.bits |= 1,
                2 => self.style.bits |= 2,
                3 => self.style.bits |= 4,
                // Every kind of underline is kept as a plain one.
                4 if count > 1 && sub[1] == 0 => self.style.bits &= !8,
                4 | 21 => self.style.bits |= 8,
                5 => self.style.bits |= 16,
                7 => self.style.bits |= 32,
                8 => self.style.bits |= 64,
                9 => self.style.bits |= 128,
                22 => self.style.bits &= !3,
                23 => self.style.bits &= !4,
                24 => self.style.bits &= !8,
                25 => self.style.bits &= !16,
                27 => self.style.bits &= !32,
                28 => self.style.bits &= !64,
                29 => self.style.bits &= !128,
                30..=37 => self.style.fg = Color::Index((n - 30) as u8),
                40..=47 => self.style.bg = Color::Index((n - 40) as u8),
                90..=97 => self.style.fg = Color::Index((n - 90 + 8) as u8),
                100..=107 => self.style.bg = Color::Index((n - 100 + 8) as u8),
                39 => self.style.fg = Color::Default,
                49 => self.style.bg = Color::Default,
                38 | 48 | 58 => {
                    let mut own = [0; 4];
                    let spec = if count > 1 {
                        &sub[1..count]
                    } else {
                        let mut next = || {
                            let (value, count) = numbers(attributes.next()?, b':')?;
                            (count == 1).then_some(value[0])
                        };
                        own[0] = next().unwrap_or(0);
                        let len = match own[0] {
                            5 => 2,
                            2 => 4,
                            _ => 1,
                        };
                        for value in &mut own[1..len] {
                            *value = next().unwrap_or(u16::MAX);
                        }
                        &own[..len]
                    };
                    // With colons a colour space may precede the components.
                    let color = match *spec {
                        [5, n] if n < 256 => Some(Color::Index(n as u8)),
                        [2, r, g, b] | [2, _, r, g, b, ..] if r < 256 && g < 256 && b < 256 => {
                            Some(Color::Rgb(r as u8, g as u8, b as u8))
                        }
                        _ => None,
                    };
                    match (n, color) {
                        (38, Some(color)) => self.style.fg = color,
                        (48, Some(color)) => self.style.bg = color,
                        // The colour of an underline is not kept.
                        (58, Some(_)) => {}
                        _ => self.limited = true,
                    }
                }
                // Nor is its default colour, or an overline.
                53 | 55 | 59 => {}
                _ => self.limited = true,
            }
        }
    }
    fn string(&mut self, b: &[u8]) -> Option<Vec<u8>> {
        if b.starts_with(b"\x1b]") {
            let end = if b.ends_with(b"\x1b\\") {
                b.len() - 2
            } else {
                b.len() - 1
            };
            let body = &b[2..end];
            for (number, [r, g, b]) in [10, 11].into_iter().zip(self.colors) {
                if body == format!("{number};?").as_bytes() {
                    let answer = format!("\x1b]{number};rgb:{r:04x}/{g:04x}/{b:04x}\x1b\\");
                    return Some(answer.into_bytes());
                }
            }
            if let Some(report) = body.strip_prefix(b"7501;") {
                // Reports still reach attached terminals, which may show
                // them; only the feature query is answered here.
                if let program::Report::Query = self.programs.report(report) {
                    return Some(b"\x1b]7501;?\x1b\\".to_vec());
                }
            } else if body.starts_with(b"133;A") {
                // A new shell prompt: the previous command is over.
                self.programs.finish();
            }
        } else {
            self.limited = true;
        }
        None
    }
    pub(crate) fn snapshot(&self) -> Vec<u8> {
        let mut out = String::new();
        for line in self.screens[0].scrollback() {
            screen::paint_line(line, &self.clusters, &mut out);
            out.push_str("\x1b[0m\r\n");
        }
        let rows = self.screens[self.active].rows;
        for (n, line) in self.screens[self.active].visible().enumerate() {
            screen::paint_line(line, &self.clusters, &mut out);
            if n + 1 < rows {
                out.push_str("\x1b[0m\r\n");
            }
        }
        out.push_str("\x1b[0m");
        out.into_bytes()
    }
    /// The snapshot, without its oldest lines when it is longer than `limit`
    /// bytes, and whether any were left out.
    pub(crate) fn snapshot_within(&self, limit: usize) -> (Vec<u8>, bool) {
        let mut out = self.snapshot();
        if out.len() <= limit {
            return (out, false);
        }
        // Whole lines are left out: each line sets its own style.
        let from = out.len() - limit;
        let start = out[from..]
            .windows(2)
            .position(|pair| pair == b"\r\n")
            .map_or(out.len(), |at| from + at + 2);
        out.drain(..start);
        (out, true)
    }
    #[cfg(test)]
    pub(crate) fn restore(&self) -> Vec<u8> {
        self.restore_for(self.size().rows)
    }
    /// What brings a terminal of `rows` rows, which is the session's number
    /// or more, to the state of this one.
    pub(crate) fn restore_for(&self, rows: u16) -> Vec<u8> {
        let mut out = String::from(
            "\x18\x1b(B\x1b)B\x0f\x1b[?2026l\x1b[?1049h\x1b[<65535u\x1b[=0u\x1b[?1049l\x1b[<65535u\x1b[=0u\x1b[?6l\x1b[?7l\x1b[4l\x1b[0m\x1b[r\x1b[H\x1b[2J\x1b[3J",
        );
        // History is regenerated from cells, never from retained terminal commands.
        for line in self.screens[0].scrollback() {
            screen::paint_line(line, &self.clusters, &mut out);
            out.push_str("\x1b[0m\r\n");
        }
        for (row, line) in self.screens[0].visible().enumerate() {
            screen::paint_line(line, &self.clusters, &mut out);
            if row + 1 < self.screens[0].rows {
                out.push_str("\x1b[0m\r\n");
            }
        }
        // The lines so far end at the terminal's last row. The session's
        // screen belongs at its top, with the history above it.
        for _ in self.screens[0].rows..rows as usize {
            out.push_str("\r\n");
        }
        self.restore_cursor(0, &mut out);
        self.keys[0].restore(&mut out);
        out.push_str("\x1b[?47h");
        self.screens[1].paint(&self.clusters, &mut out);
        self.restore_cursor(1, &mut out);
        self.keys[1].restore(&mut out);
        if self.active == 0 {
            out.push_str("\x1b[?47l");
        }
        let s = &self.screens[self.active];
        let _ = write!(out, "\x1b[{};{}r", s.top + 1, s.bottom + 1);
        for mode in [
            1, 6, 7, 25, 1000, 1002, 1003, 1004, 1005, 1006, 1007, 1015, 1016, 2004,
        ] {
            let _ = write!(
                out,
                "\x1b[?{mode}{}",
                if self.mode(mode) { 'h' } else { 'l' }
            );
        }
        let _ = write!(
            out,
            "\x1b[>4;{}m\x1b{}\x1b[4{}",
            self.modify,
            if self.keypad { '=' } else { '>' },
            if self.insert { 'h' } else { 'l' }
        );
        // The tab stops of a client's terminal are left alone unless a
        // program has set its own.
        if self.tabs_set {
            out.push_str("\x1b[3g");
            for (col, _) in self.tabs.iter().enumerate().filter(|(_, stop)| **stop) {
                let _ = write!(out, "\x1b[{}G\x1bH", col + 1);
            }
        }
        self.style.ansi(&mut out);
        let _ = write!(out, "\x1b[{} q", self.cursor_style);
        let row = if self.modes & ORIGIN != 0 {
            s.row.saturating_sub(s.top)
        } else {
            s.row
        };
        let _ = write!(out, "\x1b[{};{}H", row + 1, s.col + 1);
        if s.wrap {
            let mut col = s.col;
            if s.line(s.row)[col].width() == 0 && col > 0 {
                col -= 1;
            }
            let _ = write!(out, "\x1b[{};{}H", row + 1, col + 1);
            let cell = s.line(s.row)[col];
            cell.style().ansi(&mut out);
            screen::paint_cell(cell, &self.clusters, &mut out);
            self.style.ansi(&mut out);
        }
        // The screen is painted; what follows is the program's own output.
        for (select, drawing) in ["\x1b(0", "\x1b)0"].into_iter().zip(self.line_drawing) {
            if drawing {
                out.push_str(select);
            }
        }
        if self.shift == 1 {
            out.push('\x0e');
        }
        out.push_str(std::str::from_utf8(self.lexer.continuation()).unwrap());
        out.into_bytes()
    }
    fn restore_cursor(&self, index: usize, out: &mut String) {
        let s = &self.screens[index];
        let _ = write!(
            out,
            "\x1b[{};{}r\x1b[{};{}H",
            s.top + 1,
            s.bottom + 1,
            s.saved.0 + 1,
            s.saved.1 + 1
        );
        s.saved.2.ansi(out);
        out.push_str("\x1b7");
        s.cursor(out);
    }
}

#[cfg(test)]
mod tests;
