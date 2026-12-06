use super::*;
fn terminal() -> Terminal {
    Terminal::new(Size { rows: 4, cols: 12 }, Scrollback::default())
}
fn text(t: &Terminal) -> String {
    t.screens[t.active]
        .visible()
        .map(|line| {
            let mut out = String::new();
            for cell in line.iter().filter(|c| c.width() > 0) {
                screen::paint_cell(*cell, &t.clusters, &mut out);
            }
            out
        })
        .collect::<Vec<_>>()
        .join("\n")
}
#[test]
fn reattach_restores_both_keyboard_stacks_and_follows_later_pops() {
    let mut original = terminal();
    original.process(b"\x1b[>7u\x1b[>3u\x1b[?2004hPRIMARY\x1b[?1049h\x1b[>5u\x1b[>1uALT");
    let mut attached = terminal();
    attached.process(&original.restore());
    for (input, expected) in [
        (b"\x1b[<u".as_slice(), 5),
        (b"\x1b[?1049l", 3),
        (b"\x1b[<u", 7),
        (b"\x1b[<65535u", 0),
    ] {
        original.process(input);
        attached.process(input);
        assert_eq!(attached.keys[attached.active].flags, expected);
        assert_eq!(original.active, attached.active);
        assert_eq!(
            original.keys[original.active].flags,
            attached.keys[attached.active].flags
        );
        assert_eq!(
            original.keys[original.active].saved,
            attached.keys[attached.active].saved
        );
    }
    assert!(attached.mode(2004));
}
#[test]
fn snapshots_and_reattach_never_replay_side_effects_or_queries() {
    let mut t = terminal();
    t.process(b"hello\x1b]52;c;PRIVATE_CLIPBOARD\x07\x1b]0;PRIVATE_TITLE\x1b\\\x1b[?u\x1b[6n");
    for bytes in [t.snapshot(), t.restore()] {
        let s = String::from_utf8(bytes).unwrap();
        assert!(s.contains("hello"));
        assert!(!s.contains("PRIVATE"));
        assert!(!s.contains("\x1b[?u"));
        assert!(!s.contains("\x1b[6n"));
    }
    let out = t.process(b"\x1b[?u\x1b[6n\x1b]11;?\x07");
    assert!(out.bytes.is_empty());
    assert!(String::from_utf8(out.replies).unwrap().contains("rgb:"));
}
#[test]
fn arbitrary_read_splits_preserve_utf8_cells_modes_and_queries() {
    let bytes = "a中e\u{301}\x1b[31mred\x1b[>7u\x1b[?u\x1b]52;c;nope\x07\x1b[2;3H!".as_bytes();
    let mut expected = terminal();
    let baseline = expected.process(bytes);
    for cut in 0..=bytes.len() {
        let mut actual = terminal();
        let mut output = actual.process(&bytes[..cut]);
        let last = actual.process(&bytes[cut..]);
        output.bytes.extend(last.bytes);
        output.replies.extend(last.replies);
        assert_eq!(actual.snapshot(), expected.snapshot(), "cut {cut}");
        assert_eq!(actual.restore(), expected.restore(), "cut {cut}");
        assert_eq!(output.bytes, baseline.bytes);
        assert_eq!(output.replies, baseline.replies);
    }
}
#[test]
fn reattach_screen_and_future_text_agree_including_pending_wrap() {
    let mut a = terminal();
    a.process(b"123456789012");
    let mut b = terminal();
    b.process(&a.restore());
    a.process(b"next");
    b.process(b"next");
    assert_eq!(text(&a), text(&b));
    a.process(b"\x1b[2;2H\x1b[32mgreen\x1b[?1049hALT\x1b[3;3Hend");
    let mut b = terminal();
    b.process(&a.restore());
    assert_eq!(text(&a), text(&b));
    a.process(b"\x1b[?1049l");
    b.process(b"\x1b[?1049l");
    assert_eq!(text(&a), text(&b));
}
#[test]
fn history_is_bounded_and_survives_reconstruction() {
    let mut t = Terminal::new(Size { rows: 2, cols: 5 }, Scrollback::default());
    t.process(b"one\r\ntwo\r\nthree\r\nfour");
    assert_eq!(t.screens[0].history(), 2);
    let mut copy = Terminal::new(t.size(), Scrollback::default());
    copy.process(&t.restore());
    assert_eq!(text(&t), text(&copy));
    assert_eq!(t.screens[0].history(), copy.screens[0].history());
    assert!(!t.truncated());
    for _ in 0..Scrollback::default().lines + 100 {
        t.process(b"\r\nx");
    }
    assert!(t.truncated());
    assert_eq!(t.screens[0].history(), Scrollback::default().lines as usize);
}
#[test]
fn oversized_strings_are_bounded_and_do_not_enter_the_screen() {
    let mut t = terminal();
    t.process(b"\x1bPq");
    t.process(&vec![b'x'; 100_000]);
    let mut copy = terminal();
    copy.process(&t.restore());
    let end = b"tail\x1b\\OK";
    t.process(end);
    copy.process(end);
    assert_eq!(text(&t), text(&copy));
    assert!(!text(&t).contains('x'));
    assert!(!text(&t).contains("tail"));
    assert!(text(&t).contains("OK"));
}

#[test]
fn cursor_style_saved_positions_and_history_erase_follow_vt_semantics() {
    let mut t = terminal();
    t.process(
        b"first\r\nsecond\r\nthird\r\nfourth\r\nfifth\x1b[2;3H\x1b[31m\x1b7\x1b[1;8H\x1b[2 q",
    );
    assert!(t.screens[0].history() > 0);
    let screen = text(&t);
    t.process(b"\x1b[3J");
    assert_eq!(t.screens[0].history(), 0);
    assert_eq!(text(&t), screen);
    let mut copy = terminal();
    copy.process(&t.restore());
    t.process(b"\x1b8SAVED");
    copy.process(b"\x1b8SAVED");
    assert_eq!(text(&t), text(&copy));
    assert_eq!(copy.cursor_style, 2);
    assert!(!copy.limited);
}
#[test]
fn a_shorter_screen_keeps_the_cursor_line_and_scrolls_the_top_into_history() {
    let lines = |t: &Terminal| {
        text(t)
            .lines()
            .map(|line| line.trim_end().to_owned())
            .collect::<Vec<_>>()
    };
    let mut t = terminal();
    t.process(b"one\r\ntwo\r\nthree\r\nprompt");
    t.resize(Size { rows: 2, cols: 12 });
    assert_eq!(lines(&t), ["three", "prompt"]);
    assert_eq!(t.screens[0].history(), 2);
    assert_eq!((t.screens[0].row, t.screens[0].col), (1, 6));
    // Empty lines below the cursor go before any line above it does.
    let mut t = terminal();
    t.process(b"one\r\ntwo");
    t.resize(Size { rows: 2, cols: 12 });
    assert_eq!(lines(&t), ["one", "two"]);
    assert_eq!(t.screens[0].history(), 0);
    // The alternate screen has no history to scroll into.
    let mut t = terminal();
    t.process(b"\x1b[?1049hone\r\ntwo\r\nthree\r\nprompt");
    t.resize(Size { rows: 2, cols: 12 });
    assert_eq!(lines(&t), ["three", "prompt"]);
    assert_eq!(t.screens[1].history(), 0);
    assert!(t.screens.iter().all(Screen::whole));
}
#[test]
fn mode_and_cursor_reports_follow_the_modes_that_are_modelled() {
    let mut t = terminal();
    let reply =
        |t: &mut Terminal, query: &[u8]| String::from_utf8(t.process(query).replies).unwrap();
    assert_eq!(reply(&mut t, b"\x1b[?2004$p"), "\x1b[?2004;2$y");
    assert_eq!(reply(&mut t, b"\x1b[?2004h\x1b[?2004$p"), "\x1b[?2004;1$y");
    assert_eq!(reply(&mut t, b"\x1b[?1049$p"), "\x1b[?1049;2$y");
    assert_eq!(reply(&mut t, b"\x1b[?1049h\x1b[?1049$p"), "\x1b[?1049;1$y");
    assert_eq!(reply(&mut t, b"\x1b[4h\x1b[4$p\x1b[4l"), "\x1b[4;1$y");
    // A mode that is not modelled is reported as unknown, not as reset.
    assert_eq!(reply(&mut t, b"\x1b[?2048$p"), "\x1b[?2048;0$y");
    assert_eq!(reply(&mut t, b"\x1b[20$p"), "\x1b[20;0$y");
    // With origin mode the cursor report counts from the top margin.
    assert_eq!(reply(&mut t, b"\x1b[2;4r\x1b[3;5H\x1b[6n"), "\x1b[3;5R");
    assert_eq!(reply(&mut t, b"\x1b[?6h\x1b[2;5H\x1b[6n"), "\x1b[2;5R");
    assert_eq!(t.screens[1].row, 2);
    // The cursor is also saved and restored as a mode, and a blinking
    // cursor or cluster widths are nothing this terminal does not support.
    let mut t = terminal();
    t.process(b"\x1b[2;3H\x1b[31m\x1b[?1048h\x1b[H\x1b[0m\x1b[?12h\x1b[?2027h\x1b[?1048lx");
    assert_eq!((t.screens[0].row, t.screens[0].col), (1, 3));
    assert_eq!(t.style.fg, Color::Index(1));
    assert!(!t.limited);
}
#[test]
fn relative_moves_stop_at_the_margin_of_the_region_they_start_in() {
    let mut t = terminal();
    t.process(b"\x1b[2;3r\x1b[3;1H\x1b[9A");
    assert_eq!(t.screens[0].row, 1);
    t.process(b"\x1b[9B");
    assert_eq!(t.screens[0].row, 2);
    t.process(b"\x1b[9F");
    assert_eq!(t.screens[0].row, 1);
    // Outside the region only the screen's edge stops the cursor.
    t.process(b"\x1b[4;1H\x1b[9B");
    assert_eq!(t.screens[0].row, 3);
    t.process(b"\x1b[1;1H\x1b[9A");
    assert_eq!(t.screens[0].row, 0);
}
#[test]
fn repeats_and_tab_moves_are_modelled() {
    let mut t = terminal();
    t.process("a\x1b[3b\r\n\u{4e2d}\x1b[2b\r\n\x1b[5b".as_bytes());
    assert_eq!(text(&t).lines().next(), Some("aaaa        "));
    assert_eq!(
        text(&t).lines().nth(1),
        Some("\u{4e2d}\u{4e2d}\u{4e2d}      ")
    );
    // The character to repeat survives the controls between.
    assert_eq!(
        text(&t).lines().nth(2),
        Some("\u{4e2d}\u{4e2d}\u{4e2d}\u{4e2d}\u{4e2d}  ")
    );
    t.process(b"\r\x1b[I");
    assert_eq!(t.screens[0].col, 8);
    t.process(b"\x1b[9I");
    assert_eq!(t.screens[0].col, 11);
    t.process(b"\x1b[Z");
    assert_eq!(t.screens[0].col, 8);
    t.process(b"\x1b[C\x1b[Z");
    assert_eq!(t.screens[0].col, 8);
    t.process(b"\x1b[9Z");
    assert_eq!(t.screens[0].col, 0);
    assert!(!t.limited && t.screens[0].whole());
}
#[test]
fn painted_lines_end_at_their_last_visible_cell() {
    let mut t = terminal();
    t.process(b"a  b   \r\n\x1b[41m \x1b[0m\r\n\x1b[4m \x1b[0m  ");
    assert_eq!(
        String::from_utf8(t.snapshot()).unwrap(),
        "\x1b[0ma  b\x1b[0m\r\n\x1b[0;48;5;1m \x1b[0m\r\n\x1b[0;4m \x1b[0m\r\n\x1b[0m"
    );
    let mut copy = terminal();
    copy.process(&t.restore());
    assert_eq!(copy.snapshot(), t.snapshot());
}
#[test]
fn cancelled_csi_is_not_duplicated_on_the_live_stream() {
    let mut t = terminal();
    let bytes = b"\x1b[12;\x1b[31mred";
    assert_eq!(t.process(bytes).bytes, bytes);
    assert!(text(&t).contains("red"));
}

#[test]
fn clipboard_reads_are_blocked_but_writes_reach_the_client_stream() {
    let mut t = terminal();
    for byte in b"\x1b]52;c;?\x1b\\\x1b]5522;type=read;dGV4dA==\x1b\\" {
        assert!(t.process(&[*byte]).bytes.is_empty());
    }
    let write = [b"\x1b]52;c;".as_slice(), &vec![b'x'; 100_000], b"\x07"].concat();
    let mut out = Vec::new();
    for chunk in write.chunks(7) {
        out.extend(t.process(chunk).bytes);
    }
    assert_eq!(out, write);
    let out = t.process(b"SAFE");
    assert_eq!(out.bytes, b"SAFE");
    assert!(out.replies.is_empty());
}

#[test]
fn clipboard_sequence_variants_never_reach_the_client_stream() {
    let long_csi = [b"\x1b[".as_slice(), &[b'1'; 600], b"\x1b]52;c;?\x07"].concat();
    let long_osc = [b"\x1b]0;".as_slice(), &[b'x'; 600], b"\x1b]52;c;?\x07"].concat();
    let long_number = [b"\x1b]".as_slice(), &[b'0'; 600], b"52;c;?\x07"].concat();
    for seq in [
        b"\x1b]052;c;?\x07".as_slice(),
        b"\x1b]0000052;c;?\x1b\\",
        b"\x1b]5522;type=read\x1b\\",
        "\u{9d}52;c;?\x07".as_bytes(),
        "\x1b]0;x\u{9c}\u{9d}52;c;?\x07".as_bytes(),
        "\x1b[1\u{9d}52;c;?\x07".as_bytes(),
        b"\x9d52;c;?\x07",
        b"\x1b]0;x\x9c\x9d52;c;?\x07",
        b"\xe2\x9d52;c;?\x07",
        b"\x1bPtmux;\x1b\x1b]52;c;?\x07\x1b\\",
        b"\x1bP\x1b]52;c;?\x07\x1b\\",
        b"\x1b]0;title\x1b]52;c;?\x07",
        b"\x1b\x1b]52;c;?\x07",
        &long_csi,
        &long_osc,
        &long_number,
    ] {
        let mut whole = terminal();
        let mut split = terminal();
        let mut forwarded = whole.process(seq).bytes;
        let mut pieces = Vec::new();
        for byte in seq {
            pieces.extend(split.process(&[*byte]).bytes);
        }
        forwarded.extend(whole.process(b"SAFE").bytes);
        pieces.extend(split.process(b"SAFE").bytes);
        for out in [&forwarded, &pieces] {
            let text = String::from_utf8_lossy(out);
            let clipboard = text.split("\x1b]").skip(1).any(|osc| {
                let osc = osc.trim_start_matches('0');
                (osc.starts_with("52;") && osc.contains(";?")) || osc.starts_with("5522;")
            });
            assert!(!clipboard, "{seq:?} forwarded {text:?}");
            assert!(
                std::str::from_utf8(out).is_ok(),
                "{seq:?} forwarded {text:?}"
            );
            assert!(
                !text.contains("\x1b\x1b")
                    && !text.chars().any(|c| ('\u{80}'..='\u{9f}').contains(&c)),
                "{seq:?} forwarded {text:?}"
            );
        }
    }
}

#[test]
fn ordinary_strings_and_text_still_reach_the_client_stream() {
    let data = "A".repeat(1000);
    let images = [
        format!("\x1bPq#0;2;0;0;0{data}\x1b\\"),
        format!("\x1b_Gf=100,a=T;{data}\x1b\\"),
        format!("\x1b]1337;File=name=eA==;inline=1:{data}\x07"),
    ];
    let mut seqs = vec![
        "\x1b]0;tit✜le\x07\x1b]8;;https://x\x1b\\é\x1bP$q m\x1b\\\x1bP+q544e\x1b\\".into(),
        "\x1b]133;A\x07\x1b]633;E;ls\x07\x1b]7;file://h/tmp\x1b\\\x1b]104\x07".into(),
        "\x1b]9;done\x07\x1b]9;4;1;50\x07\x1b]99;;hi\x1b\\\x1b]777;notify;t;b\x07".into(),
        "\x1b]1337;SetMark\x07\x1b]1337;CurrentDir=/tmp\x07\x1b]4;1;?\x07".into(),
    ];
    seqs.extend(images);
    for seq in seqs {
        let mut t = terminal();
        assert_eq!(t.process(seq.as_bytes()).bytes, seq.as_bytes());
        let mut t = terminal();
        let mut out = Vec::new();
        for byte in seq.as_bytes() {
            out.extend(t.process(&[*byte]).bytes);
        }
        assert_eq!(out, seq.as_bytes());
    }
}

#[test]
fn clipboard_writes_and_other_strings_reach_the_client_stream() {
    let long_write = format!("\x1b]52;c;{}\x07", "A".repeat(600));
    for seq in [
        "\x1b]52;c;aGk=\x07",
        "\x1b]052;;aGk=\x1b\\",
        "\x1b]5522;type=write\x1b\\\x1b]5522;type=wdata:mime=dGV4dA==;aGk=\x1b\\",
        "\x1b]1337;Copy=;aGk=\x07\x1b]1337;File=name=eA==:AAAA\x07",
        "\x1b]5113;ac=send;id=1\x1b\\\x1b]50;?\x07\x1b]777;preexec\x07",
        "\x1bP@kitty-cmd{}\x1b\\\x1bP0;1|17/72656D\x1b\\\x1b^pm\x1b\\\x1bXsos\x1b\\",
        &long_write,
    ] {
        let mut t = terminal();
        assert_eq!(t.process(seq.as_bytes()).bytes, seq.as_bytes());
        let mut t = terminal();
        let mut out = Vec::new();
        for byte in seq.as_bytes() {
            out.extend(t.process(&[*byte]).bytes);
        }
        assert_eq!(out, seq.as_bytes());
    }
}

#[test]
fn attach_during_split_string_terminator_keeps_live_stream_aligned() {
    let mut original = terminal();
    original.process(b"\x1bPq");
    original.process(&vec![b'x'; 1000]);
    original.process(b"\x1b");
    let mut attached = terminal();
    attached.process(&original.restore());
    let out = original.process(b"\\visible");
    attached.process(&out.bytes);
    assert_eq!(text(&original), text(&attached));
    assert!(text(&attached).contains("visible"));
}

#[test]
fn scrollback_stays_within_the_configured_lines_and_bytes() {
    let limit = Scrollback {
        lines: 50,
        bytes: 64 * 1024,
    };
    let mut t = Terminal::new(Size { rows: 4, cols: 512 }, limit);
    for n in 0..200 {
        t.process(format!("line {n}\r\n").as_bytes());
    }
    assert!(t.truncated());
    // 64 KiB holds fewer 512-column lines than the line limit allows.
    assert!(t.screens[0].history() < limit.lines as usize);
    assert!(t.screens[0].bytes() <= limit.bytes as usize);
    let restored = String::from_utf8(t.restore()).unwrap();
    assert!(restored.contains("line 199") && !restored.contains("line 0\x1b"));
    // Narrow lines fit, so only the line limit applies.
    t.resize(Size { rows: 4, cols: 8 });
    for n in 0..200 {
        t.process(format!("n{n}\r\n").as_bytes());
    }
    assert_eq!(t.screens[0].history(), limit.lines as usize);
    assert!(t.screens[0].bytes() <= limit.bytes as usize);

    let mut none = Terminal::new(Size { rows: 2, cols: 8 }, Scrollback { lines: 0, bytes: 0 });
    none.process(b"a\r\nb\r\nc\r\nd");
    assert_eq!(none.screens[0].history(), 0);
    assert_eq!(text(&none), "c       \nd       ");
}

#[test]
fn only_lines_leaving_the_whole_main_screen_enter_scrollback() {
    let mut t = terminal();
    // A scroll region, line deletion and the alternate screen keep nothing.
    t.process(b"\x1b[2;3r\x1b[3;1Ha\r\nb\r\nc\x1b[r\x1b[1;1H\x1b[2M");
    t.process(b"\x1b[?1049h1\r\n2\r\n3\r\n4\r\n5\r\n6\x1b[?1049l");
    assert_eq!(t.screens[0].history(), 0);
    t.process(b"\x1b[4;1Hlast\r\nnext\x1b[2S");
    assert_eq!(t.screens[0].history(), 3);
}

#[test]
fn text_runs_and_single_bytes_build_the_same_screen() {
    let input = "plain text that wraps past twelve columns\r\n\x1b[31m中文字 mixed e\u{301} │┌─┐ \u{1f468}\u{200d}\u{1f469}x\x1b[?7l\x1b[1;10Hno wrap here\x1b[?7h\x1b[4h\x1b[2;2Hins\x1b[4l\x1b[3;11H中A";
    let mut whole = terminal();
    whole.process(input.as_bytes());
    let mut split = terminal();
    for byte in input.as_bytes() {
        split.process(&[*byte]);
    }
    assert_eq!(whole.restore(), split.restore());
    let mut chars = terminal();
    for ch in input.chars() {
        chars.process(ch.to_string().as_bytes());
    }
    assert_eq!(whole.restore(), chars.restore());
    assert!(text(&whole).contains("中文字"));
}

#[test]
fn a_full_reset_keeps_the_scrollback_limits_and_the_input_position() {
    let limit = Scrollback {
        lines: 2,
        bytes: 1024 * 1024,
    };
    let mut t = Terminal::new(Size { rows: 2, cols: 8 }, limit);
    // The reset arrives in the same read as the start of a sequence.
    t.process(b"old\x1bc\x1b[3");
    t.process(b"1mnew");
    assert_eq!(text(&t), "new     \n        ");
    t.process(b"\r\n1\r\n2\r\n3\r\n4");
    assert_eq!(t.screens[0].history(), limit.lines as usize);
}

#[test]
fn edits_never_leave_half_a_wide_character() {
    let pieces = [
        "a",
        "word ",
        "中",
        "文字",
        "e\u{301}",
        "x\u{fe0f}",
        "🇺🇸",
        "\u{1f600}",
        "\u{0600}1",
        "\u{1f468}\u{200d}\u{1f469}",
        "\r",
        "\n",
        "\x08",
        "\t",
        "\x1b[D",
        "\x1b[C",
        "\x1b[A",
        "\x1b[2;3H",
        "\x1b[H",
        "\x1b[K",
        "\x1b[1K",
        "\x1b[J",
        "\x1b[@",
        "\x1b[2@",
        "\x1b[P",
        "\x1b[3P",
        "\x1b[X",
        "\x1b[2X",
        "\x1b[L",
        "\x1b[M",
        "\x1b[S",
        "\x1b[T",
        "\x1b[4h",
        "\x1b[4l",
        "\x1b[?7l",
        "\x1b[?7h",
        "\x1b[?1049h",
        "\x1b[?1049l",
        "\x1b[2;3r",
        "\x1b[r",
    ];
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % n as u64) as usize
    };
    for _ in 0..300 {
        let mut t = Terminal::new(
            Size {
                rows: 1 + next(4) as u16,
                cols: 1 + next(9) as u16,
            },
            Scrollback::default(),
        );
        let mut input = String::new();
        for _ in 0..60 {
            let piece = pieces[next(pieces.len())];
            input.push_str(piece);
            t.process(piece.as_bytes());
            if next(20) == 0 {
                t.resize(Size {
                    rows: 1 + next(4) as u16,
                    cols: 1 + next(9) as u16,
                });
                input.push_str("<resize>");
            }
            assert!(t.screens.iter().all(Screen::whole), "{input:?}");
        }
        // A client that replays the restore sees the same screen, unless a
        // wide character had to be cut at the last column.
        if !t.limited {
            let mut copy = Terminal::new(t.size(), Scrollback::default());
            copy.process(&t.restore());
            assert_eq!(text(&t), text(&copy), "{input:?}");
        }
    }
}

#[test]
fn program_status_reports_are_recorded_forwarded_and_the_query_answered() {
    use tower_pool_proto::{ProgramKind, ProgramState};
    let mut t = terminal();
    // The feature query is answered here and never reaches a client, which
    // would answer it a second time.
    let out = t.process(b"\x1b]7501;?\x1b\\");
    assert!(out.bytes.is_empty());
    assert_eq!(out.replies, b"\x1b]7501;?\x1b\\");
    assert!(t.program().is_none());

    let report = b"\x1b]7501;state=blocked:kind=permission:app=agent:msg=UnVuIHRlc3RzPw==\x07";
    let mut forwarded = Vec::new();
    for byte in report {
        forwarded.extend(t.process(&[*byte]).bytes);
    }
    assert_eq!(forwarded, report);
    let program = t.program().unwrap();
    assert_eq!(
        (program.state, program.kind, program.message.as_deref()),
        (
            ProgramState::Blocked,
            Some(ProgramKind::Permission),
            Some("Run tests?")
        )
    );
    // The largest report the protocol allows is still read whole.
    let long = base64_of(&"x".repeat(2048));
    t.process(format!("\x1b]7501;state=working:msg={long}\x1b\\").as_bytes());
    assert_eq!(t.program().unwrap().message.as_ref().unwrap().len(), 2048);
    assert_eq!(text(&t).trim(), "");

    // A new shell prompt ends unfinished work; results stay.
    t.process(b"\x1b]7501;state=error:id=build\x07\x1b]133;A\x07");
    assert_eq!(t.program().unwrap().state, ProgramState::Error);
    // Leaving the screen does not touch the records; a full reset does.
    t.process(b"\x1b[?1049h\x1b[?1049l\x1b[!p");
    assert!(t.program().is_some());
    t.process(b"\x1bc");
    assert!(t.program().is_none());
    t.process(b"\x1b]7501;state=working\x07");
    t.finish();
    assert!(t.program().is_none());
}
fn base64_of(text: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(text)
}
#[test]
fn renditions_with_sub_parameters_are_applied() {
    let style = |input: &str| {
        let mut t = terminal();
        t.process(input.as_bytes());
        assert!(!t.limited, "{input:?}");
        t.style
    };
    let rgb = |fg, bg, bits| Style { fg, bg, bits };
    let red = Color::Rgb(255, 0, 0);
    for colour in [
        "38;2;255;0;0",
        "38:2:255:0:0",
        "38:2::255:0:0",
        "38:2:1:255:0:0:0",
    ] {
        assert_eq!(
            style(&format!("\x1b[{colour}m")),
            rgb(red, Color::Default, 0)
        );
    }
    assert_eq!(
        style("\x1b[1;48:5:9;38;5;10;3m"),
        rgb(Color::Index(10), Color::Index(9), 1 | 4)
    );
    // Curly and double underlines stay underlines; their colour is dropped.
    for underline in ["4:3", "21", "4;58:2::1:2:3", "4:1;58;5;9;59"] {
        assert_eq!(
            style(&format!("\x1b[{underline}m")),
            rgb(Color::Default, Color::Default, 8)
        );
    }
    assert_eq!(style("\x1b[4:3m\x1b[4:0m"), Style::default());
    // The parameters after a colour still apply, and a reset is not lost.
    assert_eq!(
        style("\x1b[7m\x1b[0;58:5:1;1m"),
        rgb(Color::Default, Color::Default, 1)
    );
    for malformed in [
        "\x1b[38;5m",
        "\x1b[38:2:300:0:0m",
        "\x1b[38;9;1m",
        "\x1b[38:5m",
    ] {
        let mut t = terminal();
        t.process(malformed.as_bytes());
        assert!(t.limited, "{malformed:?}");
    }
}
#[test]
fn line_drawing_characters_are_drawn_and_survive_reattach() {
    let mut a = terminal();
    a.process(b"\x1b(0lqk\x1b(Blqk\r\n\x1b)0\x0emj\x0fmj\r\n\x1b(0x");
    assert_eq!(
        text(&a).lines().take(3).collect::<Vec<_>>(),
        ["┌─┐lqk      ", "└┘mj        ", "│           "]
    );
    assert!(!a.limited);
    // The restored screen is drawn as text, then the sets are selected again.
    let mut b = terminal();
    b.process(b"\x1b(0\x0e");
    b.process(&a.restore());
    for t in [&mut a, &mut b] {
        t.process(b"a\x0ea\x1b[2b");
    }
    assert_eq!(text(&a), text(&b));
    assert_eq!(text(&a).lines().nth(2), Some("│▒▒▒▒       "));
    a.process(b"\x1b(A");
    assert!(a.limited);
}
#[test]
fn tab_stops_a_program_sets_are_followed_and_survive_reattach() {
    let mut a = terminal();
    assert!(!String::from_utf8(a.restore()).unwrap().contains("\x1b[3g"));
    // Clear the stop at column 8, then set stops at columns 3 and 5.
    a.process(b"\x1b[9G\x1b[g\x1b[4G\x1bH\x1b[6G\x1bH\r\ta\tb\tc");
    assert_eq!(text(&a).lines().next(), Some("   a b     c"));
    a.process(b"\x1b[2Z");
    assert_eq!(a.screens[0].col, 3);
    let mut b = terminal();
    b.process(&a.restore());
    for t in [&mut a, &mut b] {
        t.process(b"\r\n\tx\x1b[3g\ty");
    }
    assert_eq!(text(&a), text(&b));
    assert_eq!(text(&a).lines().nth(1), Some("   x       y"));
    // Columns added later have the usual stops; the others keep theirs.
    a.resize(Size { rows: 4, cols: 20 });
    a.process(b"\x1b[1;1H\x1b[2K\t1\t2");
    assert_eq!(text(&a).lines().next(), Some("                1  2"));
    assert!(!a.limited);
}
#[test]
fn a_narrower_main_screen_rewraps_its_lines_and_widening_undoes_it() {
    let lines = |t: &Terminal| {
        text(t)
            .lines()
            .map(|line| line.trim_end().to_owned())
            .collect::<Vec<_>>()
    };
    let place = |t: &Terminal| (t.screens[0].history(), t.screens[0].row, t.screens[0].col);
    let mut t = terminal();
    // A line that autowrap split, a line that fills the width, a prompt.
    t.process(b"0123456789abcdefghij\r\nABCDEFGHIJKL\r\n$ ");
    let wide = ["0123456789ab", "cdefghij", "ABCDEFGHIJKL", "$"];
    assert_eq!(lines(&t), wide);
    t.resize(Size { rows: 4, cols: 8 });
    assert_eq!(lines(&t), ["ghij", "ABCDEFGH", "IJKL", "$"]);
    assert_eq!(place(&t), (2, 3, 2));
    let history = String::from_utf8(t.snapshot()).unwrap();
    assert!(history.starts_with("\x1b[0m01234567\x1b[0m\r\n\x1b[0m89abcdef\x1b[0m\r\n"));
    t.resize(Size { rows: 4, cols: 12 });
    assert_eq!(lines(&t), wide);
    assert_eq!(place(&t), (0, 3, 2));
    // Rows that the lines above gain take up the empty rows below first.
    let mut t = terminal();
    t.process(b"0123456789\r\n$ ");
    t.resize(Size { rows: 4, cols: 4 });
    assert_eq!(lines(&t), ["0123", "4567", "89", "$"]);
    assert_eq!(place(&t), (0, 3, 2));
    t.resize(Size { rows: 4, cols: 12 });
    assert_eq!(lines(&t), ["0123456789", "$", "", ""]);
    assert_eq!(place(&t), (0, 1, 2));
    // A wide character moves to the next row whole, and the character
    // after a full line still follows it once there is room.
    let mut t = terminal();
    t.process("abc中def\r\n0123456789ab".as_bytes());
    t.resize(Size { rows: 4, cols: 4 });
    assert_eq!(lines(&t), ["f", "0123", "4567", "89ab"]);
    assert_eq!(
        String::from_utf8(t.snapshot())
            .unwrap()
            .matches("中")
            .count(),
        1
    );
    t.resize(Size { rows: 4, cols: 16 });
    t.process(b"c");
    assert_eq!(lines(&t)[..2], ["abc中def", "0123456789abc"]);
    // Any width and back leaves the lines and the cursor as they were,
    // with history above the screen or with empty rows below the cursor.
    for (rows, cols) in [3, 40]
        .into_iter()
        .flat_map(|rows| (2..12).map(move |cols| (rows, cols)))
    {
        let size = |cols| Size { rows, cols };
        let mut t = Terminal::new(size(12), Scrollback::default());
        t.process("abc中def 0123456789abcdefghij\r\n\r\nxe\u{301}z 中文字中文字\r\n$ ".as_bytes());
        let before = (t.snapshot(), place(&t));
        t.resize(size(cols));
        assert!(t.screens[0].whole(), "{rows} {cols}");
        t.resize(size(12));
        assert_eq!((t.snapshot(), place(&t)), before, "{rows} {cols}");
    }
    // The alternate screen is cut, as a program that draws it expects.
    let mut t = terminal();
    t.process(b"\x1b[?1049h0123456789abcdefghij");
    t.resize(Size { rows: 4, cols: 8 });
    assert_eq!(lines(&t), ["01234567", "cdefghij", "", ""]);
    assert!(t.screens.iter().all(Screen::whole));
}
#[test]
fn colour_queries_are_answered_with_the_colours_a_client_reported() {
    let ask = |t: &mut Terminal| {
        let output = t.process(b"\x1b]10;?\x07\x1b]11;?\x1b\\");
        assert!(output.bytes.is_empty());
        String::from_utf8(output.replies).unwrap()
    };
    let mut t = terminal();
    assert_eq!(
        ask(&mut t),
        "\x1b]10;rgb:dddd/dddd/dddd\x1b\\\x1b]11;rgb:1111/1111/1111\x1b\\"
    );
    // A report replaces only what it names, and a reset keeps both.
    t.set_colors([None, Some([0xffff, 0x00ff, 0])]);
    t.process(b"\x1bc");
    assert_eq!(
        ask(&mut t),
        "\x1b]10;rgb:dddd/dddd/dddd\x1b\\\x1b]11;rgb:ffff/00ff/0000\x1b\\"
    );
}
#[test]
fn a_terminal_with_more_rows_shows_the_restored_session_at_its_top() {
    for history in [0, 2, 10] {
        let mut t = terminal();
        for n in 0..history {
            t.process(format!("old{n}\r\n").as_bytes());
        }
        t.process(b"one\r\ntwo\r\nthree\r\n$ ");
        let mut client = Terminal::new(Size { rows: 8, cols: 20 }, Scrollback::default());
        client.process(&t.restore_for(8));
        let shown = text(&client);
        for (session, client) in text(&t).lines().zip(shown.lines()) {
            assert_eq!(session, &client[..12], "{history}");
        }
        assert!(shown.lines().skip(4).all(|line| line.trim().is_empty()));
        // The history is above the screen, and the cursor where it is.
        assert_eq!(client.screens[0].history(), history);
        assert_eq!(
            (client.screens[0].row, client.screens[0].col),
            (t.screens[0].row, t.screens[0].col)
        );
    }
}
#[test]
fn a_terminal_with_more_rows_scrolls_where_the_session_does() {
    let mut t = terminal();
    let mut client = Terminal::new(Size { rows: 8, cols: 12 }, Scrollback::default());
    client.process(&t.restore_for(8));
    // Margins are set, reset and reset with the whole terminal; after each
    // the session scrolls at its last row, and so must the client.
    for output in [
        b"\x1b[2;3r\x1b[1;1Ha\r\nb\r\nc\r\nd".as_slice(),
        b"\x1b[r\x1b[4;1He\r\nf\r\ng",
        b"\x1b[1;99r\x1b[4;1Hh\r\ni",
        b"\x1bc1\r\n2\r\n3\r\n4\r\n5\r\n6",
        b"\x1b[2r\x1b[4;1H7\r\n8",
    ] {
        client.process(&t.process(output).bytes);
        let shown = text(&client);
        let top: Vec<_> = shown.lines().take(4).collect();
        assert_eq!(top, text(&t).lines().collect::<Vec<_>>(), "{output:?}");
        assert!(shown.lines().skip(4).all(|line| line.trim().is_empty()));
        assert_eq!(
            (client.screens[0].row, client.screens[0].col),
            (t.screens[0].row, t.screens[0].col)
        );
    }
    // Margins that are without effect are not sent on, and move nothing.
    t.process(b"\x1b[2;2Hx");
    let cursor = (t.screens[0].row, t.screens[0].col);
    for ignored in [b"\x1b[3;2r".as_slice(), b"\x1b[4r", b"\x1b[9;12r"] {
        assert!(t.process(ignored).bytes.is_empty(), "{ignored:?}");
        assert_eq!((t.screens[0].row, t.screens[0].col), cursor);
    }
    assert_eq!((t.screens[0].top, t.screens[0].bottom), (1, 3));
}
#[test]
fn a_snapshot_longer_than_its_limit_loses_whole_lines_from_the_top() {
    let mut t = terminal();
    for n in 0..20 {
        t.process(format!("\x1b[3{}mline{n}\r\n", n % 8).as_bytes());
    }
    let whole = t.snapshot();
    assert_eq!(t.snapshot_within(whole.len()), (whole.clone(), false));
    let (cut, truncated) = t.snapshot_within(100);
    assert!(truncated && !cut.is_empty() && cut.len() <= 100);
    assert!(whole.ends_with(&cut));
    // It begins where a line does, which sets that line's colour.
    assert!(cut.starts_with(b"\x1b[0;38;5;"), "{cut:?}");
}
#[test]
fn a_cursor_style_without_a_number_is_the_default() {
    let mut t = terminal();
    t.process(b"\x1b[6 q");
    assert_eq!(t.cursor_style, 6);
    t.process(b"\x1b[ q");
    assert_eq!((t.cursor_style, t.limited), (0, false));
    assert!(String::from_utf8(t.restore()).unwrap().contains("\x1b[0 q"));
    t.process(b"\x1b[7 q");
    assert_eq!((t.cursor_style, t.limited), (0, true));
}
#[test]
fn plain_characters_take_cells_of_their_own_and_marks_still_join_them() {
    let mut t = terminal();
    // Ideographs and a box line one after another, then a letter that a
    // combining accent follows.
    t.process("中文─ö\u{301}é".as_bytes());
    let shown = text(&t);
    assert_eq!(shown.lines().next().unwrap().trim_end(), "中文─ö\u{301}é");
    assert_eq!(t.screens[0].col, 7);
    assert!(t.screens[0].whole() && !t.limited);
}
