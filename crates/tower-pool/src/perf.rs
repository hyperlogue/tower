//! Timing of the work sessions do, written to the pool's log.
//!
//! A session counts its work and reports it on one line, ten seconds after
//! the first of it and when the session ends. A period is reported when
//! something in it was slow. Once debug logging is on
//! (`tower-terminal-pool debug on`, or `TOWER_POOL_DEBUG` set when the pool
//! starts), every period in which the session did anything is.
use std::{
    fmt::Write as _,
    io::Write as _,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::{Duration, Instant},
};

/// How long a session counts its work before it reports.
const PERIOD: Duration = Duration::from_secs(10);
/// Work on a session's task holds up its output for as long as it takes.
const SLOW: Duration = Duration::from_millis(50);
/// A request may start the session's program, which takes longer.
const SLOW_COMMAND: Duration = Duration::from_millis(100);
/// Input the program has not read, or output a client has not taken.
const STALLED: Duration = Duration::from_secs(1);

static VERBOSE: AtomicBool = AtomicBool::new(false);
pub(crate) fn set_verbose(on: bool) {
    VERBOSE.store(on, Relaxed);
}
pub(crate) fn verbose() -> bool {
    VERBOSE.load(Relaxed)
}

/// Writes one line to the log. A log that cannot be written to is not a
/// reason to stop a session.
pub(crate) fn log(line: std::fmt::Arguments<'_>) {
    let at = time::OffsetDateTime::now_utc()
        .replace_nanosecond(0)
        .ok()
        .and_then(|at| {
            at.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_default();
    let _ = writeln!(
        std::io::stderr(),
        "tower-terminal-pool: perf at={at} {line}"
    );
}
/// Reports a write to an attached client that took long: its terminal or
/// the link to it takes output slower than the session produces it.
pub(crate) fn wrote(session: &str, client: u64, began: Instant, bytes: usize) {
    let took = began.elapsed();
    if took >= STALLED {
        log(format_args!(
            "session={session} client={client} slow=write write_ms={} write_bytes={bytes}",
            took.as_millis()
        ));
    }
}

/// One kind of work over a period: how often, how long in all, the longest,
/// and how many bytes it handled.
#[derive(Default)]
struct Work {
    count: u64,
    total: Duration,
    longest: Duration,
    bytes: usize,
}
impl Work {
    fn add(&mut self, took: Duration, bytes: usize) {
        self.count += 1;
        self.total += took;
        self.longest = self.longest.max(took);
        self.bytes += bytes;
    }
}
/// What a session holds when it reports.
pub(crate) struct Held {
    pub clients: usize,
    /// Input and replies not yet written to the program.
    pub queued: usize,
    pub history: usize,
    /// The storage of its screens and scrollback.
    pub cells: usize,
}
/// What a session did since it last reported.
#[derive(Default)]
pub(crate) struct Stats {
    /// When the first of it was done.
    since: Option<Instant>,
    output: Work,
    redraw: Work,
    resize: Work,
    snapshot: Work,
    command: Work,
    /// How often a client fell behind and had its queued output dropped.
    lags: u64,
    written: usize,
    /// Since when there has been input the program has not read, and the
    /// longest such wait that ended.
    waiting: Option<Instant>,
    waited: Duration,
}
impl Stats {
    fn begun(&mut self, began: Instant) -> Duration {
        self.since.get_or_insert(began);
        began.elapsed()
    }
    /// Program output was read, modelled and queued for the clients.
    pub(crate) fn output(&mut self, began: Instant, bytes: usize) {
        let took = self.begun(began);
        self.output.add(took, bytes);
    }
    /// The screen and its history were painted for a client.
    pub(crate) fn redraw(&mut self, began: Instant, bytes: usize) {
        let took = self.begun(began);
        self.redraw.add(took, bytes);
    }
    pub(crate) fn resize(&mut self, began: Instant) {
        let took = self.begun(began);
        self.resize.add(took, 0);
    }
    pub(crate) fn snapshot(&mut self, began: Instant, bytes: usize) {
        let took = self.begun(began);
        self.snapshot.add(took, bytes);
    }
    /// A request to the session was handled.
    pub(crate) fn command(&mut self, began: Instant) {
        let took = self.begun(began);
        self.command.add(took, 0);
    }
    pub(crate) fn lagged(&mut self) {
        self.since.get_or_insert_with(Instant::now);
        self.lags += 1;
    }
    pub(crate) fn written(&mut self, bytes: usize) {
        self.written += bytes;
    }
    /// Tells whether input is queued, each time that may have changed.
    pub(crate) fn queued(&mut self, any: bool) {
        match (any, self.waiting) {
            (true, None) => {
                let now = Instant::now();
                self.since.get_or_insert(now);
                self.waiting = Some(now);
            }
            (false, Some(since)) => {
                self.waited = self.waited.max(since.elapsed());
                self.waiting = None;
            }
            _ => {}
        }
    }
    /// When the work counted so far is to be reported.
    pub(crate) fn due(&self) -> Option<Instant> {
        self.since.map(|since| since + PERIOD)
    }
    /// The report of the work counted so far, which starts a new period:
    /// `None` when nothing was done, or nothing slow unless `verbose`.
    pub(crate) fn report(&mut self, now: Instant, verbose: bool, held: &Held) -> Option<String> {
        let waiting = self.waiting;
        let stats = std::mem::take(self);
        // Input that is still waiting goes on waiting in the next period.
        self.waiting = waiting;
        let since = stats.since?;
        let waited = stats
            .waited
            .max(waiting.map_or(Duration::ZERO, |since| now.duration_since(since)));
        let slow: Vec<_> = [
            ("output", stats.output.longest >= SLOW),
            ("redraw", stats.redraw.longest >= SLOW),
            ("resize", stats.resize.longest >= SLOW),
            ("snapshot", stats.snapshot.longest >= SLOW),
            ("command", stats.command.longest >= SLOW_COMMAND),
            ("lag", stats.lags > 0),
            ("input", waited >= STALLED),
        ]
        .into_iter()
        .filter_map(|(what, slow)| slow.then_some(what))
        .collect();
        if slow.is_empty() && !verbose {
            return None;
        }
        let ms = |d: Duration| d.as_secs_f64() * 1000.0;
        let mut line = format!(
            "secs={:.1} slow={}",
            now.duration_since(since).as_secs_f64(),
            if slow.is_empty() {
                "none".into()
            } else {
                slow.join(",")
            }
        );
        let Stats {
            output,
            redraw,
            resize,
            snapshot,
            command,
            ..
        } = &stats;
        let _ = write!(
            line,
            " output_bytes={} output_reads={} output_ms={:.1} output_max_ms={:.1}",
            output.bytes,
            output.count,
            ms(output.total),
            ms(output.longest)
        );
        let _ = write!(
            line,
            " redraws={} redraw_bytes={} redraw_max_ms={:.1}",
            redraw.count,
            redraw.bytes,
            ms(redraw.longest)
        );
        let _ = write!(
            line,
            " resizes={} resize_max_ms={:.1}",
            resize.count,
            ms(resize.longest)
        );
        let _ = write!(
            line,
            " snapshots={} snapshot_bytes={} snapshot_max_ms={:.1}",
            snapshot.count,
            snapshot.bytes,
            ms(snapshot.longest)
        );
        let _ = write!(
            line,
            " commands={} command_max_ms={:.1} lags={}",
            command.count,
            ms(command.longest),
            stats.lags
        );
        let _ = write!(
            line,
            " input_bytes={} input_wait_ms={:.1} queued_bytes={}",
            stats.written,
            ms(waited),
            held.queued
        );
        let _ = write!(
            line,
            " clients={} history_lines={} cell_bytes={}",
            held.clients, held.history, held.cells
        );
        Some(line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELD: Held = Held {
        clients: 2,
        queued: 5,
        history: 3000,
        cells: 1 << 20,
    };

    #[test]
    fn a_period_is_reported_when_something_in_it_was_slow_or_on_request() {
        let mut stats = Stats::default();
        let now = Instant::now();
        // Nothing was done: there is nothing to report, or to wait for.
        assert!(stats.due().is_none());
        assert!(stats.report(now, true, &HELD).is_none());
        // Quick work is reported on request only.
        stats.output(now, 4096);
        stats.command(now);
        assert_eq!(stats.due(), Some(now + PERIOD));
        assert!(stats.report(now, false, &HELD).is_none());
        assert!(stats.due().is_none());
        stats.output(now, 4096);
        stats.written(3);
        let line = stats.report(now + PERIOD, true, &HELD).unwrap();
        for part in [
            "secs=10.0 slow=none output_bytes=4096 output_reads=1 ",
            " input_bytes=3 ",
            " queued_bytes=5 clients=2 history_lines=3000 cell_bytes=1048576",
        ] {
            assert!(line.contains(part), "{line}");
        }
        // Slow work is reported, and says what was slow.
        let began = now.checked_sub(Duration::from_millis(80)).unwrap();
        stats.redraw(began, 1 << 20);
        stats.lagged();
        let line = stats.report(now, false, &HELD).unwrap();
        assert!(line.contains(" slow=redraw,lag "), "{line}");
        assert!(line.contains(" redraws=1 redraw_bytes=1048576 "), "{line}");
        assert!(line.contains(" lags=1 "), "{line}");
    }

    #[test]
    fn input_the_program_does_not_read_is_reported_while_it_waits() {
        let mut stats = Stats::default();
        stats.queued(true);
        let began = stats.waiting.unwrap();
        // Still waiting after two seconds, and again in the next period.
        for seconds in [2, 12] {
            let now = began + Duration::from_secs(seconds);
            let line = stats.report(now, false, &HELD).unwrap();
            assert!(line.contains(" slow=input "), "{line}");
            assert!(
                line.contains(&format!(" input_wait_ms={seconds}000.0 ")),
                "{line}"
            );
            stats.command(now);
        }
        // Read at last: a wait that ended at once is not slow.
        stats.queued(false);
        stats.report(Instant::now(), false, &HELD);
        stats.queued(true);
        stats.queued(false);
        assert!(stats.report(Instant::now(), false, &HELD).is_none());
    }
}
