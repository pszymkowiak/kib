//! A container's output as the entries of its log, in the CRI format
//! (`2026-12-10T08:30:00.123456Z stdout F text`), without a heap: the buffers are the caller's.

/// The longest part of a line, and the most that is read at once.
pub const PART: usize = 16 << 10;
/// How much of the log's entries is gathered before it is written.
const GATHER: usize = 8 << 10;
/// What comes before an entry's text, at most: `2026-12-10T08:30:00.123456Z stdout F `.
const HEAD: usize = 37;

/// Where the entries go, and what time it is: seconds since the epoch, and microseconds.
pub trait Log {
    fn write(&mut self, bytes: &[u8]);
    fn now(&mut self) -> (i64, u32);
}

/// Entries on their way to the log, gathered so that many short lines are one write. Their
/// date and time down to the second are worked out once a second.
pub struct Entries {
    gathered: [u8; GATHER + HEAD + 1],
    len: usize,
    second: i64,
    date: [u8; 19],
}

impl Entries {
    pub const fn new() -> Entries {
        Entries { gathered: [0; GATHER + HEAD + 1], len: 0, second: 0, date: [0; 19] }
    }

    fn add(&mut self, bytes: &[u8]) {
        self.gathered[self.len..][..bytes.len()].copy_from_slice(bytes);
        self.len += bytes.len();
    }

    /// One entry: `time stream F|P text`, the text in two pieces.
    fn put(&mut self, log: &mut impl Log, stderr: bool, full: bool, a: &[u8], b: &[u8]) {
        let (second, micro) = log.now();
        if second != self.second || self.date[0] == 0 {
            self.second = second;
            self.date = date(second);
        }
        let text = a.len() + b.len();
        // What does not fit is written first.
        if self.len + HEAD + text.min(GATHER) + 1 > self.gathered.len() {
            self.flush(log);
        }
        let date = self.date;
        self.add(&date);
        let mut fraction = *b".000000Z ";
        digits(&mut fraction[1..7], micro as u64);
        self.add(&fraction);
        self.add(if stderr { b"stderr" } else { b"stdout" });
        self.add(if full { b" F " } else { b" P " });
        if text <= GATHER {
            self.add(a);
            self.add(b);
        } else {
            // A long line goes as it is, after its time; its end with what follows.
            self.flush(log);
            log.write(a);
            log.write(b);
        }
        self.add(b"\n");
    }

    fn flush(&mut self, log: &mut impl Log) {
        if self.len > 0 {
            log.write(&self.gathered[..self.len]);
            self.len = 0;
        }
    }
}

/// One stream of the command into the log: each line as `time stream F text`, a line longer
/// than 16 KiB, or one the stream ends in, in parts (P); `eager` (a terminal), what is read
/// goes at once, the line it starts in parts (a prompt shows without its line's end). A
/// command that writes much costs a write for many lines, not one a line.
pub struct Relay {
    pub stderr: bool,
    pub eager: bool,
    /// The start of a line whose end has not come yet: less than a part, and then one read.
    pending: [u8; 2 * PART],
    len: usize,
}

impl Relay {
    pub const fn new() -> Relay {
        Relay { stderr: false, eager: false, pending: [0; 2 * PART], len: 0 }
    }

    /// What one read gave: a part at most.
    pub fn take(&mut self, read: &[u8], entries: &mut Entries, log: &mut impl Log) {
        let mut rest = read;
        while let Some(i) = rest.iter().position(|b| *b == b'\n') {
            entries.put(log, self.stderr, true, &self.pending[..self.len], &rest[..i]);
            self.len = 0;
            rest = &rest[i + 1..];
        }
        self.pending[self.len..][..rest.len()].copy_from_slice(rest);
        self.len += rest.len();
        if self.len >= PART || self.eager {
            self.end(entries, log);
        }
        entries.flush(log);
    }

    /// The stream is over: the line it ended in.
    pub fn end(&mut self, entries: &mut Entries, log: &mut impl Log) {
        if self.len > 0 {
            entries.put(log, self.stderr, false, &self.pending[..self.len], b"");
            self.len = 0;
            entries.flush(log);
        }
    }
}

/// `n` in decimal over all of `at`, zeroes before it.
pub fn digits(at: &mut [u8], mut n: u64) {
    for d in at.iter_mut().rev() {
        *d = b'0' + (n % 10) as u8;
        n /= 10;
    }
}

/// Seconds since the epoch as `2026-12-10T08:30:00` (crate::util::stamp's, without its Z).
fn date(s: i64) -> [u8; 19] {
    let (d, r) = (s.div_euclid(86400), s.rem_euclid(86400));
    let z = d + 719468;
    let (era, doe) = (z.div_euclid(146097), z.rem_euclid(146097));
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (day, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    let mut out = *b"0000-00-00T00:00:00";
    for (at, n) in [(0..4, y), (5..7, m), (8..10, day), (11..13, r / 3600), (14..16, r % 3600 / 60), (17..19, r % 60)] {
        digits(&mut out[at], n as u64);
    }
    out
}
