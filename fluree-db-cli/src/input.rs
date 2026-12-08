use crate::error::{CliError, CliResult};
use std::io::{self, IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

/// Where the input data comes from.
pub enum InputSource {
    /// From a file on disk.
    File(PathBuf),
    /// From the `-e` inline expression.
    Inline(String),
    /// From stdin (piped).
    Stdin,
}

/// Resolve the input source with priority: `-e` > positional inline > `-f` > positional file > stdin.
pub fn resolve_input(
    expr: Option<&str>,
    positional_inline: Option<&str>,
    file_flag: Option<&Path>,
    positional_file: Option<&Path>,
) -> CliResult<InputSource> {
    if let Some(e) = expr {
        return Ok(InputSource::Inline(e.to_string()));
    }
    if let Some(q) = positional_inline {
        return Ok(InputSource::Inline(q.to_string()));
    }
    if let Some(f) = file_flag.or(positional_file) {
        return Ok(InputSource::File(f.to_path_buf()));
    }
    if !io::stdin().is_terminal() {
        return Ok(InputSource::Stdin);
    }
    Err(CliError::Input(format!(
        "no input provided\n  {} pass inline, use -f for a file, or pipe via stdin",
        colored::Colorize::bold(colored::Colorize::cyan("help:"))
    )))
}

/// Read content from the resolved input source.
pub fn read_input(source: &InputSource) -> CliResult<String> {
    match source {
        InputSource::File(path) => std::fs::read_to_string(path)
            .map_err(|e| CliError::Input(format!("failed to read {}: {e}", path.display()))),
        InputSource::Inline(s) => Ok(s.clone()),
        InputSource::Stdin => Ok(read_noting_a_wait(
            io::stdin().lock(),
            STDIN_NOTICE_AFTER,
            || {
                eprintln!(
                    "  {} waiting for input on stdin; pass it inline, with -e, or with -f <file> \
                     instead, or end stdin (Ctrl-D)",
                    colored::Colorize::bold(colored::Colorize::yellow("notice:"))
                );
            },
        )?),
    }
}

/// How long stdin may stay silent before [`read_input`] says it is waiting.
const STDIN_NOTICE_AFTER: Duration = Duration::from_secs(2);

/// All of `reader`, as UTF-8, calling `notice` once if nothing (neither data
/// nor end of input) has arrived after `after`.
///
/// Stdin that is not a terminal is read without a prompt, and a pipe that is
/// held open with nothing written to it (an agent's harness, a script whose
/// producer stalled) used to leave the command waiting with no word of why.
/// Piped data that arrives promptly reads exactly as before.
fn read_noting_a_wait<R: Read>(
    mut reader: R,
    after: Duration,
    notice: impl FnOnce() + Send + 'static,
) -> io::Result<String> {
    let (arrived, waiting) = mpsc::channel::<()>();
    let watchdog = thread::spawn(move || {
        if let Err(RecvTimeoutError::Timeout) = waiting.recv_timeout(after) {
            notice();
        }
    });
    let mut buf = vec![0u8; 8 * 1024];
    let first = loop {
        match reader.read(&mut buf) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => break other,
        }
    };
    drop(arrived);
    let _ = watchdog.join();
    buf.truncate(first?);
    if !buf.is_empty() {
        reader.read_to_end(&mut buf)?;
    }
    String::from_utf8(buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    /// A reader whose data arrives after `delay`.
    struct Slow(Duration, io::Cursor<Vec<u8>>);

    impl Read for Slow {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            thread::sleep(std::mem::take(&mut self.0));
            self.1.read(buf)
        }
    }

    fn read(delay: Duration, after: Duration, data: &str) -> (String, bool) {
        let noticed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&noticed);
        let text = read_noting_a_wait(
            Slow(delay, io::Cursor::new(data.as_bytes().to_vec())),
            after,
            move || flag.store(true, Ordering::SeqCst),
        )
        .expect("reads");
        (text, noticed.load(Ordering::SeqCst))
    }

    /// Stdin that stays silent gets a notice; stdin that answers (with data
    /// or with its end) does not, and every byte is read either way.
    #[test]
    fn a_silent_stdin_is_noticed_and_a_prompt_one_is_not() {
        let big = "x".repeat(40_000);
        assert_eq!(
            read(Duration::from_millis(300), Duration::from_millis(20), &big),
            (big.clone(), true)
        );
        assert_eq!(
            read(Duration::ZERO, Duration::from_secs(30), &big),
            (big, false)
        );
        assert_eq!(
            read(Duration::ZERO, Duration::from_secs(30), ""),
            (String::new(), false)
        );
    }
}
