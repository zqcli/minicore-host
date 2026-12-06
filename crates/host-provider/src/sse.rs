//! Incremental SSE framing aligned with the OpenAI SDK and `pi`: supports
//! LF/CRLF/CR boundaries, leading UTF-8 BOM, `event:` names, empty-data
//! keepalive skipping, and EOF flush when a server omits the trailing blank
//! line. No spawned reader or unbounded frame queue.

use std::pin::Pin;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use minicore_host_runtime::model::ModelErrorKind;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::error::{FrameError, classify_reqwest_cause};

type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Frame {
    pub(crate) event: Option<String>,
    pub(crate) data: Bytes,
}

pub(crate) struct Frames {
    bytes: ByteStream,
    chunk: Bytes,
    offset: usize,
    parser: Parser,
    eof: bool,
}

impl Frames {
    pub(crate) fn new(bytes: ByteStream) -> Self {
        Self {
            bytes,
            chunk: Bytes::new(),
            offset: 0,
            parser: Parser::new(),
            eof: false,
        }
    }

    /// Returns `Ok(Some(frame))` for the next non-empty SSE event, `Ok(None)`
    /// on clean EOF (after flushing any trailing event lacking a blank line),
    /// or `Err` on cancellation, deadline expiry, or transport interruption.
    pub(crate) async fn frame(
        &mut self,
        cancellation: &CancellationToken,
        deadline: Instant,
    ) -> Result<Option<Frame>, FrameError> {
        loop {
            if cancellation.is_cancelled() {
                return Err(FrameError::cancelled());
            }
            if Instant::now() >= deadline {
                return Err(FrameError::timeout());
            }
            while self.offset < self.chunk.len() {
                let byte = self.chunk[self.offset];
                self.offset += 1;
                if let Some(frame) = self.parser.push(byte) {
                    return Ok(Some(frame));
                }
            }
            if self.eof {
                return Ok(None);
            }
            self.chunk = match self.bytes.next().await {
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) if error.is_timeout() => return Err(FrameError::timeout()),
                Some(Err(error)) => {
                    let cause = classify_reqwest_cause(&error);
                    let message = if cause == "connection closed before response completed" {
                        "model stream interrupted before completion".to_owned()
                    } else {
                        format!("model stream interrupted ({cause})")
                    };
                    return Err(FrameError::new(ModelErrorKind::StreamInterrupted, message));
                }
                None => {
                    self.eof = true;
                    return Ok(self.parser.finish());
                }
            };
            self.offset = 0;
        }
    }
}

#[derive(Default)]
struct Parser {
    line: Vec<u8>,
    event: Option<String>,
    data: Vec<u8>,
    has_data: bool,
    skip_lf: bool,
    first_line: bool,
}

impl Parser {
    fn new() -> Self {
        Self {
            first_line: true,
            ..Self::default()
        }
    }

    fn push(&mut self, byte: u8) -> Option<Frame> {
        if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
            return None;
        }
        match byte {
            b'\r' => {
                self.skip_lf = true;
                self.end_line()
            }
            b'\n' => self.end_line(),
            _ => {
                self.line.push(byte);
                None
            }
        }
    }

    fn end_line(&mut self) -> Option<Frame> {
        let mut line = std::mem::take(&mut self.line);
        if std::mem::take(&mut self.first_line) && line.starts_with(&[0xef, 0xbb, 0xbf]) {
            line.drain(..3);
        }
        if line.is_empty() {
            return self.flush();
        }
        if line.first() == Some(&b':') {
            return None;
        }
        let (field, value) = match line.iter().position(|byte| *byte == b':') {
            Some(index) => (&line[..index], &line[index + 1..]),
            None => (line.as_slice(), b"".as_slice()),
        };
        let value = value.strip_prefix(b" ").unwrap_or(value);
        if field == b"event" {
            self.event = std::str::from_utf8(value).ok().map(str::to_owned);
        } else if field == b"data" {
            self.data.extend_from_slice(value);
            self.data.push(b'\n');
            self.has_data = true;
        }
        None
    }

    fn flush(&mut self) -> Option<Frame> {
        let event = self.event.take();
        if !std::mem::take(&mut self.has_data) {
            return None;
        }
        self.data.pop(); // exactly the newline added after the final data field
        let data = std::mem::take(&mut self.data);
        if data.iter().all(u8::is_ascii_whitespace) && event.as_deref() != Some("error") {
            return None;
        }
        Some(Frame {
            event,
            data: Bytes::from(data),
        })
    }

    fn finish(&mut self) -> Option<Frame> {
        self.skip_lf = false;
        if !self.line.is_empty()
            && let Some(frame) = self.end_line()
        {
            return Some(frame);
        }
        self.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fragmented_frames_keep_order_skip_empty_data_and_flush_eof_tail() {
        let bytes = b"\xef\xbb\xbf: hello\r\ndata:\r\n\r\ndata:   \n\nevent: message\r\ndata: {\r\ndata: \"a\":1}\r\n\r\ndata: [DONE]";
        let cancellation = CancellationToken::new();
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        for split in 0..=bytes.len() {
            let chunks =
                [&bytes[..split], &bytes[split..]].map(|chunk| Ok(Bytes::copy_from_slice(chunk)));
            let mut frames = Frames::new(Box::pin(futures_util::stream::iter(chunks)));
            assert_eq!(
                frames.frame(&cancellation, deadline).await.unwrap(),
                Some(Frame {
                    event: Some("message".to_owned()),
                    data: Bytes::from_static(b"{\n\"a\":1}"),
                })
            );
            assert_eq!(
                frames.frame(&cancellation, deadline).await.unwrap(),
                Some(Frame {
                    event: None,
                    data: Bytes::from_static(b"[DONE]"),
                })
            );
            assert_eq!(frames.frame(&cancellation, deadline).await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn eof_after_trailing_blank_line_does_not_duplicate_final_frame() {
        let bytes = b"event: error\ndata: {\"code\":\"rate_limit_exceeded\"}\n\n";
        let cancellation = CancellationToken::new();
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        let mut frames = Frames::new(Box::pin(futures_util::stream::iter([Ok(
            Bytes::from_static(bytes),
        )])));
        assert_eq!(
            frames.frame(&cancellation, deadline).await.unwrap(),
            Some(Frame {
                event: Some("error".to_owned()),
                data: Bytes::from_static(b"{\"code\":\"rate_limit_exceeded\"}"),
            })
        );
        assert_eq!(frames.frame(&cancellation, deadline).await.unwrap(), None);
    }

    #[tokio::test]
    async fn ready_chunk_cannot_bypass_cancellation() {
        let cancellation = CancellationToken::new();
        let cancel_on_read = cancellation.clone();
        let bytes = futures_util::stream::once(async move {
            cancel_on_read.cancel();
            Ok(Bytes::from_static(b"data: not observed\n\n"))
        });
        let mut frames = Frames::new(Box::pin(bytes));
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        assert_eq!(
            frames
                .frame(&cancellation, deadline)
                .await
                .unwrap_err()
                .kind,
            ModelErrorKind::Cancelled
        );
    }
}
