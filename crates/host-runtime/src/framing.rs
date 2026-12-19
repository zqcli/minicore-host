//! Complete-message transport. Frame payloads exclude transport delimiters.

use serde::Serialize;
use std::io;
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
};

#[derive(Debug, Eq, PartialEq)]
pub enum LineRead {
    Eof,
    Line,
    Oversized,
}

/// Append one line, retaining LF when present. The limit excludes LF. A final
/// unterminated line is returned as-is. On cancellation, resume with the same
/// buffer; clear it between lines. Oversized lines are not drained.
pub async fn read_bounded_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<LineRead> {
    let remaining = max_bytes.saturating_add(1).saturating_sub(buf.len());
    reader.take(remaining as u64).read_until(b'\n', buf).await?;
    Ok(if buf.is_empty() {
        LineRead::Eof
    } else if buf.len() > max_bytes && !buf.ends_with(b"\n") {
        LineRead::Oversized
    } else {
        LineRead::Line
    })
}

#[derive(Debug, thiserror::Error)]
pub enum FrameReadError {
    #[error("unterminated JSON-RPC frame")]
    Unterminated,
    #[error("incoming frame exceeds byte limit")]
    Oversized,
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum FrameWriteError {
    #[error("outgoing frame exceeds byte limit")]
    Oversized,
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<FrameReadError> for io::Error {
    fn from(error: FrameReadError) -> Self {
        match error {
            FrameReadError::Io(inner) => inner,
            FrameReadError::Unterminated => Self::new(io::ErrorKind::UnexpectedEof, error),
            FrameReadError::Oversized => Self::new(io::ErrorKind::InvalidData, error),
        }
    }
}

impl From<FrameWriteError> for io::Error {
    fn from(error: FrameWriteError) -> Self {
        match error {
            FrameWriteError::Io(inner) => inner,
            FrameWriteError::Oversized => Self::new(io::ErrorKind::InvalidInput, error),
        }
    }
}

pub trait FrameReader: Send {
    /// Return `None` only at a clean end of stream.
    fn read(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>, FrameReadError>> + Send;
}

pub trait FrameWriter: Send {
    fn write(&mut self, bytes: Vec<u8>)
    -> impl Future<Output = Result<(), FrameWriteError>> + Send;
    fn close(&mut self) -> impl Future<Output = Result<(), FrameWriteError>> + Send;
}

pub struct LineReader<R> {
    reader: R,
    partial: Vec<u8>,
    max_bytes: usize,
}

impl<R> LineReader<R> {
    pub fn unbounded(reader: R) -> Self {
        Self::bounded(reader, usize::MAX)
    }

    pub fn bounded(reader: R, max_bytes: usize) -> Self {
        Self {
            reader,
            partial: Vec::new(),
            max_bytes,
        }
    }
}

impl<R: AsyncBufRead + Unpin + Send> FrameReader for LineReader<R> {
    async fn read(&mut self) -> Result<Option<Vec<u8>>, FrameReadError> {
        // Partial bytes survive cancellation of a select branch.
        match read_bounded_line(&mut self.reader, &mut self.partial, self.max_bytes).await? {
            LineRead::Eof => Ok(None),
            LineRead::Oversized => Err(FrameReadError::Oversized),
            LineRead::Line if self.partial.ends_with(b"\n") => {
                self.partial.pop();
                Ok(Some(std::mem::take(&mut self.partial)))
            }
            LineRead::Line => Err(FrameReadError::Unterminated),
        }
    }
}

pub struct LineWriter<W> {
    writer: W,
    max_bytes: usize,
}

impl<W> LineWriter<W> {
    pub fn unbounded(writer: W) -> Self {
        Self::bounded(writer, usize::MAX)
    }

    pub fn bounded(writer: W, max_bytes: usize) -> Self {
        Self { writer, max_bytes }
    }
}

impl<W: AsyncWrite + Unpin + Send> FrameWriter for LineWriter<W> {
    async fn write(&mut self, mut bytes: Vec<u8>) -> Result<(), FrameWriteError> {
        if bytes.len() > self.max_bytes {
            return Err(FrameWriteError::Oversized);
        }
        bytes.push(b'\n');
        self.writer.write_all(&bytes).await?;
        self.writer.flush().await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), FrameWriteError> {
        self.writer.shutdown().await?;
        Ok(())
    }
}

/// Check the serialized payload before admitting it to an outbound queue.
pub fn encode_bounded_json(
    value: &impl Serialize,
    max_bytes: usize,
) -> Result<Vec<u8>, FrameWriteError> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::from)?;
    if bytes.len() > max_bytes {
        return Err(FrameWriteError::Oversized);
    }
    Ok(bytes)
}

pub async fn write_frames(
    mut writer: impl FrameWriter,
    mut frames: mpsc::UnboundedReceiver<Vec<u8>>,
) -> Result<(), FrameWriteError> {
    while let Some(frame) = frames.recv().await {
        writer.write(frame).await?;
    }
    writer.close().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn frame_limits_exclude_the_single_line_delimiter() {
        let mut wire = Vec::new();
        let mut writer = LineWriter::bounded(&mut wire, 4);
        assert!(matches!(
            encode_bounded_json(&12345, 4),
            Err(FrameWriteError::Oversized)
        ));
        assert!(matches!(
            writer.write(b"12345".to_vec()).await,
            Err(FrameWriteError::Oversized)
        ));
        let payload = encode_bounded_json(&1234, 4).unwrap();
        writer.write(payload.clone()).await.unwrap();
        writer.close().await.unwrap();
        assert_eq!(wire, b"1234\n");
        let mut input = LineReader::bounded(wire.as_slice(), 4);
        assert_eq!(input.read().await.unwrap(), Some(payload));
        assert_eq!(input.read().await.unwrap(), None);
        assert!(matches!(
            LineReader::bounded(&b"12345\n"[..], 4).read().await,
            Err(FrameReadError::Oversized)
        ));
    }

    #[tokio::test]
    async fn cancelled_frame_reads_resume_and_reject_unterminated_eof() {
        for bounded in [true, false] {
            let (mut writer, reader) = tokio::io::duplex(16);
            let reader = BufReader::new(reader);
            let mut input = if bounded {
                LineReader::bounded(reader, 4)
            } else {
                LineReader::unbounded(reader)
            };
            writer.write_all(b"abc").await.unwrap();
            {
                let pending = input.read();
                tokio::pin!(pending);
                assert!(futures_util::poll!(&mut pending).is_pending());
            }
            writer.write_all(b"d\nend").await.unwrap();
            drop(writer);
            assert_eq!(input.read().await.unwrap().unwrap(), b"abcd");
            assert!(matches!(
                input.read().await,
                Err(FrameReadError::Unterminated)
            ));
        }
    }

    #[tokio::test]
    async fn cancellation_preserves_the_partial_line_and_remaining_budget() {
        let (mut writer, reader) = tokio::io::duplex(16);
        let mut input = BufReader::new(reader);
        let mut buf = Vec::new();
        writer.write_all(b"abc").await.unwrap();
        {
            let pending = read_bounded_line(&mut input, &mut buf, 4);
            tokio::pin!(pending);
            assert!(futures_util::poll!(&mut pending).is_pending());
        }
        assert_eq!(buf, b"abc");
        writer.write_all(b"defghi").await.unwrap();
        assert_eq!(
            read_bounded_line(&mut input, &mut buf, 4).await.unwrap(),
            LineRead::Oversized
        );
        assert_eq!(buf, b"abcde");
        drop(writer);
        buf.clear();
        assert_eq!(
            read_bounded_line(&mut input, &mut buf, 4).await.unwrap(),
            LineRead::Line
        );
        assert_eq!(buf, b"fghi");
        buf.clear();
        assert_eq!(
            read_bounded_line(&mut input, &mut buf, 4).await.unwrap(),
            LineRead::Eof
        );
    }

    #[tokio::test]
    async fn stops_before_draining_unterminated_stdout() {
        let mut input = &b"abcd\nabcdefghi"[..];
        let mut buf = Vec::new();
        assert_eq!(
            read_bounded_line(&mut input, &mut buf, 4).await.unwrap(),
            LineRead::Line
        );
        assert_eq!(buf, b"abcd\n");
        buf.clear();
        assert_eq!(
            read_bounded_line(&mut input, &mut buf, 4).await.unwrap(),
            LineRead::Oversized
        );
        assert_eq!(buf, b"abcde");
        assert_eq!(input, b"fghi");
    }
}
