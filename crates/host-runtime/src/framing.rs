//! Bounded framing for line-oriented child transports.

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncWriteExt, BufReader};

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
