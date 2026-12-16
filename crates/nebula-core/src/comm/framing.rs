use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::NebulaError;
use crate::proto::pb;

pub const MAX_PAYLOAD_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct Frame {
    pub header: pb::Header,
    pub payload: Vec<u8>,
}

pub fn response_header(
    req: &pb::Header,
    msg_type: u32,
    payload_len: usize,
    code: Option<pb::ResponseStatus>,
    description: Option<String>,
) -> pb::Header {
    pb::Header {
        sort: req.sort,
        r#type: msg_type,
        size: Some(payload_len as u32),
        oseq: None,
        rseq: req.oseq,
        code: code.map(|c| c as i32),
        description,
        retry_after: None,
    }
}

pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Frame>, NebulaError> {
    let mut len_buf = [0u8; 2];
    let first = reader.read(&mut len_buf[..1]).await?;
    if first == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut len_buf[1..]).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            NebulaError::Protocol("truncated frame header length".into())
        } else {
            NebulaError::Io(e)
        }
    })?;

    let header_len = u16::from_be_bytes(len_buf) as usize;
    if header_len == 0 {
        return Err(NebulaError::Protocol("zero-length frame header".into()));
    }

    let mut header_bytes = vec![0u8; header_len];
    reader.read_exact(&mut header_bytes).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            NebulaError::Protocol("truncated frame header".into())
        } else {
            NebulaError::Io(e)
        }
    })?;

    let header = pb::Header::decode(header_bytes.as_slice())
        .map_err(|e| NebulaError::Protocol(format!("invalid protobuf header: {e}")))?;

    let payload_len = header.size.unwrap_or(0) as usize;
    if payload_len > MAX_PAYLOAD_SIZE {
        return Err(NebulaError::FrameTooLarge {
            size: payload_len,
            max: MAX_PAYLOAD_SIZE,
        });
    }

    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        reader.read_exact(&mut payload).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                NebulaError::Protocol("truncated frame payload".into())
            } else {
                NebulaError::Io(e)
            }
        })?;
    }

    Ok(Some(Frame { header, payload }))
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    header: &pb::Header,
    payload: &[u8],
) -> Result<(), NebulaError> {
    let header_bytes = header.encode_to_vec();
    let header_len = u16::try_from(header_bytes.len())
        .map_err(|_| NebulaError::Protocol("header exceeds u16 length".into()))?;

    let mut buf = Vec::with_capacity(2 + header_bytes.len() + payload.len());
    buf.extend_from_slice(&header_len.to_be_bytes());
    buf.extend_from_slice(&header_bytes);
    buf.extend_from_slice(payload);

    writer.write_all(&buf).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[tokio::test]
    async fn test_frame_roundtrip_and_response_rseq_correlation() {
        let req_hdr = pb::Header {
            sort: 1,
            r#type: 3,
            size: Some(4),
            oseq: Some(42),
            rseq: None,
            code: None,
            description: None,
            retry_after: None,
        };
        let resp_hdr = response_header(&req_hdr, 4, 4, Some(pb::ResponseStatus::Ok), None);
        assert_eq!(resp_hdr.sort, 1);
        assert_eq!(resp_hdr.r#type, 4);
        assert_eq!(resp_hdr.rseq, Some(42));
        assert_eq!(resp_hdr.size, Some(4));

        let mut buf = Vec::new();
        write_frame(&mut buf, &resp_hdr, b"ping").await.unwrap();
        let hdr_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
        assert_eq!(buf.len(), 2 + hdr_len + 4);

        let mut cursor = std::io::Cursor::new(buf);
        let decoded = read_frame(&mut cursor)
            .await
            .unwrap()
            .expect("expected frame");
        assert_eq!(decoded.header.rseq, Some(42));
        assert_eq!(decoded.header.code, Some(pb::ResponseStatus::Ok as i32));
        assert_eq!(decoded.payload, b"ping");
        assert!(read_frame(&mut cursor).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_read_frame_rejects_oversized_payload_and_truncated_input() {
        let oversized_hdr = pb::Header {
            sort: 1,
            r#type: 3,
            size: Some((MAX_PAYLOAD_SIZE as u32) + 1),
            oseq: Some(1),
            rseq: None,
            code: None,
            description: None,
            retry_after: None,
        };
        let hdr_bytes = oversized_hdr.encode_to_vec();
        let mut raw = (hdr_bytes.len() as u16).to_be_bytes().to_vec();
        raw.extend_from_slice(&hdr_bytes);
        let err = read_frame(&mut std::io::Cursor::new(raw))
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::FrameTooLarge { .. }));

        let trunc = vec![0x00, 0x0A, 0x01, 0x02, 0x03];
        let err = read_frame(&mut std::io::Cursor::new(trunc))
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::Protocol(_)));
    }
}
