//! GOG's `GogPb` framing, without I/O: a big-endian `u16` header length, a
//! protobuf [`pb::Header`], then `header.size` payload bytes.

use prost::Message;

use crate::error::NebulaError;
use crate::proto::pb;

pub const MAX_PAYLOAD_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct Frame {
    pub header: pb::Header,
    pub payload: Vec<u8>,
}

pub fn encode_frame(header: &pb::Header, payload: &[u8]) -> Result<Vec<u8>, NebulaError> {
    let header_bytes = header.encode_to_vec();
    let header_len = u16::try_from(header_bytes.len())
        .map_err(|_| NebulaError::Protocol("header exceeds u16 length".into()))?;

    let mut buf = Vec::with_capacity(2 + header_bytes.len() + payload.len());
    buf.extend_from_slice(&header_len.to_be_bytes());
    buf.extend_from_slice(&header_bytes);
    buf.extend_from_slice(payload);
    Ok(buf)
}

/// Decodes `bytes` as exactly one frame, for transports that keep message
/// boundaries. Missing or trailing bytes are an error.
pub fn decode_frame_exact(bytes: &[u8]) -> Result<Frame, NebulaError> {
    let (len, rest) = bytes
        .split_first_chunk::<2>()
        .ok_or_else(|| NebulaError::Protocol("truncated frame header length".into()))?;
    let header_len = u16::from_be_bytes(*len) as usize;
    if header_len == 0 {
        return Err(NebulaError::Protocol("zero-length frame header".into()));
    }
    let (header_bytes, payload) = rest
        .split_at_checked(header_len)
        .ok_or_else(|| NebulaError::Protocol("truncated frame header".into()))?;
    let header = decode_header(header_bytes)?;
    let expected = payload_len(&header)?;
    if payload.len() != expected {
        return Err(NebulaError::Protocol(format!(
            "frame payload is {} bytes, header says {expected}",
            payload.len()
        )));
    }
    Ok(Frame {
        header,
        payload: payload.to_vec(),
    })
}

pub(crate) fn decode_header(bytes: &[u8]) -> Result<pb::Header, NebulaError> {
    pb::Header::decode(bytes)
        .map_err(|e| NebulaError::Protocol(format!("invalid protobuf header: {e}")))
}

/// The payload size `header` announces, or an error if it is over
/// [`MAX_PAYLOAD_SIZE`].
pub(crate) fn payload_len(header: &pb::Header) -> Result<usize, NebulaError> {
    let size = header.size.unwrap_or(0) as usize;
    if size > MAX_PAYLOAD_SIZE {
        return Err(NebulaError::FrameTooLarge {
            size,
            max: MAX_PAYLOAD_SIZE,
        });
    }
    Ok(size)
}

/// Whether `header` reports success. A missing code means OK. The raw number is
/// compared because the generated `header.code()` turns numbers missing from the
/// enum, such as 429, into `Ok`.
pub fn is_ok(header: &pb::Header) -> bool {
    header.code.unwrap_or(pb::ResponseStatus::Ok as i32) == pb::ResponseStatus::Ok as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(sort: u32, msg_type: u32, size: u32) -> pb::Header {
        pb::Header {
            sort,
            r#type: msg_type,
            size: Some(size),
            oseq: None,
            rseq: None,
            code: None,
            description: None,
            retry_after: None,
        }
    }

    #[test]
    fn test_decode_frame_exact_round_trips_and_rejects_bad_lengths() {
        let bytes = encode_frame(&header(2, 5, 3), b"abc").unwrap();
        let frame = decode_frame_exact(&bytes).unwrap();
        assert_eq!((frame.header.sort, frame.header.r#type), (2, 5));
        assert_eq!(frame.payload, b"abc");

        assert!(decode_frame_exact(&bytes[..bytes.len() - 1]).is_err()); // truncated
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(decode_frame_exact(&extra).is_err()); // trailing byte
        assert!(decode_frame_exact(&[]).is_err());
        assert!(decode_frame_exact(&[0, 0]).is_err()); // no header
        assert!(decode_frame_exact(&bytes[..3]).is_err()); // cut inside the header
    }

    #[test]
    fn test_is_ok_reads_the_raw_code() {
        for (code, ok) in [
            (None, true),
            (Some(200), true),
            (Some(401), false),
            (Some(429), false),
        ] {
            let mut h = header(2, 2, 0);
            h.code = code;
            assert_eq!(is_ok(&h), ok, "{code:?}");
        }
    }
}
