use std::io::{self, Read};

pub const COMMIT: &[u8] = b"COMMIT\0";

/// Fixture-only cleartext backend framing, including startup/auth replies.
pub fn frame(server: &mut impl Read) -> io::Result<([u8; 5], Vec<u8>)> {
    let mut header = [0; 5];
    server.read_exact(&mut header)?;
    let size = u32::from_be_bytes(header[1..].try_into().unwrap());
    if !(4..=65_536).contains(&size) {
        return Err(io::Error::other("unexpected fixture message size"));
    }
    let mut body = vec![0; (size - 4) as usize];
    server.read_exact(&mut body)?;
    Ok((header, body))
}
