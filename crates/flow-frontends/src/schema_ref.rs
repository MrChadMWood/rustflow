//! Bounded local URI-fragment / RFC6901 resolution, with no retrieval authority.
use crate::{
    document::{Kind, Node},
    schema::Fault,
    typed_scalar::{Budget, Scalar},
};
use std::borrow::Cow;

fn fail(code: &'static str, reference: &Node) -> Fault {
    Fault {
        code,
        schema_pointer: reference.pointer.clone(),
        instance_pointer: None,
    }
}
fn charge(budget: &mut Budget, work: usize, bytes: usize, reference: &Node) -> Result<(), Fault> {
    budget.charge(work).map_err(|code| fail(code, reference))?;
    budget.bytes = budget
        .bytes
        .checked_sub(bytes)
        .ok_or_else(|| fail("RESOURCE_LIMIT", reference))?;
    Ok(())
}
fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
fn fragment<'a>(
    raw: &'a str,
    budget: &mut Budget,
    reference: &Node,
) -> Result<Cow<'a, str>, Fault> {
    if !raw.contains('%') {
        return Ok(Cow::Borrowed(raw));
    }
    let work = raw
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| fail("RESOURCE_LIMIT", reference))?;
    // Decoded UTF-8 can never exceed the encoded byte length. Admit that
    // conservative scratch capacity before any reserve or copy; no refund.
    charge(budget, work, raw.len(), reference)?;
    let mut decoded = Vec::new();
    decoded
        .try_reserve_exact(raw.len())
        .map_err(|_| fail("RESOURCE_LIMIT", reference))?;
    let bytes = raw.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = bytes.get(index + 1).and_then(|b| hex(*b));
            let low = bytes.get(index + 2).and_then(|b| hex(*b));
            let (Some(high), Some(low)) = (high, low) else {
                return Err(fail("INVALID_SCHEMA_REFERENCE", reference));
            };
            decoded.push(high * 16 + low);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded)
        .map(Cow::Owned)
        .map_err(|_| fail("INVALID_SCHEMA_REFERENCE", reference))
}
fn token(raw: &str, budget: &mut Budget, reference: &Node) -> Result<String, Fault> {
    charge(
        budget,
        raw.len()
            .checked_add(1)
            .ok_or_else(|| fail("RESOURCE_LIMIT", reference))?,
        raw.len(),
        reference,
    )?;
    let mut key = String::new();
    key.try_reserve_exact(raw.len())
        .map_err(|_| fail("RESOURCE_LIMIT", reference))?;
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == '~' {
            key.push(match chars.next() {
                Some('0') => '~',
                Some('1') => '/',
                _ => return Err(fail("INVALID_SCHEMA_REFERENCE", reference)),
            });
        } else {
            key.push(ch);
        }
    }
    Ok(key)
}

pub(crate) fn resolve<'a>(
    root: &'a Node,
    reference: &Node,
    budget: &mut Budget,
) -> Result<&'a Node, Fault> {
    let Kind::Scalar(Scalar::Text(raw)) = &reference.kind else {
        return Err(fail("INVALID_PORTABLE_SCHEMA", reference));
    };
    charge(
        budget,
        raw.len()
            .checked_add(1)
            .ok_or_else(|| fail("RESOURCE_LIMIT", reference))?,
        0,
        reference,
    )?;
    // Check locality before percent decoding: an encoded URL is never promoted
    // into a local reference or passed to an external resolver.
    let Some(raw) = raw.strip_prefix('#') else {
        return Err(fail("SCHEMA_REMOTE_REFERENCE_FORBIDDEN", reference));
    };
    // JSON Schema Core §5 selects pointer versus plain-name fragment syntax
    // before pointer evaluation. An encoded leading slash is not promoted into
    // our pointer-only profile; named anchors remain explicitly unsupported.
    if raw.is_empty() {
        return Ok(root);
    }
    if !raw.starts_with('/') {
        return Err(fail("UNSUPPORTED_SCHEMA_REFERENCE", reference));
    }
    let pointer = fragment(raw, budget, reference)?;
    if !pointer.starts_with("/$defs/") {
        return Err(fail("UNSUPPORTED_SCHEMA_REFERENCE", reference));
    }
    let mut target = root;
    for part in pointer[1..].split('/') {
        let key = token(part, budget, reference)?;
        target = match &target.kind {
            Kind::Map(entries) => entries.get(&key).map(|entry| &entry.node),
            Kind::List(items) => {
                if key.is_empty()
                    || !key.bytes().all(|b| b.is_ascii_digit())
                    || key.len() > 1 && key.starts_with('0')
                {
                    return Err(fail("INVALID_SCHEMA_REFERENCE", reference));
                }
                key.parse::<usize>().ok().and_then(|index| items.get(index))
            }
            Kind::Scalar(_) => None,
        }
        .ok_or_else(|| fail("INVALID_SCHEMA_REFERENCE", reference))?;
    }
    Ok(target)
}
