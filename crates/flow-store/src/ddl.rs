//! Versioned lexical DDL identity. Quoted bytes/operators remain significant;
//! only insignificant whitespace and comments outside quotes are excluded.
use flow_model::Error;

pub(crate) fn tokens(sql: &str, max_tokens: usize, max_bytes: usize) -> Result<Vec<&str>, Error> {
    if sql.len() > max_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut result = Vec::new();
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes[i..].starts_with(b"--") {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i..].starts_with(b"/*") {
            i += 2;
            while i + 1 < bytes.len() && !bytes[i..].starts_with(b"*/") {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                return Err(Error("INVALID_DDL_SIGNATURE"));
            }
            i += 2;
            continue;
        }
        let start = i;
        let first = bytes[i];
        if matches!(first, b'\'' | b'"' | b'`' | b'[') {
            let end = if first == b'[' { b']' } else { first };
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == end {
                    i += 1;
                    if end != b']' && i < bytes.len() && bytes[i] == end {
                        i += 1;
                        continue;
                    }
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(Error("INVALID_DDL_SIGNATURE"));
            }
        } else if first.is_ascii_alphanumeric() || first == b'_' || first >= 128 {
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || bytes[i] == b'$'
                    || bytes[i] >= 128)
            {
                i += 1;
            }
        } else {
            i += 1;
            if i < bytes.len()
                && matches!(
                    (first, bytes[i]),
                    (b'|', b'|')
                        | (b'<', b'=')
                        | (b'>', b'=')
                        | (b'!', b'=')
                        | (b'<', b'>')
                        | (b'=', b'=')
                        | (b'<', b'<')
                        | (b'>', b'>')
                        | (b'-', b'>')
                )
            {
                i += 1;
                if bytes[start..i] == *b"->" && i < bytes.len() && bytes[i] == b'>' {
                    i += 1;
                }
            }
        }
        if result.len() == max_tokens {
            return Err(Error("RESOURCE_LIMIT"));
        }
        result.push(sql.get(start..i).ok_or(Error("INVALID_DDL_SIGNATURE"))?);
    }
    Ok(result)
}

#[cfg(test)]
pub(crate) fn digest(sql: &str) -> Result<String, Error> {
    let tokens = tokens(sql, 32768, 262144)?;
    let mut bytes = b"rustflow-ddl-tokens\0\x00\x01".to_vec();
    for token in tokens {
        bytes.extend_from_slice(&(token.len() as u64).to_be_bytes());
        bytes.extend_from_slice(token.as_bytes());
    }
    Ok(flow_model::identity::blob_digest(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn insignificant_source_changes_preserve_ddl_identity_but_constraints_and_literals_do_not() {
        let original = "CREATE TABLE a (x TEXT CHECK(x!='--quoted')) STRICT;";
        let formatted = "-- source comment\r\nCREATE  TABLE a /* between */ ( x TEXT CHECK ( x != '--quoted' ) ) STRICT ;";
        assert_eq!(digest(original).unwrap(), digest(formatted).unwrap());
        for changed in [
            "CREATE TABLE a(x TEXT CHECK(x=='--quoted')) STRICT;",
            "CREATE TABLE a(x TEXT CHECK(x!='--other')) STRICT;",
            "CREATE TABLE a(x TEXT CHECK(x!='--quoted'));",
            "CREATE TABLE a(x TEXT CHECK(x!='--quoted') UNIQUE) STRICT;",
        ] {
            assert_ne!(digest(original).unwrap(), digest(changed).unwrap());
        }
    }
    #[test]
    fn quotes_operator_boundaries_and_token_framing_are_not_collapsed() {
        assert_eq!(
            tokens("'a''/*x*/' \"b\"\"--c\" `d``e` [f--g]", 20, 100).unwrap(),
            vec!["'a''/*x*/'", "\"b\"\"--c\"", "`d``e`", "[f--g]"]
        );
        assert_ne!(digest("ab c").unwrap(), digest("a bc").unwrap());
        assert_ne!(digest("a||b").unwrap(), digest("a| |b").unwrap());
        for bad in ["'unfinished", "[unfinished", "/*unfinished"] {
            assert!(tokens(bad, 20, 100).is_err());
        }
        assert_eq!(tokens("a b", 1, 100), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(tokens("long", 10, 3), Err(Error("RESOURCE_LIMIT")));
    }
}
