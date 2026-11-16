//! Private literal masking for the already-authorized ordinary task log pipe.
use crate::secrets::ResolvedSecrets;
use std::collections::VecDeque;

pub(super) struct LiteralLogs {
    secrets: std::sync::Arc<ResolvedSecrets>,
    pending: VecDeque<(u8, bool)>,
    longest: usize,
    pub raw: usize,
    pub masked: usize,
}

impl LiteralLogs {
    /// Optional capture must never narrow previously accepted secret capacity.
    /// Admission covers shared private owner, ring capacity, fixed state and the
    /// existing trusted-result file-screen workspace (one longest ring + 128).
    pub fn prepare(
        secrets: ResolvedSecrets,
        cap: usize,
        trusted: bool,
    ) -> Result<Self, ResolvedSecrets> {
        let prepared = (|| {
            let longest = secrets.literals().map(<[u8]>::len).max()?;
            let ring_bytes = longest.checked_mul(std::mem::size_of::<(u8, bool)>())?;
            let screening = if trusted {
                longest.checked_add(128)?
            } else {
                0
            };
            let fixed = std::mem::size_of::<Self>().checked_add(128)?;
            let base = secrets
                .retained_bytes()?
                .checked_add(screening)?
                .checked_add(fixed)?;
            if base.checked_add(ring_bytes)? > cap {
                return None;
            }
            let mut pending = VecDeque::new();
            pending.try_reserve_exact(longest).ok()?;
            if base.checked_add(
                pending
                    .capacity()
                    .checked_mul(std::mem::size_of::<(u8, bool)>())?,
            )? > cap
            {
                return None;
            }
            Some((pending, longest))
        })();
        match prepared {
            Some((pending, longest)) => Ok(Self {
                secrets: std::sync::Arc::new(secrets),
                pending,
                longest,
                raw: 0,
                masked: 0,
            }),
            None => Err(secrets),
        }
    }

    pub fn owner(&self) -> std::sync::Arc<ResolvedSecrets> {
        self.secrets.clone()
    }

    pub fn push(
        &mut self,
        input: &[u8],
        output: &mut Vec<u8>,
        deadline: Option<std::time::Instant>,
    ) -> Result<(), flow_model::Error> {
        for byte in input {
            if deadline.is_some_and(|end| std::time::Instant::now() >= end) {
                return Err(flow_model::Error("TASK_DEADLINE"));
            }
            self.pending.push_back((*byte, false));
            // Mark ALL overlapping matches before releasing the oldest byte.
            // At most longest-1 bytes remain between reads. NUL cannot occur in
            // an environment credential, so masking cannot join/create a match.
            for literal in self.secrets.literals() {
                if literal.len() <= self.pending.len() {
                    let start = self.pending.len() - literal.len();
                    if literal
                        .iter()
                        .enumerate()
                        .all(|(i, byte)| self.pending[start + i].0 == *byte)
                    {
                        for i in start..self.pending.len() {
                            self.pending[i].1 = true;
                        }
                    }
                }
            }
            self.raw += 1;
            if self.pending.len() == self.longest {
                self.emit(output);
            }
        }
        Ok(())
    }

    fn emit(&mut self, output: &mut Vec<u8>) {
        // Clear the allocated slot before pop; VecDeque does not erase removed
        // cells. Thus Drop need only erase the still-pending live tail.
        let value = self.pending.front().copied();
        if let Some(cell) = self.pending.front_mut() {
            *cell = (0, false);
        }
        self.pending.pop_front();
        if let Some((mut byte, masked)) = value {
            if masked {
                byte = 0;
                self.masked += 1;
            }
            output.push(byte);
        }
    }

    pub fn finish(&mut self, output: &mut Vec<u8>) {
        while !self.pending.is_empty() {
            self.emit(output);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(patterns: &[&[u8]], input: &[u8], chunks: &[usize]) -> (Vec<u8>, usize) {
        let secrets = ResolvedSecrets::test_literals(patterns);
        let mut logs = LiteralLogs::prepare(secrets, 65536, true).ok().unwrap();
        let mut output = Vec::new();
        let mut start = 0;
        for end in chunks.iter().copied().chain(std::iter::once(input.len())) {
            logs.push(&input[start..end], &mut output, None).unwrap();
            start = end;
            assert!(logs.pending.len() < logs.longest);
        }
        logs.finish(&mut output);
        (output, logs.masked)
    }

    #[test]
    fn all_splits_eof_overlaps_prefixes_utf8_single_byte_and_marker() {
        for patterns in [
            vec![b"abcabc".as_slice(), b"bcab", b"abc"],
            vec![b"[REDACTED]".as_slice(), b"x"],
            vec!["e\u{301}token".as_bytes(), b"token"],
            vec![b"aaa".as_slice(), b"aaaaa"],
        ] {
            let mut input = b"safe context:".to_vec();
            for pattern in &patterns {
                input.extend_from_slice(pattern);
                input.push(b' ');
            }
            input.extend_from_slice(b":terminal partial aab");
            let mut expected = input.clone();
            for start in 0..input.len() {
                for pattern in &patterns {
                    if input[start..].starts_with(pattern) {
                        expected[start..start + pattern.len()].fill(0);
                    }
                }
            }
            for first in 0..=input.len() {
                for second in first..=input.len() {
                    let (output, masked) = run(&patterns, &input, &[first, second]);
                    assert_eq!(output, expected);
                    assert_eq!(masked, expected.iter().filter(|byte| **byte == 0).count());
                    for pattern in &patterns {
                        assert!(!output.windows(pattern.len()).any(|part| part == *pattern));
                    }
                }
            }
            let chunks: Vec<_> = (0..=input.len()).collect();
            assert_eq!(run(&patterns, &input, &chunks).0, expected);
            let mut state = 17usize;
            for _ in 0..16 {
                let mut chunks = Vec::new();
                let mut end = 0;
                while end < input.len() {
                    state = state.wrapping_mul(1664525).wrapping_add(1013904223);
                    end = (end + 1 + state % 11).min(input.len());
                    chunks.push(end);
                }
                assert_eq!(run(&patterns, &input, &chunks).0, expected);
            }
        }
    }

    #[test]
    fn optional_state_capacity_falls_back_without_rejecting_or_copying_secret() {
        assert!(LiteralLogs::prepare(ResolvedSecrets::test_literals(&[b"a"]), 1, false).is_err());
        let secret = vec![b'a'; 1024];
        assert!(
            LiteralLogs::prepare(ResolvedSecrets::test_literals(&[&secret]), 1024, false).is_err()
        );
        assert!(LiteralLogs::prepare(ResolvedSecrets::test_literals(&[]), 1024, false).is_err());
    }

    #[test]
    fn deliberate_transformation_is_explicitly_outside_literal_guarantee() {
        let literal = b"synthetic-control";
        let transformed: Vec<u8> = literal.iter().map(|byte| byte ^ 0x80).collect();
        let (output, masked) = run(&[literal], &transformed, &[3, 8]);
        assert_eq!(output, transformed);
        assert_eq!(masked, 0);
    }

    #[test]
    fn abort_tail_slots_and_literal_replacement_do_not_create_a_secret() {
        let mut logs = LiteralLogs::prepare(
            ResolvedSecrets::test_literals(&[b"abc", b"xz"]),
            4096,
            false,
        )
        .ok()
        .unwrap();
        let mut output = Vec::new();
        logs.push(b"xabcza", &mut output, None).unwrap();
        logs.finish(&mut output);
        assert_eq!(output, b"x\0\0\0za");
        assert!(logs.pending.is_empty());
        // EOF with a proper prefix is retained; no complete literal is emitted.
        assert_eq!(run(&[b"abc"], b"context ab", &[9]).0, b"context ab");
        let mut logs = LiteralLogs::prepare(ResolvedSecrets::test_literals(&[b"abc"]), 4096, false)
            .ok()
            .unwrap();
        let mut output = Vec::new();
        logs.push(b"ab", &mut output, None).unwrap();
        assert_eq!(
            logs.push(b"c", &mut output, Some(std::time::Instant::now())),
            Err(flow_model::Error("TASK_DEADLINE"))
        );
        assert!(output.is_empty());
    }
}

impl Drop for LiteralLogs {
    fn drop(&mut self) {
        for cell in &mut self.pending {
            *cell = (0, false);
        }
    }
}
