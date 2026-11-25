# Model golden records

These fixtures provide independent expected values for current model tests. No
test retrieves the original archive or runs a predecessor executable.

- `predecessor-success-completion.json` contains the successful `final` worker
  proposal and the recorded completion digest from the LF-T011 SDK external
  client development witness (original observations SHA-256
  `36abc11c6ff9138ff62e36e12503fe720aba1e0a61245f373cfe43f708bcc3d5`).
  The fixture preserves precisely the two fields the prior compatibility test
  used: the proposal, which does not contain optional failure metadata, and its
  actual historical expected digest. JSON presentation is not part of this
  assertion: the current worker validator must reproduce the retained canonical
  digest for that historical message.
- `result-record.valid.json` is the byte-identical LF/1 golden Result Record
  (SHA-256 `6abca4915421a2b5a5535bb0b9dd262c51d5b43f034da1f3c0558ca3db8987a8`).
  The model tests that the identity excludes the record's own ID and includes
  `codec_version`.
- `tools/tests/identity_reference.py` retains the independent LF/1 reference
  codec byte-for-byte (SHA-256
  `c8fc09f1e0cafbe24a11dddf7629d2c45c0ea2c527520e3c3b24e567c61e8351`).
  `contracts/identity-vectors.json` is byte-identical to the independent golden
  vectors used by the CLI test. The codec does not call production Rust or SDK
  algorithms.
