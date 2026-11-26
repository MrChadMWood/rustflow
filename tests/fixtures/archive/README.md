# Native LFAR/1 verification inputs

The original `native-ordinary.lfar` is a genuine two-task ordinary Python native workflow,
exported with source bytes omitted and the explicitly authorized development
archive budget. It contains passive execution provenance (including historical
process/path identities), no credentials or active serializer. It is a development
compatibility fixture, not a historical released format or qualification receipt.

- Size: 53044 bytes
- SHA256: `61ea676cc20972d97fd2f340039b6de3e3a3759dc196e722f2a1cfee9f34a6fc`
- Source profile: `profiles/candidates/builder-linux.json`, unchanged
- Producer journey: `tools/tests/test_passive_archives.py`. Regenerating a
  host-neutral successor under the original profile remains product work.

The fixture is integrity evidence, not authentication, replay authority or a
correctness oracle. Re-export and report regeneration must work without its
original workspace, source, or Python interpreter. The exact file is not
included in the tracked checkout. List specialized selectors with
`python3 -B tools/project.py test-native --list`; supply the above bytes with
`--input FLOW_ARCHIVE_100K_FIXTURE=/absolute/path/to/native-ordinary.lfar`.
This does not establish a public acquisition or redistribution route.

The checked-in 200k inputs have [separate coverage](native-200k.md); they do
not replace the original 100k fixture.
