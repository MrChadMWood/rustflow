# Independent frontend corpus sources

These five files are byte-for-byte copies of the original RustFlow oracle
sources named by `../public-conformance-v1.json`. The maintained corpus test
checks the full source set and each digest. The original locators remain in
the immutable fixture; normal tests and corpus preparation resolve them locally.

The sources define independent expected cases. Their historical standalone
candidate-runner modes are not the current product test entry point. Use
`tools/project.py test-tools` to exercise the current CLI against the corpus.
