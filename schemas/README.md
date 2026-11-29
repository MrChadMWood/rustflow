# Schema status during initial-release development

These files describe the existing implementation's records and candidate
interfaces. The adopted r3.2 target is in `docs/architecture/initial-release.md`;
schema presence does not mean that target behavior is implemented.

Revise schemas and their producers/consumers/tests together under the current
R32 task. The first release does not require compatibility with prior development
formats or migration documentation. Retain explicit version/integrity checks and
honest unsupported-input errors. Provenance records identify original bytes;
do not change a source schema without updating its real consumers and provenance.
