# Release notes

No release of RustFlow has been published yet, so there are no release
notes. This page will list each release, with what changed, once the first
one is out.

## The Alpha Preview

What you can use today is the Alpha Preview: the wheels you
[build from source](../learn/install.md#build-the-wheel-from-source). It is
meant for evaluation:

- Interfaces, command output and stored formats can change between builds,
  with no upgrade path. Keep only data you can recreate in an Alpha Preview
  store.
- A wheel built from source reports its version as
  `0.1.0.dev0+g` followed by the source commit, for example
  `RustFlow 0.1.0.dev0+gf8a20e2abc10…` from `rflow --version`. The commit
  is the way to tell two builds apart.
- [Feature status](../reference/feature-status.md) says which features are
  available, which run on an earlier implementation and which are planned.

## When a release is published

Each release will carry prebuilt wheels, the exact source they were built
from and their checksums, on the
[releases page](https://github.com/MrChadMWood/rustflow/releases).
[Install](../learn/install.md#install-a-prebuilt-wheel) describes those
files and how to check them.

## Related

- [Trade-offs and when not to use RustFlow](../concepts/trade-offs.md#limits-of-the-alpha-preview)
- [Licence and notices](licence.md)
