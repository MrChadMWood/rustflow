# Licence and notices

RustFlow's own code is licensed under the GNU Affero General Public
License, version 3 or (at your option) any later version. Its SPDX
expression is `AGPL-3.0-or-later`. It is provided without warranty, as
that licence describes.

## What the licence means for you

This summary is not legal advice; the licence text is what applies.

- You may run, study, change and share RustFlow.
- If you distribute RustFlow, changed or not, you give the recipients its
  source under the same licence.
- If you change RustFlow and let people use your changed version over a
  network, you offer them the source of your changed version.

## Third-party code

Third-party code keeps its own licence and attribution:

- The engine is compiled with Rust libraries under permissive licences
  such as MIT and Apache-2.0. Each library's licence text is in the
  wheel.
- The YAML parser is a modified copy of the Saphyr parser, offered under
  MIT or Apache-2.0, with a notice of the modifications.
- The `rflow-ui` wheel lists the code it bundles in
  `THIRD_PARTY_NOTICES.md`.

## Where the texts are

| File | In the source | In an installed wheel |
| --- | --- | --- |
| The licence | `LICENSE` | `rflow-VERSION.dist-info/licenses/LICENSE` |
| The source and licensing notice | `NOTICE.md` | `rflow-VERSION.dist-info/licenses/NOTICE.md` |
| Rust library licences | - | `rflow-VERSION.dist-info/licenses/crates/` |
| The Saphyr parser's licence and modification notice | `third_party/` | `rflow-VERSION.dist-info/licenses/third_party/` |
| The web UI's bundled code | - | `rflow_ui/THIRD_PARTY_NOTICES.md` |

The wheel's metadata names the licence as `License-Expression:
AGPL-3.0-or-later` and lists every licence file. To read them from an
installed environment:

```sh
python -c "import importlib.metadata as m; print(m.metadata('rflow')['License-Expression'])"
python -c "import importlib.metadata as m; print(*m.metadata('rflow').get_all('License-File'), sep='\n')"
```

The [source repository](https://github.com/MrChadMWood/rustflow) holds the
same files.

## Related

- [Release notes](release-notes.md)
- [Install](../learn/install.md)
