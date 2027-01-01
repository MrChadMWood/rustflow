# Supported platforms

The systems RustFlow runs on, and what has been verified on each.
[Install](../learn/install.md) shows how to get the wheel.

## Operating system and CPU

| Platform | Wheel tag | Status |
| --- | --- | --- |
| Linux on x86-64, glibc 2.28 or newer | `py3-none-manylinux_2_28_x86_64` | Supported. The whole test suite runs on it. |
| Linux on ARM64 (aarch64), glibc 2.28 or newer | `py3-none-manylinux_2_28_aarch64` | Supported. Cross-built on x86-64 and statically checked by the test suite; the tutorial is run under QEMU user-mode emulation. Not yet run on ARM64 hardware, and the installed test suite runs on x86-64 only. A wheel built on an ARM64 host gets the same static checks. |
| Linux with musl, such as Alpine | none | Not supported. |
| macOS, Windows | none | Not supported. On macOS you can [build the wheels in a container](../learn/install.md#build-the-wheels-in-a-container) and run them in a Linux container or on a Linux machine. |

glibc 2.28 or newer covers Amazon Linux 2023, RHEL, Rocky Linux and
AlmaLinux 8 or newer, Debian 10 or newer, Ubuntu 20.04 or newer, and their
container images.

The wheel build refuses to package an engine that needs a newer glibc symbol
version, a library outside glibc, or the other architecture's loader.

## Verified distributions

| Distribution | CPU | Python | What runs |
| --- | --- | --- | --- |
| AlmaLinux 8 (glibc 2.28) | x86-64 | 3.11, 3.13, 3.14 | The tutorial |
| AlmaLinux 8 (glibc 2.28) | ARM64, emulated | 3.11, 3.13, 3.14 | The tutorial |
| Debian 13 | ARM64, emulated | 3.14 | The tutorial |
| The test host's Linux | x86-64 | 3.11 and 3.14; also 3.12 and 3.13 in the full test matrix | The test suite, from the installed wheel |

## Python

| Requirement | Value |
| --- | --- |
| Interpreter | CPython, standard (GIL-enabled) build |
| Versions | 3.11, 3.12, 3.13, 3.14 |
| Wheel metadata | `Requires-Python: >=3.11,<3.15` |
| Modules | `venv` and `pip` |
| Python dependencies | none; the `rflow-ui` wheel is optional |

One `rflow` wheel serves every supported Python version. Free-threaded
builds and other Python implementations are not supported.

## Stores

| Store | Versions | Notes |
| --- | --- | --- |
| SQLite | built into the wheel | Needs a local Linux filesystem (below). |
| PostgreSQL | 16 or newer | The test suite uses PostgreSQL 16.4. |
| S3-compatible object store | - | The test suite uses MinIO. |

## Filesystems for a SQLite store or an artifact root

| Filesystem | Status |
| --- | --- |
| btrfs, ext4, tmpfs, container overlayfs | Verified on x86-64 |
| tmpfs | Verified on ARM64 under emulation |
| xfs, f2fs, zfs, ramfs and other local filesystems | Accepted, not verified |
| NFS, SMB and CIFS, 9p, Ceph, AFS, Coda, NCP, Lustre, GPFS | Refused |
| FUSE filesystems | Refused |
| vfat, exFAT, NTFS | Refused |

Network and FUSE filesystems do not give SQLite's write-ahead log a coherent
shared-memory index or reliable locks; FAT-family and NTFS mounts lack the
owner, mode and link semantics the store relies on. On an accepted
filesystem, an operation the store needs that the filesystem lacks is refused
too, rather than done in a weaker way. Content on tmpfs or ramfs lasts only as long as the mount.

## Related

- [Install](../learn/install.md)
- [SQLite and PostgreSQL](../concepts/stores.md)
- [Trade-offs and when not to use RustFlow](../concepts/trade-offs.md)
