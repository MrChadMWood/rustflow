"""Closed Linux/CPython prepared-extension loading, never environment discovery."""

import fcntl
import hashlib
import importlib.machinery
import importlib.util
import os
import struct

_PROCESS_IMAGE: str | None = None
_BACKINGS: dict[tuple[str, str], int] = {}
_ALLOWED_LIBRARIES = {
    "libc.so.6",
    "libpthread.so.0",
    "libm.so.6",
    "libdl.so.2",
    "librt.so.1",
}


def validate_elf(data: bytes, name: str) -> None:
    """Admit the finite ELF64-LE x86-64 platform-library-only dependency subset.

    This inspects bytes without loading them. It supplies no code trust guarantee;
    the selected native interpreter/platform libraries remain prepared inputs.
    """

    def require(condition):
        if not condition:
            raise ValueError("UNSUPPORTED_PREPARED_NATIVE_IMAGE")

    require(type(data) is bytes and 64 <= len(data) <= 1048576)
    require(data[:7] == b"\x7fELF\x02\x01\x01")
    require(struct.unpack_from("<HHI", data, 16) == (3, 62, 1))
    offset = struct.unpack_from("<Q", data, 40)[0]
    entry_size, count = struct.unpack_from("<HH", data, 58)
    require(entry_size == 64 and 0 < count <= len(data) // 64)
    require(offset <= len(data) and count * 64 <= len(data) - offset)
    sections = [
        struct.unpack_from("<IIQQQQIIQQ", data, offset + i * 64) for i in range(count)
    ]
    phoff = struct.unpack_from("<Q", data, 32)[0]
    phsize, phcount = struct.unpack_from("<HH", data, 54)
    require(phsize == 56 and 0 < phcount <= len(data) // 56)
    require(phoff <= len(data) and phcount * 56 <= len(data) - phoff)
    programs = [
        struct.unpack_from("<IIQQQQQQ", data, phoff + i * 56) for i in range(phcount)
    ]
    loads = [program for program in programs if program[0] == 1]
    require(bool(loads))
    page = os.sysconf("SC_PAGE_SIZE")
    require(page == 4096)
    mapped_pages: list[tuple[int, int]] = []
    for load in loads:
        require(
            0 < load[5] <= load[6]
            and load[2] <= len(data)
            and load[5] <= len(data) - load[2]
            and load[7] == page
            and load[2] % page == load[3] % page
            and load[3] + load[6] < 1 << 64
        )
        # glibc maps whole pages and zero-fills the memory tail. A partial second
        # LOAD must not replace/zero metadata whose full-range mapping passed.
        first = load[3] // page * page
        last = (load[3] + load[6] + page - 1) // page * page
        require(all(last <= begin or first >= end for begin, end in mapped_pages))
        mapped_pages.append((first, last))

    def mapped(address, length):
        matches = [
            load[2] + address - load[3]
            for load in loads
            if load[3] <= address
            and address - load[3] <= load[5]
            and length <= load[5] - (address - load[3])
        ]
        require(len(matches) == 1)
        return matches[0]

    dynamics = [program for program in programs if program[0] == 2]
    require(len(dynamics) == 1)
    dynamic = dynamics[0]
    require(dynamic[5] % 16 == 0 and dynamic[5] > 0)
    require(mapped(dynamic[3], dynamic[5]) == dynamic[2])
    dynamic_sections = [section for section in sections if section[1] == 6]
    symbol_sections = [section for section in sections if section[1] == 11]
    require(len(dynamic_sections) == len(symbol_sections) == 1)
    dynamic_section, symbol_section = dynamic_sections[0], symbol_sections[0]
    require(
        (dynamic_section[3], dynamic_section[4], dynamic_section[5])
        == (dynamic[3], dynamic[2], dynamic[5])
    )

    def section_bytes(section):
        begin, length = section[4:6]
        require(begin <= len(data) and length <= len(data) - begin)
        return data[begin : begin + length]

    def strings(section):
        require(section[6] < len(sections))
        table = sections[section[6]]
        require(table[1] == 3)
        return section_bytes(table)

    def text(table, index):
        require(index < len(table))
        end = table.find(b"\0", index)
        require(end >= index)
        return table[index:end].decode("ascii")

    initializer = "PyInit_" + name.rsplit(".", 1)[-1]
    tags: dict[int, list[int]] = {}
    for index in range(dynamic[2], dynamic[2] + dynamic[5], 16):
        tag, value = struct.unpack_from("<qQ", data, index)
        if tag == 0:
            break
        # Search/preload/audit/filter forms are outside the supported subset.
        require(
            tag
            not in (15, 29, 0x7FFFFFFD, 0x7FFFFFFF, 0x6FFFFEFA, 0x6FFFFEFB, 0x6FFFFEFC)
        )
        tags.setdefault(tag, []).append(value)
    else:
        raise ValueError("UNSUPPORTED_PREPARED_NATIVE_IMAGE")
    for tag in (5, 6, 10, 11):
        require(len(tags.get(tag, [])) == 1)
    require(tags[11][0] == 24 and symbol_section[9] == 24)
    require(symbol_section[6] < len(sections))
    string_section = sections[symbol_section[6]]
    require(dynamic_section[6] == symbol_section[6] and string_section[1] == 3)
    require((string_section[3], string_section[5]) == (tags[5][0], tags[10][0]))
    require(symbol_section[3] == tags[6][0])
    require(mapped(tags[5][0], tags[10][0]) == string_section[4])
    require(mapped(tags[6][0], symbol_section[5]) == symbol_section[4])
    runtime_strings = section_bytes(string_section)
    for dependency in tags.get(1, []):
        require(text(runtime_strings, dependency) in _ALLOWED_LIBRARIES)
    found = False
    for section in sections:
        if section[1] not in (6, 11):
            continue
        content, table = section_bytes(section), strings(section)
        size = 16 if section[1] == 6 else 24
        require(section[9] == size and len(content) % size == 0)
        for index in range(0, len(content), size):
            if section[1] == 6:
                tag, value = struct.unpack_from("<qQ", content, index)
                require(tag not in (15, 29))  # RPATH/RUNPATH would broaden lookup.
                if tag == 1:
                    require(text(table, value) in _ALLOWED_LIBRARIES)
            else:
                symbol, info, visibility, defined, _, _ = struct.unpack_from(
                    "<IBBHQQ", content, index
                )
                if (
                    text(table, symbol) == initializer
                    and defined
                    and info == 0x12
                    and visibility == 0
                ):
                    found = True
    require(found)


class NativeFinder:
    """Resolve exact declared names through Python's standard extension loader."""

    def __init__(
        self, image_id: str, extensions: list[dict[str, str]], members: dict[str, bytes]
    ) -> None:
        global _PROCESS_IMAGE
        if _PROCESS_IMAGE is not None and _PROCESS_IMAGE != image_id:
            raise ValueError("PREPARED_NATIVE_REPLACEMENT_REFUSED")
        _PROCESS_IMAGE = image_id
        self.image_id = image_id
        self.extensions = {item["name"]: item for item in extensions}
        self.members = members

    def find_spec(
        self, fullname: str, path: object = None, target: object = None
    ) -> importlib.machinery.ModuleSpec | None:
        item = self.extensions.get(fullname)
        if item is None:
            return None
        key = (self.image_id, fullname)
        if key not in _BACKINGS:
            data = self.members[item["path"]]
            descriptor = os.memfd_create(
                "rustflow-native-" + fullname, os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING
            )
            try:
                offset = 0
                while offset < len(data):
                    written = os.write(descriptor, data[offset : offset + 65536])
                    if written <= 0:
                        raise OSError("PREPARED_NATIVE_WRITE_FAILED")
                    offset += written
                fcntl.fcntl(
                    descriptor, 1033, 0x0F
                )  # Linux F_ADD_SEALS, all four seals.
                if fcntl.fcntl(descriptor, 1034) & 0x0F != 0x0F:
                    raise ValueError("PREPARED_NATIVE_SEALS_REQUIRED")
                if (
                    "sha256:"
                    + hashlib.sha256(os.pread(descriptor, len(data), 0)).hexdigest()
                    != item["digest"]
                ):
                    raise ValueError("PREPARED_NATIVE_IMAGE_MISMATCH")
            except BaseException:
                os.close(descriptor)
                raise
            # dlopen/CPython cache the pathname. Retain this fd even on loading
            # failure: no unload/replacement promise. Kernel process exit owns
            # cleanup, and the native controller preadmits all declared backings.
            _BACKINGS[key] = descriptor
        filename = "/proc/self/fd/" + str(_BACKINGS[key])
        loader = importlib.machinery.ExtensionFileLoader(fullname, filename)
        return importlib.util.spec_from_file_location(fullname, filename, loader=loader)
