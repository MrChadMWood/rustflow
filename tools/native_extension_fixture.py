"""Read the explicitly supplied, byte-exact historical A06 fixture pair."""

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import stat

WHEEL_ENV = "RUSTFLOW_PREPARED_NATIVE_WHEEL"
PROVENANCE_ENV = "RUSTFLOW_PREPARED_NATIVE_PROVENANCE"
WHEEL = "markupsafe-3.0.3-cp313-cp313-manylinux_2_17_x86_64.whl"
DIGEST = "d8d45dcce026b21af800228fed75a595d6a28c1cf150eea32d463f0e676b4899"
PROVENANCE_DIGEST = "89b4338160b4593d659401d4f7938c997d0d537dc6c6faacbf10b7479fc25981"
RECORD_DIGEST = "01e310fc3c5550f079c1ad6448205ba38867e8bb1fc6e7a5191198881dee64a9"
CLASSIFICATION = "LOCAL_DERIVATIVE_WHEEL_NOT_ORIGINAL_UPSTREAM_ZIP"


@dataclass(frozen=True)
class NativeFixtureInput:
    variable: str
    path: Path
    sha256: str
    data: bytes

    def receipt_record(self):
        return dict(path=str(self.path), sha256=self.sha256, size_bytes=len(self.data))

    def drift_error(self):
        try:
            if not stat.S_ISREG(self.path.stat().st_mode):
                return f"EXPLICIT_INPUT_UNREADABLE:{self.variable}"
            with self.path.open("rb") as stream:
                if stream.read(len(self.data) + 1) != self.data:
                    return f"EXPLICIT_INPUT_CHANGED:{self.variable}"
        except FileNotFoundError:
            return f"EXPLICIT_INPUT_MISSING:{self.variable}"
        except OSError:
            return f"EXPLICIT_INPUT_UNREADABLE:{self.variable}"
        return None


def _read_exact(variable, path, digest):
    if not path.is_file():
        raise ValueError(f"{variable} is not a file: {path}")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError(f"{variable} SHA-256 mismatch: {path}")
    return NativeFixtureInput(variable, path, digest, raw)


def load_native_fixture(environ):
    if not environ.get(WHEEL_ENV) or not environ.get(PROVENANCE_ENV):
        raise ValueError(
            f"Set both {WHEEL_ENV} and {PROVENANCE_ENV} to the exact historical A06 fixture pair"
        )
    wheel = Path(environ[WHEEL_ENV]).absolute()
    provenance_path = Path(environ[PROVENANCE_ENV]).absolute()
    if wheel.name != WHEEL:
        raise ValueError(f"{WHEEL_ENV} must name {WHEEL}")
    wheel_input = _read_exact(WHEEL_ENV, wheel, DIGEST)
    provenance_input = _read_exact(PROVENANCE_ENV, provenance_path, PROVENANCE_DIGEST)
    provenance = json.loads(provenance_input.data)
    if (
        provenance["classification"] != CLASSIFICATION
        or provenance["original_record_sha256"] != RECORD_DIGEST
        or provenance["wheel_sha256"] != DIGEST
    ):
        raise ValueError("Historical A06 provenance does not match the fixture")
    return (wheel_input, provenance_input), provenance
