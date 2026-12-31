"""A lineage or history destination as installed journeys read it: a local
directory, or a key prefix of a MinIO bucket (``minio_fixture.Minio``).

Both offer the same view, every file or object by its relative name with
its bytes, and the edits a journey makes behind the product's back: remove
one, or write other bytes under a name. ``stamps`` names each file's write
(inode and modification time, or the object's ETag and LastModified), so a
journey can tell an object left in place from one written again. S3 reads
and writes go through the fixture's signed requests, never through the
product.
"""

import re
from pathlib import Path

_KEY = re.compile(rb"<Key>([^<]*)</Key>")
_CONTENTS = re.compile(rb"<Contents>(.*?)</Contents>", re.S)
_FIELD = re.compile(rb"<(Key|LastModified|ETag)>([^<]*)</")


class Directory:
    def __init__(self, path):
        self.path = Path(path)
        self.location = str(self.path)

    def exists(self):
        return self.path.exists()

    def files(self):
        """Every file under the directory, by relative path, with its bytes."""
        if not self.path.exists():
            return {}
        return {str(p.relative_to(self.path)): p.read_bytes()
                for p in sorted(self.path.rglob("*")) if p.is_file()}

    def stamps(self):
        """Every file's (inode, modification time in ns), by relative path."""
        if not self.path.exists():
            return {}
        return {str(p.relative_to(self.path)): (p.stat().st_ino, p.stat().st_mtime_ns)
                for p in sorted(self.path.rglob("*")) if p.is_file()}

    def remove(self, name):
        (self.path / name).unlink()

    def write(self, name, data):
        target = self.path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        target.chmod(0o600)

    def private(self):
        return (self.path.stat().st_mode & 0o777) == 0o700


class Prefix:
    """``s3://BUCKET/PREFIX`` on a fixture MinIO."""

    def __init__(self, minio, bucket, prefix):
        self.minio, self.bucket, self.prefix = minio, bucket, prefix.strip("/")
        self.location = f"s3://{bucket}/{self.prefix}"

    def _key(self, name):
        return f"{self.prefix}/{name}"

    def exists(self):
        return bool(self.files())

    def files(self):
        """Every object under the prefix, by name below it, with its bytes."""
        _, _, body = self.minio.request(
            "GET", f"/{self.bucket}?list-type=2&max-keys=1000&prefix={self.prefix}/")
        if b"<IsTruncated>true</IsTruncated>" in body:
            raise AssertionError("more objects than one listing page")
        out = {}
        for key in sorted(k.decode() for k in _KEY.findall(body)):
            _, _, data = self.minio.request("GET", f"/{self.bucket}/{key}")
            out[key.removeprefix(self.prefix + "/")] = data
        return out

    def stamps(self):
        """Every object's (ETag, LastModified), by name below the prefix."""
        _, _, body = self.minio.request(
            "GET", f"/{self.bucket}?list-type=2&max-keys=1000&prefix={self.prefix}/")
        if b"<IsTruncated>true</IsTruncated>" in body:
            raise AssertionError("more objects than one listing page")
        out = {}
        for entry in _CONTENTS.findall(body):
            fields = {k.decode(): v.decode() for k, v in _FIELD.findall(entry)}
            out[fields["Key"].removeprefix(self.prefix + "/")] = (fields["ETag"],
                                                                 fields["LastModified"])
        return out

    def remove(self, name):
        self.minio.request("DELETE", f"/{self.bucket}/{self._key(name)}")

    def write(self, name, data):
        self.minio.request("PUT", f"/{self.bucket}/{self._key(name)}", data)

    def private(self):
        return True
