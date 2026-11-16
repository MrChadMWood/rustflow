"""Real SQLite fixture transactions with deterministic descriptor cleanup."""
from contextlib import contextmanager
import sqlite3


@contextmanager
def database(*args, **kwargs):
    connection = sqlite3.connect(*args, **kwargs)
    try:
        # sqlite3's own context commits/rolls back but does not close the handle.
        with connection:
            yield connection
    finally:
        connection.close()
