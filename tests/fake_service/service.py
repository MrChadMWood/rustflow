"""Controllable local-only service with an independent durable operation ledger."""
import argparse
import json
import os
import sqlite3
from http.server import BaseHTTPRequestHandler, HTTPServer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("ledger")
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    connection = sqlite3.connect(args.ledger)
    connection.execute("PRAGMA synchronous=FULL")
    connection.execute("CREATE TABLE IF NOT EXISTS operations(account TEXT, key TEXT, destination TEXT, arguments TEXT, state TEXT, PRIMARY KEY(account,key))")
    connection.execute("CREATE TABLE IF NOT EXISTS requests(body TEXT NOT NULL)")
    connection.execute("CREATE TABLE IF NOT EXISTS commits(sequence INTEGER PRIMARY KEY, account TEXT, key TEXT, destination TEXT, arguments TEXT)")
    connection.commit()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            expected = os.environ.get("EFFECT_EXPECTED_TOKEN")
            if expected is not None and self.headers.get("Authorization") != "Bearer " + expected:
                self.send_error(403)
                return
            size = int(self.headers.get("Content-Length", "0"))
            if size <= 0 or size > 65536:
                self.send_error(413)
                return
            body = json.loads(self.rfile.read(size))
            encoded = json.dumps(body["arguments"], sort_keys=True, separators=(",", ":"))
            row = connection.execute("SELECT destination,arguments,state FROM operations WHERE account=? AND key=?", (body["account"], body["key"])).fetchone()
            if self.path == "/expire":
                connection.execute("DELETE FROM operations WHERE account=? AND key=?", (body["account"], body["key"]))
                connection.commit()
                state = "EXPIRED"
            elif self.path in ("/reconcile", "/reconcile-ledger"):
                commits = connection.execute("SELECT destination,arguments FROM commits WHERE account=? AND key=?", (body["account"], body["key"])).fetchall()
                if (row and row[:2] != (body["destination"], encoded)) or any(commit != (body["destination"], encoded) for commit in commits):
                    self.send_error(409)
                    return
                # Dedup memory absence proves neither non-application nor absence
                # of an older commit. The separate ledger query explicitly uses
                # retained exact-subject commit evidence instead of dedup memory.
                state = row[2] if row else "CONFIRMED_APPLIED" if self.path == "/reconcile-ledger" and commits else "UNKNOWN"
            else:
                connection.execute("INSERT INTO requests VALUES(?)", (json.dumps(body),))
                if row and row[:2] != (body["destination"], encoded):
                    connection.commit()
                    self.send_error(409)
                    return
                state = "CONFIRMED_NOT_APPLIED" if body["mode"] == "failure" else "CONFIRMED_APPLIED"
                if row:
                    state = row[2]
                else:
                    connection.execute("INSERT INTO operations VALUES(?,?,?,?,?)", (body["account"], body["key"], body["destination"], encoded, state))
                    if state == "CONFIRMED_APPLIED":
                        connection.execute("INSERT INTO commits(account,key,destination,arguments) VALUES(?,?,?,?)", (body["account"], body["key"], body["destination"], encoded))
                connection.commit()
                if body["mode"] == "lost":
                    self.close_connection = True
                    return
            reply = json.dumps({"state": state}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    server = HTTPServer(("127.0.0.1", args.port), Handler)
    print(json.dumps({"port": server.server_port}), flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()
        connection.close()


if __name__ == "__main__":
    main()
