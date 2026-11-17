"""Controllable local-only service with an independent durable operation ledger."""
import argparse
import json
import sqlite3
from http.server import BaseHTTPRequestHandler, HTTPServer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("ledger")
    args = parser.parse_args()
    connection = sqlite3.connect(args.ledger)
    connection.execute("PRAGMA synchronous=FULL")
    connection.execute("CREATE TABLE operations(account TEXT, key TEXT, destination TEXT, arguments TEXT, state TEXT, PRIMARY KEY(account,key))")
    connection.execute("CREATE TABLE requests(body TEXT NOT NULL)")
    connection.execute("CREATE TABLE commits(sequence INTEGER PRIMARY KEY, account TEXT, key TEXT, destination TEXT, arguments TEXT)")
    connection.commit()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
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
            elif self.path == "/reconcile":
                state = row[2] if row else "CONFIRMED_NOT_APPLIED"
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

    server = HTTPServer(("127.0.0.1", 0), Handler)
    print(json.dumps({"port": server.server_port}), flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()
        connection.close()


if __name__ == "__main__":
    main()
