# connect.py <role> <token> <sql> : what a client that sends this token gets
import os
import socket
import ssl
import struct
import sys

role, token, sql = sys.argv[1:]
host, authority = os.environ.get("HOST", "boutique-db-rw.boutique.svc"), os.environ.get("AUTHORITY")
raw = socket.create_connection((host, 5432), 10)
raw.sendall(struct.pack("!ii", 8, 80877103))
assert raw.recv(1) == b"S"
context = ssl.create_default_context(cafile=authority)
if not authority:
    context.check_hostname, context.verify_mode = False, ssl.CERT_NONE
try:
    server = context.wrap_socket(raw, server_hostname=host).makefile("rwb")
except ssl.SSLCertVerificationError as error:
    sys.exit(print(error.verify_message))


def send(kind, body):
    server.write(kind + struct.pack("!i", len(body) + 4) + body)
    server.flush()


send(b"", struct.pack("!i", 196608) + f"user\0{role}\0database\0app\0\0".encode())
while head := server.read(5):
    kind, body = head[:1], server.read(struct.unpack("!i", head[1:])[0] - 4)
    if kind == b"R" and body[:4] == struct.pack("!i", 10):
        first = f"n,,\1auth=Bearer {token}\1\1".encode()
        send(b"p", b"OAUTHBEARER\0" + struct.pack("!i", len(first)) + first)
    elif kind == b"R" and body[:4] == struct.pack("!i", 11):
        send(b"p", b"\1")
    elif kind == b"D":
        print(body[6:].decode())
    elif kind == b"E":
        print(next(field[1:] for field in body.decode().split("\0") if field[:1] == "M"))
    elif kind == b"Z":
        if not sql:
            break
        send(b"Q", sql.encode() + b"\0")
        sql = None
