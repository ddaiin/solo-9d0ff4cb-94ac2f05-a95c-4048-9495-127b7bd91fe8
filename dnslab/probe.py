"""Tiny stdlib-only DNS probe used by the Docker Compose demo.

    python -m dnslab.probe [--server 127.0.0.1] [--port 5353] [--timeout 2] [NAME [TYPE]]

Prints the rcode and A records; exits 0 only when the server answered a
NOERROR A query, 1 when it answered something else, 2 on timeout.
"""

from __future__ import annotations

import argparse
import socket
import struct
import sys

from dnslab import dnsproto

TYPES = {"A": dnsproto.QTYPE_A, "SOA": dnsproto.QTYPE_SOA, "ANY": dnsproto.QTYPE_ANY}


def query(server: str, port: int, name: str, qtype: int, timeout: float) -> dict:
    xid = 0x4242
    packet = (
        struct.pack("!HHHHHH", xid, 0x0100, 1, 0, 0, 0)
        + dnsproto.encode_name(name)
        + struct.pack("!HH", qtype, 1)
    )
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(packet, (server, port))
        data, _ = sock.recvfrom(4096)
    finally:
        sock.close()
    if len(data) < 12 or struct.unpack("!H", data[:2])[0] != xid:
        raise RuntimeError("unexpected reply")
    _xid, flags, qd, an, ns, _ar = struct.unpack("!HHHHHH", data[:12])
    off = 12
    for _ in range(qd):
        _, off = dnsproto.parse_name(data, off)
        off += 4
    values = []
    for count, section in ((an, "answer"), (ns, "authority")):
        for _ in range(count):
            rname, off = dnsproto.parse_name(data, off)
            rtype, _cls, ttl, rdlen = struct.unpack("!HHIH", data[off:off + 10])
            off += 10
            rdata = data[off:off + rdlen]
            off += rdlen
            if rtype == dnsproto.QTYPE_A:
                values.append(f"{section} {rname} A {'.'.join(map(str, rdata))} ttl={ttl}")
            elif rtype == dnsproto.QTYPE_SOA:
                serial = struct.unpack("!I", rdata[rdlen - 20:rdlen - 16])[0]
                values.append(f"{section} {rname} SOA serial={serial}")
            else:
                values.append(f"{section} {rname} type={rtype}")
    return {"rcode": flags & 0xF, "aa": bool(flags & dnsproto.FLAG_AA), "values": values}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", nargs="?", default="lab.test")
    parser.add_argument("qtype", nargs="?", default="SOA", choices=sorted(TYPES))
    parser.add_argument("--server", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5353)
    parser.add_argument("--timeout", type=float, default=2.0)
    args = parser.parse_args(argv)
    try:
        result = query(args.server, args.port, args.name, TYPES[args.qtype], args.timeout)
    except (socket.timeout, TimeoutError):
        print(f"{args.server}:{args.port} {args.name} {args.qtype}: TIMEOUT (no answer)")
        return 2
    except Exception as exc:
        print(f"{args.server}:{args.port} {args.name} {args.qtype}: ERROR {exc}")
        return 2
    rcode = result["rcode"]
    print(f"{args.server}:{args.port} {args.name} {args.qtype}: rcode={rcode}"
          + ("" if not result["values"] else " | " + "; ".join(result["values"])))
    return 0 if rcode == dnsproto.RCODE_NOERROR else 1


if __name__ == "__main__":
    sys.exit(main())
