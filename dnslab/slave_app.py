"""Slave (secondary) authoritative node for the lab.test zone.

Pulls full zone snapshots from the master over HTTP and serves DNS over UDP.

Guarantees:
- atomic version switch: a snapshot is verified (shape + SHA-256), written to
  SQLite in a single transaction, and only then swapped into memory — clients
  never see a mix of old and new records, and every answer's records and SOA
  come from the same version;
- no rollback: a snapshot whose serial is not greater than the active one is
  rejected, so a late old version can never overwrite a newer one;
- survives master outages and own restarts: the last good version is kept in
  SQLite and reloaded on boot; if no version was ever synced, the node answers
  SERVFAIL (unavailable) instead of guessing.

UDP listen ports are managed at runtime through GET/POST /ports (available in
/docs). Each request carries the complete IPv4/UDP port list:

- the switch is serialized: concurrent requests are applied one at a time,
  each taking effect as its whole list, never a mixture;
- ports kept in the list are never rebound, so they answer throughout;
- new ports are bound first but stay muted until the whole batch is committed
  (all binds done + config persisted), then start answering;
- removed ports stop answering and are closed;
- if any new port cannot be bound or the config cannot be persisted, every
  port bound by that request is closed and the previous list keeps serving;
- the last committed list is stored next to the database (PORTS_FILE) and
  reloaded on restart; a node that never had its list changed keeps using the
  single DNS_PORT bootstrap.
"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import logging
import os
import socket
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, closing
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from dnslab import dnsproto

logger = logging.getLogger("dnslab.slave")

ZONE = "lab.test"
DB_PATH = os.environ.get("SLAVE_DB", "/data/slave.db")
MASTER_URL = os.environ.get("MASTER_URL", "http://master:8000").rstrip("/")
DNS_HOST = os.environ.get("DNS_HOST", "0.0.0.0")
DNS_PORT = int(os.environ.get("DNS_PORT", "5353"))
PORTS_FILE = os.environ.get("PORTS_FILE") or f"{DB_PATH}.ports.json"
SYNC_INTERVAL = float(os.environ.get("SYNC_INTERVAL", "0"))  # seconds; 0 = manual only
FETCH_TIMEOUT = float(os.environ.get("FETCH_TIMEOUT", "10"))

SOA_TIMERS = {"refresh": 7200, "retry": 3600, "expire": 1209600, "minimum": 300}


class ZoneData:
    """One immutable, internally consistent zone version."""

    __slots__ = ("serial", "soa", "records")

    def __init__(self, serial: int, soa: dict, records: dict):
        self.serial = serial
        self.soa = soa
        self.records = records  # {fqdn: (ip, ttl)}


class SlaveState:
    def __init__(self) -> None:
        self.zone: Optional[ZoneData] = None  # swapped atomically
        self.sync_lock = asyncio.Lock()
        self.last_attempt: Optional[str] = None
        self.last_success: Optional[str] = None
        self.last_error: Optional[str] = None
        self.last_source: Optional[str] = None
        # UDP listen ports: `ports` is the committed list, `transports` holds
        # one live protocol per committed port.
        self.ports: list[int] = []
        self.transports: dict[int, "DnsProtocol"] = {}
        self.ports_updated_at: Optional[str] = None
        self.ports_source: str = "default"  # default | persisted | /ports
        self.ports_warning: Optional[str] = None
        self.port_lock = asyncio.Lock()  # serializes whole-list switches


state = SlaveState()
_apply_lock = threading.Lock()  # serializes check+commit+swap


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


# --------------------------------------------------------------------------
# persistence
# --------------------------------------------------------------------------

def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    directory = os.path.dirname(DB_PATH)
    if directory:
        os.makedirs(directory, exist_ok=True)
    with closing(connect()) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta(
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS records(
                name TEXT PRIMARY KEY,
                ip   TEXT NOT NULL,
                ttl  INTEGER NOT NULL
            );
            """
        )
        conn.commit()


def load_persisted() -> Optional[ZoneData]:
    """Rebuild the last successfully synced version from SQLite, if any."""
    with closing(connect()) as conn:
        row = conn.execute("SELECT value FROM meta WHERE key='snapshot'").fetchone()
    if row is None:
        return None
    try:
        snap = json.loads(row["value"])
        verify_snapshot(snap)
        return _zone_from_snapshot(snap)
    except Exception:
        # Corrupt local state: better to report unavailable than serve junk.
        return None


def _zone_from_snapshot(snap: dict) -> ZoneData:
    records = {r["name"]: (r["ip"], int(r["ttl"])) for r in snap["records"]}
    return ZoneData(snap["serial"], dict(snap["soa"]), records)


# --------------------------------------------------------------------------
# snapshot verification + atomic apply
# --------------------------------------------------------------------------

def verify_snapshot(snap: dict) -> None:
    if not isinstance(snap, dict):
        raise ValueError("snapshot is not an object")
    for key in ("zone", "serial", "soa", "records", "sha256"):
        if key not in snap:
            raise ValueError(f"snapshot missing {key!r}")
    if snap["zone"] != ZONE:
        raise ValueError(f"snapshot is for zone {snap['zone']!r}, not {ZONE!r}")
    if not isinstance(snap["serial"], int) or snap["serial"] < 1:
        raise ValueError("bad serial")
    payload = {k: snap[k] for k in ("zone", "serial", "soa", "records")}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    if digest != snap["sha256"]:
        raise ValueError("sha256 mismatch")
    soa = snap["soa"]
    if not isinstance(soa, dict) or soa.get("serial") != snap["serial"]:
        raise ValueError("SOA serial does not match zone serial")
    if not isinstance(snap["records"], list):
        raise ValueError("records is not a list")
    for r in snap["records"]:
        name = str(r["name"]).rstrip(".").lower()
        if name != ZONE and not name.endswith("." + ZONE):
            raise ValueError(f"record {name!r} outside zone")
        ipaddress.IPv4Address(r["ip"])  # raises on junk
        ttl = int(r["ttl"])
        if not (0 <= ttl <= 2**31 - 1):
            raise ValueError(f"bad ttl {ttl}")


def apply_snapshot(snap: dict) -> tuple[bool, str]:
    """Apply a verified snapshot iff it is strictly newer than the active one.

    The new version is committed to SQLite first; the in-memory pointer is
    swapped only after the commit succeeds, so a crash can never leave memory
    ahead of durable state.
    """
    new_serial = snap["serial"]
    with _apply_lock:
        current = state.zone
        if current is not None and new_serial <= current.serial:
            return False, (
                f"stale: offered serial {new_serial} <= current {current.serial}"
            )
        zone = _zone_from_snapshot(snap)
        raw = json.dumps(snap, sort_keys=True)
        with closing(connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DELETE FROM records")
            conn.executemany(
                "INSERT INTO records(name, ip, ttl) VALUES (?, ?, ?)",
                [(n, ip, ttl) for n, (ip, ttl) in sorted(zone.records.items())],
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('serial', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(new_serial),),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('snapshot', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (raw,),
            )
            conn.commit()
        state.zone = zone  # atomic swap, after durable commit
    return True, f"applied serial {new_serial} ({len(zone.records)} records)"


# --------------------------------------------------------------------------
# sync
# --------------------------------------------------------------------------

class SyncRequest(BaseModel):
    serial: Optional[int] = None  # pull a specific version instead of latest
    url: Optional[str] = None     # override source URL (default: master's snapshot)


async def do_sync(req: SyncRequest) -> dict:
    url = req.url or f"{MASTER_URL}/zone/snapshot"
    if req.serial is not None:
        url += ("&" if "?" in url else "?") + f"serial={req.serial}"
    async with state.sync_lock:
        state.last_attempt = _now()
        state.last_source = url
        try:
            async with httpx.AsyncClient(timeout=FETCH_TIMEOUT) as client:
                resp = await client.get(url)
        except Exception as exc:  # includes mid-stream disconnects
            state.last_error = f"fetch failed: {exc}"
            raise HTTPException(502, state.last_error)
        if resp.status_code != 200:
            state.last_error = f"master returned HTTP {resp.status_code}"
            raise HTTPException(502, state.last_error)
        try:
            snap = json.loads(resp.content)
            verify_snapshot(snap)
        except Exception as exc:
            state.last_error = f"snapshot rejected: {exc}"
            raise HTTPException(502, state.last_error)
        applied, message = apply_snapshot(snap)
        if applied:
            state.last_success = _now()
            state.last_error = None
        return {
            "applied": applied,
            "reason": message,
            "serial": state.zone.serial if state.zone else None,
            "source": url,
        }


async def _poll_loop() -> None:
    while True:
        await asyncio.sleep(SYNC_INTERVAL)
        try:
            await do_sync(SyncRequest())
        except HTTPException:
            pass  # already recorded in state.last_error
        except Exception as exc:
            state.last_error = f"poll failed: {exc}"


# --------------------------------------------------------------------------
# UDP listen ports
# --------------------------------------------------------------------------

def _validate_ports(ports: list[int]) -> list[int]:
    """The requested list must be a non-empty set of distinct UDP ports."""
    if not ports:
        raise ValueError("port list must not be empty")
    seen = set()
    for port in ports:
        if not isinstance(port, int) or not (1 <= port <= 65535):
            raise ValueError(f"port {port!r} out of range 1..65535")
        if port in seen:
            raise ValueError(f"duplicate port {port}")
        seen.add(port)
    return sorted(ports)


def _checked_ports(ports: list[int]) -> list[int]:
    try:
        return _validate_ports(ports)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


def _read_ports_file() -> Optional[tuple[list[int], Optional[str]]]:
    """Read the last committed list. Missing file means "never switched"."""
    try:
        with open(PORTS_FILE, encoding="utf-8") as fh:
            data = json.load(fh)
        ports = data["ports"]
        if not isinstance(ports, list) or not ports:
            raise ValueError("empty port list")
        updated_at = data.get("updated_at")
        return _validate_ports([int(p) for p in ports]), (
            updated_at if isinstance(updated_at, str) else None
        )
    except FileNotFoundError:
        return None
    except Exception as exc:
        state.ports_warning = f"ignoring unreadable port config {PORTS_FILE}: {exc}"
        logger.warning(state.ports_warning)
        return None


def _write_ports_file(ports: list[int]) -> None:
    """Durably replace the port config (atomic rename, fsync before rename)."""
    directory = os.path.dirname(PORTS_FILE) or "."
    os.makedirs(directory, exist_ok=True)
    tmp = f"{PORTS_FILE}.tmp.{os.getpid()}.{threading.get_ident()}"
    payload = json.dumps({"ports": ports, "updated_at": _now()}, sort_keys=True)
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, PORTS_FILE)
        try:
            dir_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass  # best effort; the rename itself is already atomic
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


async def _bind(port: int, muted: bool) -> DnsProtocol:
    """Bind one IPv4 UDP socket. Raises OSError if the port is unavailable."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    try:
        sock.bind((DNS_HOST, port))  # no SO_REUSEADDR: occupancy must surface
        transport, protocol = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: DnsProtocol(port, muted=muted), sock=sock
        )
    except BaseException:
        sock.close()
        raise
    protocol.transport = transport
    return protocol


async def start_listeners() -> None:
    """Bind the committed list (persisted, else the DNS_PORT default)."""
    configured = _read_ports_file()
    if configured is None:
        ports, updated_at = [DNS_PORT], None
        source = "default"
    else:
        (ports, updated_at), source = configured, "persisted"
    state.ports_source = source
    state.ports_updated_at = updated_at
    state.ports = []
    failed: list[str] = []
    for port in ports:
        try:
            protocol = await _bind(port, muted=False)
        except OSError as exc:
            failed.append(f"{port}: {exc}")
            continue
        state.transports[port] = protocol
        state.ports.append(port)
    if not state.ports:
        # Nothing at all could be bound: refuse to run a node that cannot answer.
        raise RuntimeError(
            f"could not bind any UDP port from {ports}: {'; '.join(failed)}"
        )
    if failed:
        state.ports_warning = "could not bind configured ports: " + "; ".join(failed)
        logger.warning(state.ports_warning)
    logger.info("DNS listening on UDP %s (source=%s)", state.ports, source)


async def switch_ports(requested: list[int]) -> dict:
    """Apply the complete port list as one batch.

    New ports are bound first but stay muted so they only answer after the
    whole batch (all binds + durable config) has succeeded. Kept ports are
    untouched; removed ports are closed only after the commit. Any bind or
    persistence failure closes every port bound by this request, leaving the
    previous list serving unchanged.
    """
    requested = _checked_ports(requested)
    async with state.port_lock:
        current = list(state.ports)
        if requested == current:
            return {
                "applied": False,
                "reason": "unchanged",
                "ports": current,
                "added": [],
                "removed": [],
            }
        to_add = [p for p in requested if p not in current]
        to_remove = [p for p in current if p not in requested]
        newly_bound: list[DnsProtocol] = []
        try:
            for port in to_add:
                try:
                    newly_bound.append(await _bind(port, muted=True))
                except OSError as exc:
                    raise HTTPException(
                        409, f"cannot listen on UDP port {port}: {exc}"
                    ) from exc
            try:
                # fsync can block; keep the UDP loops responsive during the
                # window where new ports are bound but still muted.
                await asyncio.to_thread(_write_ports_file, requested)
            except Exception as exc:
                raise HTTPException(
                    500, f"cannot persist port list to {PORTS_FILE}: {exc}"
                ) from exc
        except BaseException:
            # Roll back this request only; the committed list keeps serving.
            for protocol in newly_bound:
                protocol.transport.close()
            raise
        # Commit point: from here on the new list is the effective one.
        for protocol in newly_bound:
            protocol.muted = False
            state.transports[protocol.port] = protocol
        for port in to_remove:
            state.transports.pop(port).transport.close()
        state.ports = requested
        state.ports_source = "/ports"
        state.ports_updated_at = _now()
        state.ports_warning = None
        logger.info(
            "DNS ports switched to UDP %s (added=%s removed=%s)",
            requested, to_add, to_remove,
        )
        return {
            "applied": True,
            "ports": requested,
            "added": to_add,
            "removed": to_remove,
        }


# --------------------------------------------------------------------------
# DNS over UDP
# --------------------------------------------------------------------------

def handle_query(data: bytes) -> Optional[bytes]:
    try:
        query = dnsproto.Query(data)
    except dnsproto.DnsError:
        return dnsproto.formerr(data)
    zone = state.zone  # one atomic read -> whole answer from one version
    return dnsproto.answer(query, zone, ZONE)


class DnsProtocol(asyncio.DatagramProtocol):
    def __init__(self, port: int, muted: bool = False):
        self.port = port
        self.transport = None
        self.muted = muted

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        if self.muted:
            return  # bound but not yet part of the effective list
        response = handle_query(data)
        if response is not None:
            self.transport.sendto(response, addr)

    def error_received(self, exc):
        pass


# --------------------------------------------------------------------------
# HTTP API
# --------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    persisted = load_persisted()
    if persisted is not None:
        state.zone = persisted
    await start_listeners()
    poller = asyncio.create_task(_poll_loop()) if SYNC_INTERVAL > 0 else None
    try:
        yield
    finally:
        for protocol in list(state.transports.values()):
            protocol.transport.close()
        state.transports.clear()
        if poller is not None:
            poller.cancel()


app = FastAPI(
    title="lab.test DNS slave",
    description="Pulls snapshots from the master and answers A/SOA/NXDOMAIN "
    "over UDP. Only complete, newer versions are applied.\n\n"
    "Listen ports are managed as a whole list under **POST /ports**.",
    version="1.1.0",
    lifespan=lifespan,
)


@app.get("/")
def root() -> dict:
    return {"service": "dns-slave", "zone": ZONE, "serial": state.zone.serial if state.zone else None}


@app.get("/status")
def status() -> dict:
    """Active version and sync health (the serial shown here is the one being served)."""
    zone = state.zone
    return {
        "serving": zone is not None,
        "serial": zone.serial if zone else None,
        "records": len(zone.records) if zone else 0,
        "zone": ZONE,
        "master_url": MASTER_URL,
        "dns_ports": list(state.ports),
        "dns_port_config": {
            "source": state.ports_source,
            "file": PORTS_FILE,
            "updated_at": state.ports_updated_at,
            "warning": state.ports_warning,
        },
        "last_sync_attempt": state.last_attempt,
        "last_sync_success": state.last_success,
        "last_error": state.last_error,
        "last_source": state.last_source,
    }


class PortList(BaseModel):
    ports: list[int] = Field(
        ...,
        description="完整的 IPv4 UDP 监听端口清单（非空、无重复）；本次提交后即为此清单",
        examples=[[5353, 5354]],
    )


@app.get("/ports", tags=["端口管理"])
def get_ports() -> dict:
    """The port list currently in effect."""
    return {
        "ports": list(state.ports),
        "source": state.ports_source,
        "updated_at": state.ports_updated_at,
        "warning": state.ports_warning,
    }


@app.post("/ports", tags=["端口管理"], summary="用完整清单切换 UDP 监听端口")
@app.put("/ports", tags=["端口管理"], include_in_schema=False)
async def put_ports(body: PortList) -> dict:
    """Replace the whole UDP listen-port list in one atomic switch.

    - ports already in the list keep answering uninterrupted;
    - new ports answer only after the whole batch has been committed;
    - removed ports stop answering (their sockets are closed);
    - if any new port is busy or the config cannot be written, the ports bound
      by this request are released and the previous list keeps serving (409/500).
    """
    return await switch_ports(body.ports)


@app.get("/zone")
def zone_dump() -> dict:
    """The version currently being served (503 if none)."""
    zone = state.zone
    if zone is None:
        raise HTTPException(503, "no version synced yet")
    return {
        "serial": zone.serial,
        "soa": zone.soa,
        "records": [
            {"name": n, "ip": ip, "ttl": ttl}
            for n, (ip, ttl) in sorted(zone.records.items())
        ],
    }


@app.post("/sync")
async def sync(req: Optional[SyncRequest] = None) -> dict:
    """Pull a snapshot from the master and apply it if complete and newer."""
    return await do_sync(req or SyncRequest())
