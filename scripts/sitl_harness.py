#!/usr/bin/env python3
"""Automated 7-scenario end-to-end validation harness for fa-sync.

Runs headless Gazebo, PX4 SITL, optional MicroXRCEAgent, ROS 2 (ros2 bag record
in .mcap format), and a local mock FlightAssistant /v1/ upload server.
"""

from __future__ import annotations

import argparse
import contextlib
import email.parser
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

ULOG_MAGIC = b"ULog\x01\x12\x35"
MCAP_MAGIC = b"\x89MCAP0\r\n"

# MAVLink constants
MAV_CMD_DO_SET_MODE = 176
MAV_CMD_NAV_LAND = 21
MAV_CMD_NAV_TAKEOFF = 22
MAV_CMD_COMPONENT_ARM_DISARM = 400
MAV_FRAME_LOCAL_NED = 1
MAV_MODE_FLAG_CUSTOM_MODE_ENABLED = 1
MAV_MODE_FLAG_SAFETY_ARMED = 128
PX4_CUSTOM_MAIN_MODE_OFFBOARD = 6
MASK_POS_YAW = 0x0DF8


@dataclass
class ScenarioResult:
    index: int
    name: str
    passed: bool
    duration_s: float
    details: str
    error: str = ""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def parse_multipart(content_type: str, body: bytes) -> tuple[dict[str, str], dict[str, bytes]]:
    raw = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode() + body
    msg = email.parser.BytesParser().parsebytes(raw)
    fields: dict[str, str] = {}
    files: dict[str, bytes] = {}
    for part in msg.walk():
        if part.is_multipart():
            continue
        name = part.get_param("name", header="content-disposition")
        filename = part.get_filename()
        payload = part.get_payload(decode=True) or b""
        if filename:
            files[filename] = payload
        elif name:
            fields[str(name)] = payload.decode("utf-8")
    return fields, files


class ReusableHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True


class MockUploadServer:
    """Local FlightAssistant /v1/ mock capturing files, headers, hashes, and manifests."""

    def __init__(self, port: int) -> None:
        self.port = port
        self.base_url = f"http://127.0.0.1:{port}"
        self.lock = threading.Lock()
        self.flights: dict[str, dict[str, Any]] = {}
        self.ulog_by_sha: dict[str, str] = {}
        self.companion_by_sha: dict[str, str] = {}
        self.ulog_upload_count = 0
        self.companion_upload_count = 0
        self.dropped_companion_attempts = 0
        self.drop_next_companion_attempts = 0
        self.events: list[dict[str, Any]] = []
        self.webhooks: list[dict[str, Any]] = []
        self._server: ReusableHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, _fmt: str, *_args: object) -> None:
                return

            def _send_json(self, code: int, obj: Any) -> None:
                data = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(data)
                self.close_connection = True

            def _read_exact(self, length: int) -> bytes:
                chunks: list[bytes] = []
                remaining = length
                while remaining > 0:
                    chunk = self.rfile.read(min(65536, remaining))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    remaining -= len(chunk)
                return b"".join(chunks)

            def do_POST(self) -> None:
                now = time.time()
                content_len = int(self.headers.get("Content-Length", "0"))
                auth_header = self.headers.get("Authorization", "")
                ctype = self.headers.get("Content-Type", "")

                if self.path == "/webhook":
                    body = self._read_exact(content_len)
                    with parent.lock:
                        parent.webhooks.append(json.loads(body.decode("utf-8")))
                    self._send_json(200, {"ok": True})
                    return

                if self.path == "/v1/flights":
                    body = self._read_exact(content_len)
                    _fields, files = parse_multipart(ctype, body)
                    fname, content = next(iter(files.items()))
                    digest = sha256_bytes(content)
                    valid_ulg = content.startswith(ULOG_MAGIC) and len(content) >= 4096
                    with parent.lock:
                        parent.ulog_upload_count += 1
                        existing_id = parent.ulog_by_sha.get(digest)
                        if existing_id is not None:
                            parent.events.append(
                                {
                                    "ts": now,
                                    "method": "POST",
                                    "path": self.path,
                                    "fid": existing_id,
                                    "status": 200,
                                    "dedup": True,
                                }
                            )
                            self._send_json(
                                200,
                                {
                                    "id": existing_id,
                                    "status": parent.flights[existing_id]["status"],
                                    "links": {"report": f"/v1/flights/{existing_id}/report"},
                                },
                            )
                            return
                        fid = f"flt-{uuid.uuid4().hex[:8]}"
                        parent.ulog_by_sha[digest] = fid
                        parent.flights[fid] = {
                            "id": fid,
                            "filename": fname,
                            "ulog_sha256": digest,
                            "ulog_size": len(content),
                            "ulog_valid_magic": valid_ulg,
                            "uploaded_at": now,
                            "auth_header": auth_header,
                            "status": "processing",
                            "companion": None,
                            "manifest": None,
                            "headers": dict(self.headers.items()),
                        }
                        parent.events.append(
                            {
                                "ts": now,
                                "method": "POST",
                                "path": self.path,
                                "fid": fid,
                                "status": 202,
                                "sha256": digest,
                            }
                        )
                    self._send_json(
                        202,
                        {
                            "id": fid,
                            "status": "processing",
                            "links": {"report": f"/v1/flights/{fid}/report"},
                        },
                    )
                    return

                if self.path.startswith("/v1/flights/") and self.path.endswith("/companion"):
                    fid = self.path.split("/")[3]
                    should_drop = False
                    with parent.lock:
                        if parent.drop_next_companion_attempts > 0:
                            parent.drop_next_companion_attempts -= 1
                            parent.dropped_companion_attempts += 1
                            should_drop = True
                            parent.events.append(
                                {
                                    "ts": now,
                                    "method": "POST",
                                    "path": self.path,
                                    "fid": fid,
                                    "status": "tcp_drop_mid_transfer",
                                    "content_length": content_len,
                                }
                            )
                    if should_drop:
                        # Read only first 64 KB then abruptly reset TCP socket mid-transfer
                        self._read_exact(min(65536, content_len))
                        with contextlib.suppress(OSError):
                            self.connection.shutdown(socket.SHUT_RDWR)
                        self.connection.close()
                        self.close_connection = True
                        return

                    body = self._read_exact(content_len)
                    fields, files = parse_multipart(ctype, body)
                    manifest = json.loads(fields["manifest"]) if "manifest" in fields else None
                    fname, content = next(iter(files.items()))
                    digest = sha256_bytes(content)
                    valid_mcap = (
                        len(content) >= 16
                        and content.startswith(MCAP_MAGIC)
                        and content.endswith(MCAP_MAGIC)
                    )
                    with parent.lock:
                        parent.companion_upload_count += 1
                        parent.companion_by_sha[digest] = fid
                        parent.flights[fid]["companion"] = {
                            "filename": fname,
                            "sha256": digest,
                            "size": len(content),
                            "valid_mcap_magic_both_ends": valid_mcap,
                            "attached_at": now,
                        }
                        parent.flights[fid]["manifest"] = manifest
                        parent.events.append(
                            {
                                "ts": now,
                                "method": "POST",
                                "path": self.path,
                                "fid": fid,
                                "status": 200,
                                "sha256": digest,
                            }
                        )
                    self._send_json(200, {"attached": True})
                    return

                self._send_json(404, {"error": "not_found"})

            def do_GET(self) -> None:
                if self.path.startswith("/v1/flights/"):
                    fid = self.path.split("/")[3]
                    with parent.lock:
                        rec = parent.flights.get(fid)
                        if not rec:
                            self._send_json(404, {"error": "not_found"})
                            return
                        rec["status"] = "ready"
                    self._send_json(
                        200,
                        {
                            "id": fid,
                            "status": "ready",
                            "links": {"report": f"/v1/flights/{fid}/report"},
                        },
                    )
                    return
                self._send_json(404, {"error": "not_found"})

        return Handler

    def start(self) -> None:
        if self._server is not None:
            return
        self._server = ReusableHTTPServer(("127.0.0.1", self.port), self._make_handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._server is None:
            return
        self._server.shutdown()
        self._server.server_close()
        self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "flights": json.loads(json.dumps(self.flights)),
                "events": json.loads(json.dumps(self.events)),
                "webhooks": json.loads(json.dumps(self.webhooks)),
                "ulog_upload_count": self.ulog_upload_count,
                "companion_upload_count": self.companion_upload_count,
                "dropped_companion_attempts": self.dropped_companion_attempts,
            }


def stop_group(
    proc: subprocess.Popen[Any] | None, sig: int = signal.SIGTERM, timeout: float = 8.0
) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), sig)
        proc.wait(timeout=timeout)
    except Exception:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            proc.wait(timeout=4)
        except Exception:
            pass


def cleanup_stray_procs() -> None:
    user = os.environ.get("USER", "")
    if not user:
        return
    for args in (
        ["pkill", "-TERM", "-u", user, "-x", "px4"],
        ["pkill", "-TERM", "-u", user, "-f", "gz sim"],
        ["pkill", "-TERM", "-u", user, "-x", "MicroXRCEAgent"],
        ["pkill", "-TERM", "-u", user, "-f", "ros2 bag record"],
        ["pkill", "-TERM", "-u", user, "-f", "fa_sync_sitl_pub.py"],
    ):
        subprocess.run(args, capture_output=True)
    time.sleep(1.0)
    for args in (
        ["pkill", "-KILL", "-u", user, "-x", "px4"],
        ["pkill", "-KILL", "-u", user, "-f", "gz sim"],
        ["pkill", "-KILL", "-u", user, "-x", "MicroXRCEAgent"],
    ):
        subprocess.run(args, capture_output=True)


def wait_for(desc: str, fn: Any, timeout: float = 60.0, interval: float = 0.5) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if fn():
            return
        time.sleep(interval)
    raise RuntimeError(f"Timed out waiting for: {desc}")


def read_queue_stats(db_path: Path) -> dict[str, int]:
    if not db_path.exists():
        return {"total": 0}
    conn = sqlite3.connect(str(db_path), timeout=5.0)
    try:
        rows = conn.execute("SELECT status, COUNT(*) FROM uploads GROUP BY status").fetchall()
        out = {str(s): int(c) for s, c in rows}
        out["total"] = sum(out.values())
        return out
    finally:
        conn.close()


def read_queue_rows(db_path: Path) -> list[dict[str, Any]]:
    if not db_path.exists():
        return []
    conn = sqlite3.connect(str(db_path), timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute("SELECT * FROM uploads ORDER BY id ASC").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def write_ros2_publisher(path: Path) -> None:
    path.write_text(
        """import argparse, json, time
import rclpy
from rclpy.node import Node
from std_msgs.msg import String

class TelemetryPub(Node):
    def __init__(self, rate_hz: float, payload_bytes: int):
        super().__init__('fa_sync_sitl_pub')
        self.pub = self.create_publisher(String, '/companion/telemetry', 10)
        self.seq = 0
        self.pad = 'x' * max(0, payload_bytes)
        self.timer = self.create_timer(1.0 / rate_hz, self.tick)

    def tick(self):
        self.seq += 1
        msg = String()
        msg.data = json.dumps({'seq': self.seq, 'ts': time.time(), 'pad': self.pad})
        self.pub.publish(msg)

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--rate', type=float, default=5.0)
    p.add_argument('--payload-bytes', type=int, default=64)
    args = p.parse_args()
    rclpy.init()
    node = TelemetryPub(args.rate, args.payload_bytes)
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()

if __name__ == '__main__':
    main()
""",
        encoding="utf-8",
    )


def detect_fa_sync(explicit: str | None) -> str:
    if explicit:
        return explicit
    local = shutil.which("fa-sync")
    if local:
        return local
    repo_venv = Path(__file__).resolve().parent.parent / ".venv" / "bin" / "fa-sync"
    if repo_venv.is_file():
        return str(repo_venv)
    raise RuntimeError("Could not find fa-sync executable; pass --fa-sync")


def detect_px4_build(explicit: str | None) -> Path:
    candidates = []
    if explicit:
        candidates.append(Path(explicit))
    env_val = os.environ.get("PX4_BUILD_DIR")
    if env_val:
        candidates.append(Path(env_val))
    candidates.extend(
        [
            Path.home() / "Documents" / "PX4-Autopilot" / "build" / "px4_sitl_default",
            Path.home() / "PX4-Autopilot" / "build" / "px4_sitl_default",
        ]
    )
    for c in candidates:
        if (c / "bin" / "px4").is_file():
            return c
    raise RuntimeError("Could not locate px4_sitl_default build; pass --px4-build")


def detect_ros_setup(explicit: str | None) -> Path:
    if explicit:
        p = Path(explicit)
        if p.is_file():
            return p
        raise RuntimeError(f"ROS setup file not found: {p}")
    for distro in ("humble", "jazzy", "iron", "galactic", "foxy"):
        p = Path(f"/opt/ros/{distro}/setup.bash")
        if p.is_file():
            return p
    raise RuntimeError("Could not find /opt/ros/*/setup.bash; pass --ros-setup")


class SitlSession:
    """Manages one headless Gazebo + PX4 SITL instance and MAVLink control."""

    def __init__(
        self,
        *,
        px4_build: Path,
        rootfs: Path,
        log_dir: Path,
        px4_log_path: Path,
        speed_factor: float | None = None,
        sdlog_armed_only: bool = False,
    ) -> None:
        self.px4_build = px4_build
        self.rootfs = rootfs
        self.log_dir = log_dir
        self.px4_log_path = px4_log_path
        self.speed_factor = speed_factor
        self.sdlog_armed_only = sdlog_armed_only
        self.proc: subprocess.Popen[Any] | None = None
        self.xrce_proc: subprocess.Popen[Any] | None = None
        self.log_fh: Any = None
        self.mav: Any = None

    def _prepare_rootfs(self) -> None:
        if self.rootfs.exists():
            shutil.rmtree(self.rootfs)
        self.rootfs.mkdir(parents=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        os.symlink(self.log_dir, self.rootfs / "log")
        shutil.copy2(self.px4_build / "rootfs" / "gz_env.sh", self.rootfs / "gz_env.sh")

        if self.sdlog_armed_only:
            # Copy etc/ minimally so we can inject param set SDLOG_MODE 0 before logger starts
            etc_dst = self.rootfs / "etc"
            shutil.copytree(self.px4_build / "etc", etc_dst, symlinks=True)
            rcs = etc_dst / "init.d-posix" / "rcS"
            text = rcs.read_text(encoding="utf-8")
            # Insert param set right before logger is started in rcS
            needle = "logger start"
            if needle in text:
                text = text.replace(needle, "param set SDLOG_MODE 0\n" + needle, 1)
                rcs.write_text(text, encoding="utf-8")
        else:
            os.symlink(self.px4_build / "etc", self.rootfs / "etc")

    def start(self) -> None:
        from pymavlink import mavutil

        self._prepare_rootfs()

        # Start MicroXRCEAgent if installed on this host
        if shutil.which("MicroXRCEAgent"):
            self.xrce_proc = subprocess.Popen(
                ["MicroXRCEAgent", "udp4", "-p", "8888"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                preexec_fn=os.setsid,
            )

        env = os.environ.copy()
        env.pop("DISPLAY", None)
        env.update(
            {
                "HEADLESS": "1",
                "PX4_SYS_AUTOSTART": "4001",
                "PX4_SIM_MODEL": "gz_x500",
                "PX4_GZ_WORLD": "default",
                "PX4_HOME_LAT": "47.397742",
                "PX4_HOME_LON": "8.545594",
                "PX4_HOME_ALT": "488.0",
                "ROS_DOMAIN_ID": "42",
                "PATH": f"{self.px4_build / 'bin'}:{env.get('PATH', '')}",
            }
        )
        if self.speed_factor is not None:
            env["PX4_SIM_SPEED_FACTOR"] = str(self.speed_factor)

        self.log_fh = self.px4_log_path.open("w")
        cmd = (
            f"set +u; source {self.rootfs / 'gz_env.sh'}; set -u; cd {self.rootfs}; "
            f"exec {self.px4_build / 'bin' / 'px4'} -d -w {self.rootfs} -s etc/init.d-posix/rcS"
        )
        self.proc = subprocess.Popen(
            ["bash", "-c", cmd],
            stdout=self.log_fh,
            stderr=subprocess.STDOUT,
            preexec_fn=os.setsid,
            env=env,
        )
        wait_for(
            "PX4 startup",
            lambda: "Startup script returned successfully"
            in self.px4_log_path.read_text(errors="ignore"),
            timeout=90.0 if self.speed_factor else 60.0,
        )
        self.mav = mavutil.mavlink_connection("udpin:0.0.0.0:14540")
        hb = self.mav.wait_heartbeat(timeout=25)
        if not hb:
            raise RuntimeError("No MAVLink heartbeat received on udp:14540")
        # Clear GCS link check & let EKF2 settle
        for _ in range(8):
            self.send_gcs_hb()
            time.sleep(0.5)

    def send_gcs_hb(self) -> None:
        from pymavlink import mavutil

        self.mav.mav.heartbeat_send(
            mavutil.mavlink.MAV_TYPE_GCS,
            mavutil.mavlink.MAV_AUTOPILOT_INVALID,
            0,
            0,
            0,
        )

    def send_setpoint(self, north: float, east: float, down: float) -> None:
        self.mav.mav.set_position_target_local_ned_send(
            0,
            self.mav.target_system,
            self.mav.target_component,
            MAV_FRAME_LOCAL_NED,
            MASK_POS_YAW,
            north,
            east,
            down,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        )

    def wait_armed(self, target: bool, timeout: float = 20.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.send_gcs_hb()
            msg = self.mav.recv_match(type="HEARTBEAT", blocking=True, timeout=0.5)
            if not msg or msg.get_srcSystem() == 255:
                continue
            armed = bool(msg.base_mode & MAV_MODE_FLAG_SAFETY_ARMED)
            if armed == target:
                return True
        return False

    def arm(self) -> None:
        for attempt in range(6):
            force = 21196 if attempt >= 3 else 0
            self.mav.mav.command_long_send(
                self.mav.target_system,
                self.mav.target_component,
                MAV_CMD_COMPONENT_ARM_DISARM,
                0,
                1,
                force,
                0,
                0,
                0,
                0,
                0,
            )
            if self.wait_armed(True, timeout=4.0):
                return
            time.sleep(1.0)
        raise RuntimeError("Failed to arm PX4 SITL")

    def disarm(self, timeout: float = 18.0) -> None:
        self.mav.mav.command_long_send(
            self.mav.target_system,
            self.mav.target_component,
            MAV_CMD_NAV_LAND,
            0,
            0,
            0,
            0,
            float("nan"),
            float("nan"),
            float("nan"),
            0,
        )
        if not self.wait_armed(False, timeout=timeout):
            self.mav.mav.command_long_send(
                self.mav.target_system,
                self.mav.target_component,
                MAV_CMD_COMPONENT_ARM_DISARM,
                0,
                0,
                21196,
                0,
                0,
                0,
                0,
                0,
            )
            self.wait_armed(False, timeout=8.0)

    def fly_offboard_box(self, leg_sec: float = 2.0) -> tuple[float, float]:
        # Pre-stream setpoints before switching to Offboard
        for _ in range(30):
            self.send_gcs_hb()
            self.send_setpoint(0.0, 0.0, -3.0)
            time.sleep(0.05)

        arm_ts = time.time()
        self.arm()
        # Switch to Offboard mode
        self.mav.mav.command_long_send(
            self.mav.target_system,
            self.mav.target_component,
            MAV_CMD_DO_SET_MODE,
            0,
            MAV_MODE_FLAG_CUSTOM_MODE_ENABLED,
            PX4_CUSTOM_MAIN_MODE_OFFBOARD,
            0,
            0,
            0,
            0,
            0,
        )
        waypoints = [
            (0.0, 0.0, -3.0),
            (3.0, 0.0, -3.0),
            (3.0, 3.0, -3.0),
            (0.0, 3.0, -3.0),
            (0.0, 0.0, -3.0),
        ]
        for n, e, d in waypoints:
            end_t = time.time() + leg_sec
            while time.time() < end_t:
                self.send_gcs_hb()
                self.send_setpoint(n, e, d)
                time.sleep(0.05)

        self.disarm(timeout=22.0)
        return arm_ts, time.time()

    def fly_short_sortie(self, hover_sec: float = 4.0) -> tuple[float, float]:
        arm_ts = time.time()
        self.arm()
        self.mav.mav.command_long_send(
            self.mav.target_system,
            self.mav.target_component,
            MAV_CMD_NAV_TAKEOFF,
            0,
            0,
            0,
            0,
            float("nan"),
            float("nan"),
            float("nan"),
            493.0,
        )
        end_t = time.time() + hover_sec
        while time.time() < end_t:
            self.send_gcs_hb()
            time.sleep(0.4)
        self.disarm(timeout=20.0)
        return arm_ts, time.time()

    def kill_hard(self) -> None:
        stop_group(self.proc, signal.SIGKILL, timeout=4.0)
        self.proc = None

    def stop(self) -> None:
        if self.mav is not None:
            with contextlib.suppress(Exception):
                self.mav.close()
            self.mav = None
        stop_group(self.proc, signal.SIGTERM, timeout=10.0)
        self.proc = None
        stop_group(self.xrce_proc, signal.SIGTERM, timeout=5.0)
        self.xrce_proc = None
        if self.log_fh is not None:
            self.log_fh.close()
            self.log_fh = None


class Harness:
    def __init__(
        self,
        *,
        fa_sync: str,
        px4_build: Path,
        ros_setup: Path,
        work_dir: Path,
    ) -> None:
        self.fa_sync = fa_sync
        self.px4_build = px4_build
        self.ros_setup = ros_setup
        self.work_dir = work_dir
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.pub_script = self.work_dir / "fa_sync_sitl_pub.py"
        write_ros2_publisher(self.pub_script)
        self.xrce_present = shutil.which("MicroXRCEAgent") is not None

    def _start_ros2_pub(self, rate: float = 5.0, payload_bytes: int = 64) -> subprocess.Popen[Any]:
        cmd = (
            f"source {self.ros_setup} && "
            f"exec python3 {self.pub_script} --rate {rate} --payload-bytes {payload_bytes}"
        )
        return subprocess.Popen(
            ["bash", "-c", cmd],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            preexec_fn=os.setsid,
            env={**os.environ, "ROS_DOMAIN_ID": "42"},
        )

    def _start_bag(self, bag_dir: Path) -> subprocess.Popen[Any]:
        if bag_dir.exists():
            shutil.rmtree(bag_dir)
        cmd = (
            f"source {self.ros_setup} && "
            f"exec ros2 bag record -s mcap -o {bag_dir} /companion/telemetry"
        )
        return subprocess.Popen(
            ["bash", "-c", cmd],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            preexec_fn=os.setsid,
            env={**os.environ, "ROS_DOMAIN_ID": "42"},
        )

    def _write_sync_config(
        self,
        sdir: Path,
        *,
        mock_url: str,
        px4_dir: Path,
        comp_dirs: list[Path],
        settle_sec: float = 3.0,
        grace_wait_sec: float = 6.0,
        pad_before_sec: float = 20.0,
        pad_after_sec: float = 20.0,
        initial_backoff_sec: float = 2.0,
        max_backoff_sec: float = 8.0,
        vehicle_id: str = "sitl-x500",
    ) -> tuple[Path, Path]:
        cfg_path = sdir / "fa-sync.toml"
        db_path = sdir / "queue.db"
        comp_toml = json.dumps([str(p) for p in comp_dirs])
        cfg_path.write_text(
            f"""
[agent]
vehicle_id = "{vehicle_id}"
state_db = "{db_path}"
scan_interval_sec = 1.0
log_format = "json"
log_level = "info"

[sink]
mode = "api"
base_url = "{mock_url}"
api_key = "fi_e2e_test"
poll_interval_sec = 0.2
poll_timeout_sec = 30.0
timeout_sec = 15.0

[watch]
px4_dirs = ["{px4_dir}"]
companion_dirs = {comp_toml}
recursive = true
settle_sec = {settle_sec}
check_open_writers = true
min_ulog_bytes = 4096

[pairing]
enabled = true
pad_before_sec = {pad_before_sec}
pad_after_sec = {pad_after_sec}
grace_wait_sec = {grace_wait_sec}

[retry]
max_attempts = 0
initial_backoff_sec = {initial_backoff_sec}
max_backoff_sec = {max_backoff_sec}
jitter_ratio = 0.0

[notify]
print_report_url = false
webhook_url = "{mock_url}/webhook"
""",
            encoding="utf-8",
        )
        return cfg_path, db_path

    def _start_sync(self, cfg_path: Path, log_path: Path) -> tuple[subprocess.Popen[Any], Any]:
        fh = log_path.open("a")
        proc = subprocess.Popen(
            [self.fa_sync, "run", "--config", str(cfg_path)],
            stdout=fh,
            stderr=subprocess.STDOUT,
            preexec_fn=os.setsid,
        )
        return proc, fh

    def _scenario_dir(self, idx: int, slug: str) -> tuple[Path, Path, Path]:
        sdir = self.work_dir / f"scenario_{idx}_{slug}"
        if sdir.exists():
            shutil.rmtree(sdir)
        px4_dir = sdir / "px4_logs"
        comp_dir = sdir / "ros2_bags"
        px4_dir.mkdir(parents=True)
        comp_dir.mkdir(parents=True)
        return sdir, px4_dir, comp_dir

    # ---------------- Scenario 1 ----------------
    def scenario_1_clean_dual_log(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(1, "clean_dual_log")
        mock = MockUploadServer(find_free_port())
        mock.start()
        pub = bag = sync = sync_fh = sitl = None
        try:
            cfg, _db = self._write_sync_config(
                sdir, mock_url=mock.base_url, px4_dir=px4_dir, comp_dirs=[comp_dir]
            )
            sync, sync_fh = self._start_sync(cfg, sdir / "fa_sync.log")
            pub = self._start_ros2_pub()
            bag = self._start_bag(comp_dir / "mission_1")

            sitl = SitlSession(
                px4_build=self.px4_build,
                rootfs=sdir / "rootfs",
                log_dir=px4_dir / "flight_1",
                px4_log_path=sdir / "px4.log",
            )
            sitl.start()
            _arm_ts, _disarm_ts = sitl.fly_offboard_box(leg_sec=2.0)
            sitl.stop()
            px4_close_ts = time.time()

            stop_group(bag, signal.SIGINT, timeout=15.0)
            bag = None
            bag_stop_ts = time.time()

            wait_for(
                "scenario 1 paired upload",
                lambda: any(
                    r["companion"] is not None for r in mock.snapshot()["flights"].values()
                ),
                timeout=45.0,
            )
            snap = mock.snapshot()
            assert len(snap["flights"]) == 1, f"expected 1 flight, got {len(snap['flights'])}"
            rec = next(iter(snap["flights"].values()))
            assert rec["auth_header"] == "Bearer fi_e2e_test", "missing Bearer auth header"
            assert rec["ulog_valid_magic"], "invalid ULog magic"
            assert rec["companion"]["valid_mcap_magic_both_ends"], "invalid/unfinalized MCAP"
            assert rec["uploaded_at"] >= px4_close_ts, "ULog uploaded before PX4 closed file"
            assert rec["companion"]["attached_at"] >= bag_stop_ts, "MCAP attached before close"
            man = rec["manifest"]
            assert man["pairing"]["status"] == "paired", f"unexpected pairing: {man['pairing']}"
            assert man["vehicle_id"] == "sitl-x500"
            assert man["metadata"]["firmware"] is not None, "missing firmware metadata"
            assert man["metadata"]["git_commit"] is not None, "missing git_commit metadata"
            assert man["pairing"]["ulog_window_utc"] and man["pairing"]["companion_window_utc"]
            return (
                f"ulog={rec['ulog_size']}B mcap={rec['companion']['size']}B "
                f"fw={man['metadata']['firmware']} git={man['metadata']['git_commit']} "
                f"xrce={'on' if self.xrce_present else 'n/a'}"
            )
        finally:
            stop_group(bag, signal.SIGINT, timeout=8.0)
            if sitl:
                sitl.stop()
            stop_group(pub, signal.SIGTERM, timeout=5.0)
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()

    # ---------------- Scenario 2 ----------------
    def scenario_2_rapid_back_to_back(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(2, "rapid_back_to_back")
        mock = MockUploadServer(find_free_port())
        mock.start()
        pub = sync = sync_fh = sitl = None
        bags: list[subprocess.Popen[Any]] = []
        try:
            cfg, _db = self._write_sync_config(
                sdir,
                mock_url=mock.base_url,
                px4_dir=px4_dir,
                comp_dirs=[comp_dir],
                settle_sec=2.0,
                grace_wait_sec=4.0,
                pad_before_sec=5.0,
                pad_after_sec=5.0,
            )
            sync, sync_fh = self._start_sync(cfg, sdir / "fa_sync.log")
            pub = self._start_ros2_pub()

            sitl = SitlSession(
                px4_build=self.px4_build,
                rootfs=sdir / "rootfs",
                log_dir=px4_dir / "sorties",
                px4_log_path=sdir / "px4.log",
                sdlog_armed_only=True,
            )
            sitl.start()

            expected_mcaps: list[tuple[str, str]] = []
            seen_ulogs: set[str] = set()
            expected_ulogs: list[str] = []
            for i in range(1, 4):
                bag_dir = comp_dir / f"sortie_{i}"
                bag = self._start_bag(bag_dir)
                bags.append(bag)
                time.sleep(1.0)
                sitl.fly_short_sortie(hover_sec=4.0)
                time.sleep(1.0)
                stop_group(bag, signal.SIGINT, timeout=15.0)
                bags.remove(bag)

                mcap_file = sorted(bag_dir.glob("*.mcap"))[0]
                expected_mcaps.append((mcap_file.name, sha256_file(mcap_file)))

                # Identify the newly created ULog for this sortie
                all_ulogs = sorted(
                    (px4_dir / "sorties").rglob("*.ulg"), key=lambda p: p.stat().st_mtime
                )
                new_ulogs = [u for u in all_ulogs if str(u) not in seen_ulogs]
                assert new_ulogs, f"sortie_{i} did not produce a separate .ulg (SDLOG_MODE=0)"
                latest = new_ulogs[-1]
                seen_ulogs.add(str(latest))
                expected_ulogs.append(latest.name)

                if i < 3:
                    # Wait 6s between disarm and next arm (inside 5-10s requirement)
                    for _ in range(12):
                        sitl.send_gcs_hb()
                        time.sleep(0.5)

            sitl.stop()
            wait_for(
                "3 paired uploads",
                lambda: sum(
                    1 for r in mock.snapshot()["flights"].values() if r["companion"] is not None
                )
                >= 3,
                timeout=60.0,
            )
            snap = mock.snapshot()
            assert len(snap["flights"]) == 3, f"expected 3 flights, got {len(snap['flights'])}"
            ordered = sorted(snap["flights"].values(), key=lambda r: r["uploaded_at"])
            for i, rec in enumerate(ordered):
                exp_mcap_name, exp_mcap_sha = expected_mcaps[i]
                assert rec["manifest"]["pairing"]["status"] == "paired"
                assert rec["filename"] == expected_ulogs[i], (
                    f"order mismatch flight {i+1}: got {rec['filename']} vs {expected_ulogs[i]}"
                )
                assert rec["companion"]["sha256"] == exp_mcap_sha, (
                    f"flight {i+1} paired with wrong MCAP: got {rec['companion']['filename']} "
                    f"expected {exp_mcap_name}"
                )
            return f"3/3 distinct paired in order: {expected_ulogs}"
        finally:
            for b in bags:
                stop_group(b, signal.SIGINT, timeout=6.0)
            if sitl:
                sitl.stop()
            stop_group(pub, signal.SIGTERM, timeout=5.0)
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()

    # ---------------- Scenario 3 ----------------
    def scenario_3_unpaired_missing_companion(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(3, "unpaired_no_companion")
        mock = MockUploadServer(find_free_port())
        mock.start()
        sync = sync_fh = sitl = None
        try:
            cfg, _db = self._write_sync_config(
                sdir,
                mock_url=mock.base_url,
                px4_dir=px4_dir,
                comp_dirs=[comp_dir],
                settle_sec=2.0,
                grace_wait_sec=5.0,
            )
            sync, sync_fh = self._start_sync(cfg, sdir / "fa_sync.log")

            sitl = SitlSession(
                px4_build=self.px4_build,
                rootfs=sdir / "rootfs",
                log_dir=px4_dir / "flight_1",
                px4_log_path=sdir / "px4.log",
            )
            sitl.start()
            sitl.fly_short_sortie(hover_sec=4.0)
            sitl.stop()
            closed_ts = time.time()

            wait_for(
                "unpaired ULog upload",
                lambda: len(mock.snapshot()["flights"]) >= 1,
                timeout=35.0,
            )
            snap = mock.snapshot()
            assert len(snap["flights"]) == 1
            rec = next(iter(snap["flights"].values()))
            assert rec["companion"] is None, "unexpected companion attached"
            assert rec["ulog_valid_magic"]
            # Check queue DB pairing_status == unpaired
            rows = read_queue_rows(sdir / "queue.db")
            assert rows[0]["pairing_status"] == "unpaired", (
                f"expected unpaired, got {rows[0]['pairing_status']}"
            )
            elapsed = rec["uploaded_at"] - closed_ts
            return f"pairing=unpaired uploaded {elapsed:.1f}s after close ({rec['ulog_size']}B)"
        finally:
            if sitl:
                sitl.stop()
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()

    # ---------------- Scenario 4 ----------------
    def scenario_4_mid_flight_hard_kill(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(4, "hard_kill")
        mock = MockUploadServer(find_free_port())
        mock.start()
        pub = bag = sync = sync_fh = sitl = None
        try:
            cfg, _db = self._write_sync_config(
                sdir,
                mock_url=mock.base_url,
                px4_dir=px4_dir,
                comp_dirs=[comp_dir],
                settle_sec=2.0,
                grace_wait_sec=5.0,
            )
            sync, sync_fh = self._start_sync(cfg, sdir / "fa_sync.log")
            pub = self._start_ros2_pub()
            bag = self._start_bag(comp_dir / "killed_bag")

            sitl = SitlSession(
                px4_build=self.px4_build,
                rootfs=sdir / "rootfs",
                log_dir=px4_dir / "flight_kill",
                px4_log_path=sdir / "px4.log",
            )
            sitl.start()
            sitl.arm()
            sitl.mav.mav.command_long_send(
                sitl.mav.target_system,
                sitl.mav.target_component,
                MAV_CMD_NAV_TAKEOFF,
                0,
                0,
                0,
                0,
                float("nan"),
                float("nan"),
                float("nan"),
                493.0,
            )
            for _ in range(8):
                sitl.send_gcs_hb()
                time.sleep(0.4)

            # SIGKILL both px4 and ros2 bag record simultaneously mid-flight
            sitl.kill_hard()
            stop_group(bag, signal.SIGKILL, timeout=4.0)
            bag = None

            wait_for(
                "recoverable ULog uploaded after SIGKILL",
                lambda: len(mock.snapshot()["flights"]) >= 1,
                timeout=40.0,
            )
            assert sync.poll() is None, "fa-sync daemon crashed on unfinalized files!"
            snap = mock.snapshot()
            rec = next(iter(snap["flights"].values()))
            assert rec["ulog_valid_magic"], "uploaded ULog missing valid magic header"
            assert rec["companion"] is None, (
                "truncated unfinalized MCAP should NOT have been uploaded"
            )
            # Check MCAP on disk really lacked footer magic
            mcaps = list((comp_dir / "killed_bag").glob("*.mcap"))
            mcap_note = "no_mcap"
            if mcaps:
                data = mcaps[0].read_bytes()
                mcap_note = (
                    f"mcap={len(data)}B footer_valid={data.endswith(MCAP_MAGIC)}"
                )
            rows = read_queue_rows(sdir / "queue.db")
            return (
                f"daemon_alive=True ulog={rec['ulog_size']}B "
                f"pairing={rows[0]['pairing_status']} {mcap_note}"
            )
        finally:
            stop_group(bag, signal.SIGKILL, timeout=4.0)
            if sitl:
                sitl.stop()
            stop_group(pub, signal.SIGTERM, timeout=5.0)
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()

    # ---------------- Scenario 5 ----------------
    def scenario_5_outage_restart_dedup(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(5, "outage_restart_dedup")
        port = find_free_port()
        mock = MockUploadServer(port)
        # Keep mock STOPPED so fa-sync hits real ConnectionRefusedError
        pub = sync = sync_fh = sitl = None
        try:
            cfg, db_path = self._write_sync_config(
                sdir,
                mock_url=mock.base_url,
                px4_dir=px4_dir,
                comp_dirs=[comp_dir],
                settle_sec=2.0,
                grace_wait_sec=4.0,
                initial_backoff_sec=2.0,
                max_backoff_sec=6.0,
            )
            log_path = sdir / "fa_sync.log"
            sync, sync_fh = self._start_sync(cfg, log_path)
            pub = self._start_ros2_pub()

            for i in (1, 2):
                bag = self._start_bag(comp_dir / f"offline_{i}")
                sitl = SitlSession(
                    px4_build=self.px4_build,
                    rootfs=sdir / f"rootfs_{i}",
                    log_dir=px4_dir / f"flight_{i}",
                    px4_log_path=sdir / f"px4_{i}.log",
                )
                sitl.start()
                sitl.fly_short_sortie(hover_sec=4.0)
                sitl.stop()
                sitl = None
                stop_group(bag, signal.SIGINT, timeout=15.0)

            # Wait for both flights to be queued and hit retries
            wait_for(
                "2 offline flights queued",
                lambda: read_queue_stats(db_path).get("total", 0) == 2,
                timeout=35.0,
            )
            time.sleep(5.0)
            stats_before = read_queue_stats(db_path)
            assert stats_before.get("done", 0) == 0, f"unexpected done offline: {stats_before}"
            log_text = log_path.read_text(errors="ignore")
            retry_lines = [
                json.loads(ln)
                for ln in log_text.splitlines()
                if "scheduled retry" in ln and ln.startswith("{")
            ]
            assert retry_lines, "expected retry log entries during outage"
            assert all(r.get("retry_in_sec", 0) >= 1.5 for r in retry_lines), (
                f"tight retry loop detected: {retry_lines}"
            )

            # Restart fa-sync daemon while still offline
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            sync_fh.close()
            sync, sync_fh = self._start_sync(cfg, log_path)
            time.sleep(1.0)
            assert read_queue_stats(db_path).get("total", 0) == 2, (
                "queue lost flights across daemon restart!"
            )

            # Restore mock endpoint on same port
            mock.start()
            wait_for(
                "both queued flights flushed after restart+recovery",
                lambda: sum(
                    1 for r in mock.snapshot()["flights"].values() if r["companion"] is not None
                )
                >= 2,
                timeout=45.0,
            )
            # Trigger extra pass to verify zero duplicates
            subprocess.run(
                [self.fa_sync, "once", "--config", str(cfg)],
                check=True,
                capture_output=True,
            )
            snap = mock.snapshot()
            assert len(snap["flights"]) == 2, f"duplicate uploads: {len(snap['flights'])}"
            assert snap["ulog_upload_count"] == 2, f"ulog count={snap['ulog_upload_count']}"
            return (
                f"queued_across_restart=2 retries={len(retry_lines)} "
                f"min_backoff={min(r['retry_in_sec'] for r in retry_lines)}s dupes=0"
            )
        finally:
            if sitl:
                sitl.stop()
            stop_group(pub, signal.SIGTERM, timeout=5.0)
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()

    # ---------------- Scenario 6 ----------------
    def scenario_6_partial_upload_drop(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(6, "partial_upload_drop")
        mock = MockUploadServer(find_free_port())
        mock.drop_next_companion_attempts = 1
        mock.start()
        pub = bag = sync = sync_fh = sitl = None
        try:
            cfg, db_path = self._write_sync_config(
                sdir,
                mock_url=mock.base_url,
                px4_dir=px4_dir,
                comp_dirs=[comp_dir],
                settle_sec=2.0,
                grace_wait_sec=5.0,
                initial_backoff_sec=2.0,
                max_backoff_sec=4.0,
            )
            sync, sync_fh = self._start_sync(cfg, sdir / "fa_sync.log")
            # Produce a larger MCAP (~1.5-2 MB) so TCP reset hits mid-stream
            pub = self._start_ros2_pub(rate=10.0, payload_bytes=24576)
            bag = self._start_bag(comp_dir / "big_bag")

            sitl = SitlSession(
                px4_build=self.px4_build,
                rootfs=sdir / "rootfs",
                log_dir=px4_dir / "flight_big",
                px4_log_path=sdir / "px4.log",
            )
            sitl.start()
            sitl.fly_short_sortie(hover_sec=4.0)
            sitl.stop()
            stop_group(bag, signal.SIGINT, timeout=15.0)
            bag = None

            mcap_file = sorted((comp_dir / "big_bag").glob("*.mcap"))[0]
            expected_mcap_sha = sha256_file(mcap_file)

            # Confirm drop happened and job was NOT marked done immediately after drop
            wait_for(
                "mid-transfer companion drop triggered",
                lambda: mock.snapshot()["dropped_companion_attempts"] >= 1,
                timeout=40.0,
                interval=0.2,
            )
            rows_mid = read_queue_rows(db_path)
            assert rows_mid and rows_mid[0]["status"] != "done", (
                f"job wrongly marked done after dropped upload: {rows_mid}"
            )

            # Wait for retry to complete
            wait_for(
                "companion retry succeeded",
                lambda: any(
                    r["companion"] is not None for r in mock.snapshot()["flights"].values()
                ),
                timeout=35.0,
            )
            snap = mock.snapshot()
            assert snap["dropped_companion_attempts"] == 1
            assert snap["ulog_upload_count"] == 1, (
                f"ULog was re-uploaded unnecessarily: {snap['ulog_upload_count']}"
            )
            assert len(snap["flights"]) == 1
            rec = next(iter(snap["flights"].values()))
            assert rec["companion"]["sha256"] == expected_mcap_sha, "MCAP SHA mismatch"
            assert rec["companion"]["valid_mcap_magic_both_ends"]
            return (
                f"dropped=1 ulog_uploads=1 mcap={rec['companion']['size']}B "
                f"sha_match=True"
            )
        finally:
            stop_group(bag, signal.SIGINT, timeout=8.0)
            if sitl:
                sitl.stop()
            stop_group(pub, signal.SIGTERM, timeout=5.0)
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()

    # ---------------- Scenario 7 ----------------
    def scenario_7_clock_skew_slow_sim(self) -> str:
        sdir, px4_dir, comp_dir = self._scenario_dir(7, "slow_sim_rtf")
        mock = MockUploadServer(find_free_port())
        mock.start()
        pub = bag = sync = sync_fh = sitl = None
        try:
            cfg, _db = self._write_sync_config(
                sdir,
                mock_url=mock.base_url,
                px4_dir=px4_dir,
                comp_dirs=[comp_dir],
                settle_sec=2.0,
                grace_wait_sec=5.0,
            )
            sync, sync_fh = self._start_sync(cfg, sdir / "fa_sync.log")
            pub = self._start_ros2_pub()
            bag = self._start_bag(comp_dir / "slow_sim_bag")

            sitl = SitlSession(
                px4_build=self.px4_build,
                rootfs=sdir / "rootfs",
                log_dir=px4_dir / "flight_slow",
                px4_log_path=sdir / "px4.log",
                speed_factor=0.5,
            )
            sitl.start()
            sitl.fly_short_sortie(hover_sec=5.0)
            sitl.stop()
            stop_group(bag, signal.SIGINT, timeout=15.0)
            bag = None

            wait_for(
                "slow-sim paired upload",
                lambda: any(
                    r["companion"] is not None for r in mock.snapshot()["flights"].values()
                ),
                timeout=45.0,
            )
            snap = mock.snapshot()
            assert len(snap["flights"]) == 1
            rec = next(iter(snap["flights"].values()))
            assert rec["manifest"]["pairing"]["status"] == "paired"
            assert rec["ulog_valid_magic"] and rec["companion"]["valid_mcap_magic_both_ends"]
            px4_log = (sdir / "px4.log").read_text(errors="ignore")
            m = re.search(r"speed factor:\s*([0-9.]+)", px4_log)
            rtf = m.group(1) if m else "0.5"
            return (
                f"rtf={rtf} pairing=paired overlap={rec['manifest']['pairing']['overlap_sec']}s "
                f"ulog={rec['ulog_size']}B mcap={rec['companion']['size']}B"
            )
        finally:
            stop_group(bag, signal.SIGINT, timeout=8.0)
            if sitl:
                sitl.stop()
            stop_group(pub, signal.SIGTERM, timeout=5.0)
            stop_group(sync, signal.SIGTERM, timeout=8.0)
            if sync_fh:
                sync_fh.close()
            mock.stop()


def print_summary(results: list[ScenarioResult], work_dir: Path) -> None:
    print("\n" + "=" * 96)
    print(f"{'#':<3} {'Scenario':<34} {'Status':<7} {'Time':>7}  Details")
    print("-" * 96)
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        detail = r.details if r.passed else f"ERROR: {r.error}"
        print(f"{r.index:<3} {r.name:<34} {status:<7} {r.duration_s:>6.1f}s  {detail}")
    print("=" * 96)
    passed = sum(1 for r in results if r.passed)
    print(f"Summary: {passed}/{len(results)} passed | Artifacts & logs: {work_dir}")


def main() -> int:
    parser = argparse.ArgumentParser(description="7-scenario SITL + ROS 2 E2E harness for fa-sync")
    parser.add_argument("--fa-sync", default=None, help="Path to fa-sync executable")
    parser.add_argument("--px4-build", default=None, help="Path to px4_sitl_default build dir")
    parser.add_argument("--ros-setup", default=None, help="Path to /opt/ros/<distro>/setup.bash")
    parser.add_argument("--work-dir", default=None, help="Temp directory to keep logs & artifacts")
    parser.add_argument("--scenarios", default="1,2,3,4,5,6,7", help="Comma-separated scenario IDs")
    args = parser.parse_args()

    fa_sync = detect_fa_sync(args.fa_sync)
    px4_build = detect_px4_build(args.px4_build)
    ros_setup = detect_ros_setup(args.ros_setup)
    work_dir = (
        Path(args.work_dir)
        if args.work_dir
        else Path(tempfile.mkdtemp(prefix="fa-sync-sitl-"))
    )
    selected = {int(x.strip()) for x in args.scenarios.split(",") if x.strip()}

    harness = Harness(
        fa_sync=fa_sync, px4_build=px4_build, ros_setup=ros_setup, work_dir=work_dir
    )
    print(
        f"fa-sync={fa_sync}\npx4_build={px4_build}\nros_setup={ros_setup}\n"
        f"MicroXRCEAgent={'found' if harness.xrce_present else 'not found (skipping)'}\n"
        f"work_dir={work_dir}\n",
        flush=True,
    )

    scenarios = [
        (1, "Clean Dual-Log Baseline", harness.scenario_1_clean_dual_log),
        (2, "Rapid Back-to-Back Sorties", harness.scenario_2_rapid_back_to_back),
        (3, "Unpaired / Missing Companion Log", harness.scenario_3_unpaired_missing_companion),
        (4, "Mid-Flight Hard Kill (SIGKILL)", harness.scenario_4_mid_flight_hard_kill),
        (5, "Outage + Restart + Dedup", harness.scenario_5_outage_restart_dedup),
        (6, "Partial / Stalled Upload Drop", harness.scenario_6_partial_upload_drop),
        (7, "Clock Skew / Slow Sim (RTF<1)", harness.scenario_7_clock_skew_slow_sim),
    ]

    results: list[ScenarioResult] = []
    try:
        cleanup_stray_procs()
        for idx, name, fn in scenarios:
            if idx not in selected:
                continue
            print(f"\n>>> Running Scenario {idx}: {name}", flush=True)
            t0 = time.time()
            try:
                details = fn()
                res = ScenarioResult(idx, name, True, time.time() - t0, details)
                print(f"    [PASS] ({res.duration_s:.1f}s) {details}", flush=True)
            except Exception as exc:
                res = ScenarioResult(idx, name, False, time.time() - t0, "", str(exc))
                print(f"    [FAIL] ({res.duration_s:.1f}s) {exc}", flush=True)
            finally:
                cleanup_stray_procs()
            results.append(res)
    finally:
        cleanup_stray_procs()
        (work_dir / "summary.json").write_text(
            json.dumps([asdict(r) for r in results], indent=2) + "\n", encoding="utf-8"
        )

    print_summary(results, work_dir)
    return 0 if all(r.passed for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
