#!/usr/bin/env python3
"""Local file-transfer regression checks; uses only the Python standard library."""

import ftplib
import io
import os
from pathlib import Path
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import unittest


class Transfers(unittest.TestCase):
    binary = None

    @classmethod
    def setUpClass(cls):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            cls.port = probe.getsockname()[1]
        cls.log = tempfile.TemporaryFile()
        cls.addClassCleanup(cls.log.close)
        cls.server = subprocess.Popen(
            [cls.binary, "-p", str(cls.port)], stdout=cls.log, stderr=cls.log
        )
        cls.addClassCleanup(cls.stop_server)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if cls.server.poll() is not None:
                cls.log.seek(0)
                raise RuntimeError(cls.log.read().decode(errors="replace"))
            try:
                with cls.connect():
                    return
            except OSError:
                time.sleep(0.05)
        raise TimeoutError("Local FTP server did not start")

    @classmethod
    def stop_server(cls):
        if cls.server.poll() is None:
            cls.server.terminate()
            try:
                cls.server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                cls.server.kill()
                cls.server.wait(timeout=5)

    @classmethod
    def connect(cls):
        ftp = ftplib.FTP(timeout=5)
        try:
            ftp.connect("127.0.0.1", cls.port)
            ftp.login()
            return ftp
        except BaseException:
            ftp.close()
            raise

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="ftpsrv-check-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ftp = self.connect()
        self.addCleanup(self.ftp.close)
        self.ftp.cwd(str(self.root))

    def download(self, name, **kwargs):
        out = io.BytesIO()
        self.ftp.retrbinary("RETR " + name, out.write, **kwargs)
        return out.getvalue()

    def test_binary_roundtrip_and_buffer_reuse(self):
        # Listing allocates the small buffer, file transfer grows it, and
        # subsequent commands must safely reuse the resulting storage.
        self.assertEqual(set(self.ftp.nlst()) - {".", ".."}, set())
        payload = bytes(range(256)) * 9000
        for passive in (True, False):
            with self.subTest(passive=passive):
                self.ftp.set_pasv(passive)
                self.ftp.storbinary("STOR data.bin", io.BytesIO(payload))
                self.assertEqual(self.download("data.bin"), payload)
                self.assertIn("data.bin", self.ftp.nlst())
                rows = []
                self.ftp.retrlines("LIST", rows.append)
                self.assertTrue(any("data.bin" in row for row in rows))
                self.assertIn("data.bin", dict(self.ftp.mlsd()))

    def test_store_replaces_and_truncates(self):
        target = self.root / "data.bin"
        target.write_bytes(b"old contents" * 100)
        self.ftp.storbinary("STOR data.bin", io.BytesIO(b"new"))
        self.assertEqual(target.read_bytes(), b"new")
        self.ftp.storbinary("STOR data.bin", io.BytesIO())
        self.assertEqual(target.read_bytes(), b"")

    def test_resume_upload_and_download(self):
        target = self.root / "data.bin"
        target.write_bytes(b"0123456789")
        self.ftp.storbinary("STOR data.bin", io.BytesIO(b"abc"), rest=5)
        self.assertEqual(target.read_bytes(), b"01234abc")
        self.assertEqual(self.download("data.bin", rest=5), b"abc")

    def test_resume_across_buffer_wraps(self):
        target = self.root / "large.bin"
        prefix = b"keep this prefix"
        payload = random.Random(17).randbytes(3 * 1024 * 1024 + 51)
        target.write_bytes(prefix + bytes(len(payload) + 4096))
        self.ftp.storbinary("STOR large.bin", io.BytesIO(payload),
                            blocksize=32749, rest=len(prefix))
        self.assertEqual(target.read_bytes(), prefix + payload)
        self.assertEqual(self.download("large.bin", rest=len(prefix)), payload)

    def test_network_observer(self):
        command = "SITE STORSTAT NET"
        features = self.ftp.sendcmd("FEAT").splitlines()
        if os.environ.get("STOR_PIPELINE") == "0":
            self.assertNotIn(" " + command, features)
            return
        self.assertIn(" " + command, features)
        with self.assertRaisesRegex(ftplib.error_temp, "^450"):
            self.ftp.sendcmd(command)

        def read_report():
            lines = monitor.sendcmd(command).splitlines()
            self.assertRegex(lines[0], r"^211-RXNET3 id=\d+ samples=50 rx_error=0$")
            self.assertEqual(lines[-1], "211 End")
            self.assertEqual(len(lines), 52)
            samples = [dict(field.split("=") for field in row.split())
                       for row in lines[1:-1]]
            for sample in samples:
                self.assertEqual(sample["tcp_error"], "0")
                self.assertEqual(sample["if_error"], "0")
                self.assertEqual(sample["if_valid"], "1")
                self.assertGreater(int(sample["tcp_len"]), 0)
                self.assertGreaterEqual(int(sample["net_us"]), 0)
            return samples

        payload = b"x" * 32768
        self.ftp.voidcmd("TYPE I")
        with self.connect() as monitor:
            with self.ftp.transfercmd("STOR observe.bin") as data:
                deadline = time.monotonic() + 3
                while "active=1 " not in monitor.sendcmd("SITE STORSTAT").splitlines()[0]:
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.01)
                first = read_report()
                self.assertEqual(first[-1]["next_bytes"], "0")
                data.sendall(payload)
                last = read_report()[-1]
                self.assertEqual(int(last["next_bytes"]), len(payload))
                self.assertEqual(int(last["received"]), len(payload))
                self.assertEqual(last["unread"], "0")
                self.assertGreaterEqual(int(last["rx_bytes"]), len(payload))
                self.assertGreater(int(last["rx_packets"]), 0)
                self.assertGreater(int(last["tx_packets"]), 0)
            self.ftp.voidresp()
        self.assertEqual((self.root / "observe.bin").read_bytes(), payload)

    def test_live_storstat(self):
        features = self.ftp.sendcmd("FEAT").splitlines()
        if os.environ.get("STOR_PIPELINE") == "0":
            self.assertNotIn(" SITE STORSTAT", features)
            self.assertNotIn(" SITE STORSTAT RX", features)
            with self.assertRaisesRegex(ftplib.error_perm, "^502"):
                self.ftp.sendcmd("SITE STORSTAT")
            return
        self.assertIn(" SITE STORSTAT", features)
        self.assertIn(" SITE STORSTAT RX", features)
        with self.assertRaisesRegex(ftplib.error_temp, "^450"):
            self.ftp.sendcmd("SITE STORSTAT RX")
        with self.assertRaisesRegex(ftplib.error_perm, "^501"):
            self.ftp.sendcmd("SITE STORSTAT unexpected")

        def observe(count, received):
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                reply = monitor.sendcmd("SITE STORSTAT")
                self.assertNotIn("private.bin", reply)
                rows = reply.splitlines()
                self.assertTrue(rows[0].startswith("211-STORSTAT v1 "))
                self.assertEqual(rows[-1], "211 End")
                if f"active={count} " in rows[0] and len(rows) >= 4:
                    stats = dict(item.split("=") for row in rows[1:3] for item in row.split())
                    if int(stats["received"]) == received:
                        return stats
                time.sleep(0.01)
            self.fail(reply)

        prefix = b"keep me"
        payload = random.Random(91).randbytes(2 * 131072 + 91)
        target = self.root / "private.bin"
        target.write_bytes(prefix)
        with self.connect() as monitor, self.connect() as other:
            self.ftp.voidcmd("TYPE I")
            with self.ftp.transfercmd("STOR private.bin", rest=len(prefix)) as data:
                data.sendall(payload[:91])
                first = observe(1, 91)
                self.assertEqual(first["state"], "active")
                self.assertEqual(int(first["offset"]), len(prefix))
                self.assertEqual(first["written"], "0")
                self.assertGreater(int(first["rcvbuf"]), 0)
                data.sendall(payload[91:])
                live = observe(1, len(payload))
                deadline = time.monotonic() + 3
                while int(live["written"]) < 2 * 131072 or not int(live["empty_us"]):
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.01)
                    live = observe(1, len(payload))
                self.assertEqual(live["parallel"], "1")
                self.assertGreater(int(live["recv_Bps"]), 0)
                self.assertGreater(int(live["write_Bps"]), 0)
                time.sleep(0.03)
                paused = observe(1, len(payload))
                for key in ("recv_us", "empty_us", "wall_us"):
                    self.assertGreater(int(paused[key]), int(live[key]))
                self.assertEqual(paused["write_us"], live["write_us"])
                self.assertEqual(paused["full_us"], "0")
                reply = monitor.sendcmd("SITE STORSTAT RX")
                rows = reply.splitlines()
                self.assertEqual(rows[0], f"211-RXQ2 id={first['id']} samples=50 rx_error=0")
                self.assertEqual(rows[-1], "211 End")
                self.assertNotIn("private.bin", reply)
                self.assertEqual(len(rows), 52)
                samples = [dict(item.split("=") for item in row.split())
                           for row in rows[1:-1]]
                for sample in samples:
                    self.assertEqual(sample["unread"], "0")
                    self.assertEqual(int(sample["received"]), len(payload))
                    self.assertEqual(sample["recv_calls"], paused["recv_calls"])
                    self.assertGreaterEqual(int(sample["query_us"]), 0)
                self.assertGreater(int(samples[-1]["age_us"]), 900000)
                self.assertGreater(int(samples[-1]["wall_us"]), int(samples[0]["wall_us"]))
                other.cwd(str(self.root))
                other.voidcmd("TYPE I")
                with other.transfercmd("STOR second.bin") as second:
                    second.sendall(b"side")
                    self.assertNotEqual(observe(2, 4)["id"], first["id"])
                    with self.assertRaisesRegex(ftplib.error_temp, "^450"):
                        monitor.sendcmd("SITE STORSTAT RX")
                other.voidresp()
                self.assertEqual(observe(1, len(payload))["id"], first["id"])
            self.ftp.voidresp()
            final = observe(0, len(payload))
            self.assertEqual(final["state"], "last")
            self.assertEqual(final["id"], first["id"])
            self.assertEqual(int(final["written"]), len(payload))
            self.assertGreater(int(final["recv_calls"]), int(paused["recv_calls"]))
            self.assertGreaterEqual(int(final["recv_lock_us"]), int(final["max_recv_lock_us"]))
            self.assertLessEqual(int(final["recv_us"]) + int(final["recv_lock_us"]),
                                 int(final["wall_us"]))
            self.assertEqual(final, observe(0, len(payload)))
            with self.assertRaisesRegex(ftplib.error_temp, "^450"):
                monitor.sendcmd("SITE STORSTAT RX")
        self.assertEqual(target.read_bytes(), prefix + payload)

    def test_append_creates_and_preserves_contents(self):
        target = self.root / "append.bin"
        self.ftp.storbinary("APPE append.bin", io.BytesIO(b"first"))
        self.ftp.storbinary("APPE append.bin", io.BytesIO())
        self.ftp.storbinary("APPE append.bin", io.BytesIO(b"second"))
        self.assertEqual(target.read_bytes(), b"firstsecond")

    def test_append_ignores_restart_marker(self):
        target = self.root / "append.bin"
        target.write_bytes(b"original")
        self.ftp.storbinary("APPE append.bin", io.BytesIO(b"tail"), rest=2)
        self.assertEqual(target.read_bytes(), b"originaltail")
        self.assertEqual(self.download("append.bin"), b"originaltail")

    def test_overlapping_append_sessions(self):
        for initial in (b"", b"prefix"):
            with self.subTest(initial=initial):
                target = self.root / "shared.bin"
                target.write_bytes(initial)
                with self.connect() as other:
                    other.cwd(str(self.root))
                    self.ftp.voidcmd("TYPE I")
                    other.voidcmd("TYPE I")
                    # Both commands open the file before either sends data.
                    with self.ftp.transfercmd("APPE shared.bin") as first:
                        with other.transfercmd("APPE shared.bin") as second:
                            first.sendall(b"A" * 4096)
                            first.shutdown(socket.SHUT_WR)
                            self.ftp.voidresp()
                            second.sendall(b"B" * 4096)
                            second.shutdown(socket.SHUT_WR)
                            other.voidresp()
                self.assertEqual(target.read_bytes(), initial + b"A" * 4096 + b"B" * 4096)

    def test_failed_data_connection_preserves_file(self):
        target = self.root / "keep.bin"
        target.write_bytes(b"keep these contents")
        # Reserve an unlistening local port so connect fails immediately.
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            self.ftp.sendport("127.0.0.1", unused.getsockname()[1])
            self.ftp.putcmd("STOR keep.bin")
            self.assertTrue(self.ftp.getresp().startswith("150"))
            with self.assertRaises(ftplib.error_perm):
                self.ftp.getresp()
        self.assertEqual(target.read_bytes(), b"keep these contents")
        self.assertTrue(self.ftp.voidcmd("NOOP").startswith("200"))

    def test_symlink_upload_is_rejected(self):
        target = self.root / "keep.bin"
        target.write_bytes(b"keep")
        (self.root / "link.bin").symlink_to(target)
        for command in ("STOR", "APPE"):
            with self.subTest(command=command):
                with self.assertRaises(ftplib.error_perm):
                    self.ftp.storbinary(command + " link.bin", io.BytesIO(b"new"))
                self.assertEqual(target.read_bytes(), b"keep")


def compare_uploads(serial, pipeline):
    """Alternate both binaries on the same host. Timings are informational."""
    payload = random.Random(42).randbytes(64 * 1024 * 1024)
    samples = {"serial": [], "pipeline": []}
    pairs = [("serial", serial), ("pipeline", pipeline)]
    with tempfile.TemporaryDirectory(prefix="ftpsrv-compare-") as folder:
        target = Path(folder) / "upload.bin"
        for trial in range(6):
            for label, binary in (pairs if trial % 2 == 0 else reversed(pairs)):
                Transfers.binary = str(Path(binary).resolve())
                try:
                    Transfers.setUpClass()
                    with Transfers.connect() as ftp:
                        ftp.cwd(folder)
                        source = io.BytesIO(payload)
                        start = time.perf_counter()
                        ftp.storbinary("STOR upload.bin", source, blocksize=262144)
                        elapsed = time.perf_counter() - start
                        if target.read_bytes() != payload:
                            raise ValueError(f"{label} upload content mismatch")
                        target.unlink()
                        if trial:  # Exclude the first pair as warm-up.
                            samples[label].append(len(payload) / elapsed / 1e6)
                finally:
                    Transfers.doClassCleanups()
    for label, rates in samples.items():
        print(f"Linux loopback {label} median {statistics.median(rates):.1f} MB/s "
              f"over {len(rates)} verified uploads, samples {[round(r, 1) for r in rates]}")


if __name__ == "__main__" and sys.argv[1:2] == ["--compare"]:
    compare_uploads(*sys.argv[2:])
elif __name__ == "__main__":
    Transfers.binary = str(Path(sys.argv.pop(1)).resolve())
    unittest.main(verbosity=2)
