"""Thin stdlib-only wrapper around the `obscura` binary."""

import json
import os
import shutil
import socket
import subprocess
import time
from contextlib import contextmanager


class ObscuraError(RuntimeError):
    pass


class Obscura:
    def __init__(self, binary=None, *, ignore_certificate_errors=False,
                 allow_private_network=False, stealth=False, proxy=None,
                 user_agent=None):
        self.binary = binary or os.environ.get("OBSCURA_BIN") or shutil.which("obscura")
        if not self.binary:
            raise ObscuraError("obscura binary not found; pass binary= or set OBSCURA_BIN")
        self._args = []
        if ignore_certificate_errors:
            self._args.append("--ignore-certificate-errors")
        if allow_private_network:
            self._args.append("--allow-private-network")
        if stealth:
            self._args.append("--stealth")
        if proxy:
            self._args += ["--proxy", proxy]
        if user_agent:
            self._args += ["--user-agent", user_agent]

    def _fetch(self, url, extra, timeout, wait):
        cmd = [self.binary, *self._args, "fetch", "--quiet",
               "--timeout", str(timeout), *extra]
        if wait is not None:
            cmd += ["--wait", str(wait)]
        cmd += ["--", url]
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=timeout + (wait or 5) + 10)
        except subprocess.TimeoutExpired as e:
            raise ObscuraError(f"timed out fetching {url}") from e
        if proc.returncode != 0:
            raise ObscuraError(proc.stderr.decode(errors="replace").strip())
        return proc.stdout

    def fetch(self, url, dump="html", *, selector=None, timeout=30, wait=None):
        """Return the page as `html`, `text`, `links`, `markdown`, `assets`,
        `cookies` (str) or `original` (bytes)"""
        extra = ["--dump", dump]
        if selector:
            extra += ["--selector", selector]
        out = self._fetch(url, extra, timeout, wait)
        return out if dump == "original" else out.decode(errors="replace")

    def evaluate(self, url, expression, *, timeout=30, wait=None):
        """Run a JS expression on the loaded page and return the printed result"""
        out = self._fetch(url, ["--eval", expression], timeout, wait)
        return out.decode(errors="replace").rstrip("\n")

    def cookies(self, url, **kwargs):
        return json.loads(self.fetch(url, "cookies", **kwargs))

    @contextmanager
    def serve(self, port=9222, startup_timeout=10):
        """Run the CDP server, yielding its endpoint for Playwright/Puppeteer"""
        proc = subprocess.Popen([self.binary, *self._args, "serve", "--port", str(port)],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + startup_timeout
            while True:
                if proc.poll() is not None:
                    raise ObscuraError(f"obscura serve exited with {proc.returncode}")
                try:
                    socket.create_connection(("127.0.0.1", port), 0.2).close()
                    break
                except OSError:
                    if time.monotonic() > deadline:
                        raise ObscuraError("obscura serve did not start in time")
                    time.sleep(0.05)
            yield f"http://127.0.0.1:{port}"
        finally:
            proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
