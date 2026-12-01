#!/usr/bin/env python3
"""Compare POSIX Kit binaries from process launch to the first complete editor frame."""

import argparse
import errno
import fcntl
import multiprocessing
import os
from pathlib import Path
import pty
import re
import select
import statistics
import struct
import subprocess
import tempfile
import termios
import time
from http.server import BaseHTTPRequestHandler, HTTPServer


class Models(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != '/api/v1/models':
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(b'{"data":[{"id":"test/model","context_length":4096}]}')

    def log_message(self, *args):
        pass


# Cell size, device status, keyboard enhancements, and device attributes.
REPLIES = {b'\x1b[16t': b'\x1b[6;16;8t', b'\x1b[5n': b'\x1b[0n',
           b'\x1b[?u': b'\x1b[?0u', b'\x1b[c': b'\x1b[?1;2c'}
QUERY = re.compile(b'|'.join(map(re.escape, REPLIES)))
END_FRAME = b'\x1b[?2026l'


def control_terminal():
    os.setsid()
    fcntl.ioctl(0, termios.TIOCSCTTY, 0)


def measure(binary, directory, skills, port):
    root, home = directory / 'workspace', directory / 'home'
    root.mkdir()
    home.mkdir()
    for index in range(skills):
        folder = root / '.agents/skills' / f'skill-{index}'
        folder.mkdir(parents=True)
        (folder / 'SKILL.md').write_text(
            f'---\nname: {folder.name}\ndescription: Skill {index}\n---\nSample skill.\n')
    env = dict(HOME=str(home), PATH='/usr/bin:/bin:/usr/sbin:/sbin', TERM='xterm-256color',
               LANG='en_US.UTF-8', OPENROUTER_API_KEY='benchmark-only',
               OPENROUTER_BASE_URL=f'http://127.0.0.1:{port}/api/v1/chat/completions')
    args = [binary, 'tui', '--provider', 'openrouter', '--model', 'test/model',
            '--credential-store', 'memory']
    master, slave = pty.openpty()
    try:
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 40, 120, 0, 0))
        start = time.monotonic()
        proc = subprocess.Popen(args, cwd=root, env=env, stdin=slave, stdout=slave,
                                stderr=slave, preexec_fn=control_terminal)
    except BaseException:
        os.close(master)
        raise
    finally:
        os.close(slave)
    try:
        output = bytearray()
        elapsed = None
        deadline = start + 15
        while select.select([master], [], [], max(0, deadline - time.monotonic()))[0]:
            try:
                data = os.read(master, 65536)
            except OSError as exc:
                if exc.errno != errno.EIO:  # Linux PTY EOF
                    raise
                break
            if not data:
                break
            received = time.monotonic()
            if received >= deadline:
                break
            previous = len(output)
            output.extend(data)
            # Include queries/markers split between reads, without answering twice.
            for query in QUERY.finditer(output, max(0, previous - max(map(len, REPLIES)) + 1)):
                if query.end() > previous:
                    os.write(master, REPLIES[query.group()])
            end = output.find(END_FRAME, max(0, previous - len(END_FRAME) + 1))
            if elapsed is None and end >= 0:
                elapsed = (received - start) * 1000
                frame = output[:end]
                if not all(marker in frame for marker in (b'test/model', b'message kit')):
                    raise RuntimeError(f'{binary}: incomplete first editor frame: {frame[-500:]!r}')
                os.write(master, b'\x03')  # Quit via the real TUI input handler.
                deadline = time.monotonic() + 5
        if elapsed is None or proc.wait(timeout=max(0.01, deadline - time.monotonic())) != 0:
            raise RuntimeError(f'{binary}: startup or exit failed: {output[-500:]!r}')
        return elapsed
    finally:
        proc.kill()  # No-op after a successful wait; never leave a failed sample running.
        proc.wait()
        os.close(master)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('before', type=Path)
    parser.add_argument('after', type=Path)
    parser.add_argument('--runs', type=int, default=8, help='measured pairs after one warmup pair')
    parser.add_argument('--skills', type=int, default=0, help='generated workspace skills per launch')
    args = parser.parse_args()
    if args.runs < 1 or args.skills < 0:
        parser.error('--runs must be positive and --skills nonnegative')
    binaries = [args.before.resolve(strict=True), args.after.resolve(strict=True)]
    samples = [[], []]
    with HTTPServer(('127.0.0.1', 0), Models) as server:
        # Keep the parent single-threaded when launching children with a controlling PTY.
        worker = multiprocessing.get_context('fork').Process(target=server.serve_forever)
        worker.start()
        try:
            for pair in range(args.runs + 1):
                for side in ((0, 1) if pair % 2 == 0 else (1, 0)):
                    with tempfile.TemporaryDirectory() as directory:
                        ms = measure(binaries[side], Path(directory), args.skills, server.server_port)
                    if pair:
                        samples[side].append(ms)
        finally:
            worker.terminate()
            worker.join()
    for label, binary, times in zip(('before', 'after'), binaries, samples):
        print(f'{label} {binary}: median {statistics.median(times):.2f} ms; '
              f'samples (ms): {", ".join(f"{v:.2f}" for v in times)}')


if __name__ == '__main__':
    main()
