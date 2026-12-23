#!/usr/bin/env python3
"""docs/demo.gif: kib installed on a bare Debian and its first pods, in a real terminal.

Nothing is written here but the commands: a container with systemd (hack/demo/Dockerfile)
stands for the machine, the published release is installed in it with the README's line, and
what the terminal shows is recorded as it comes, in real time (only the typing is played).
The demo's kib cannot reach PostHog, so as not to count as an installation.

Needs docker, python3 and agg (https://github.com/asciinema/agg).
   python3 hack/demo/record.py                 writes docs/demo.gif
   python3 hack/demo/record.py --cast FILE     also keeps the recording (asciicast v2)"""
import codecs, json, os, pty, select, struct, subprocess, sys, termios, fcntl, time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
COLS, ROWS, NAME = 104, 24, "kibdemo"
MARK = b"\x1b]133;A\x07"  # the prompt's, not shown: the command before it has ended
PS1 = r"\[\e]133;A\a\]\[\e[1;34m\]homelab\[\e[0m\]:~# "
# (seconds to look at the result, the command)
STEPS = [
    (1.0, "# A bare Debian 13. One line installs Kubernetes:"),
    (1.5, "curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sh"),
    (0.2, "clear"),
    (0.3, "export KUBECONFIG=/etc/kib/admin.kubeconfig"),
    (1.2, "kubectl get nodes"),
    (0.3, "kubectl create deployment web --image=nginx --replicas=3"),
    (0.6, "kubectl rollout status deployment/web"),
    (1.8, "kubectl get pods"),
    (0.6, "# All of kib, in kB: the control plane, the node, and an init in each container"),
    (4.0, "ps -C kib,init -o rss,args"),
]


def docker(*a, **k):
    return subprocess.run(["docker", *a], check=True, stdout=subprocess.PIPE, text=True, **k).stdout.strip()


def machine():
    subprocess.run(["docker", "rm", "-fv", NAME], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    docker("build", "-q", "-t", f"{NAME}:base", os.path.join(ROOT, "hack", "demo"))
    docker("run", "-d", "--privileged", "--cgroupns=private", "--name", NAME, "--hostname", "homelab", "--tmpfs", "/run", "--tmpfs", "/run/lock",
           "-v", "/var/lib/kib", "--add-host", "us.i.posthog.com:127.0.0.1", f"{NAME}:base")
    for _ in range(60):
        if subprocess.run(["docker", "exec", NAME, "systemctl", "is-active", "-q", "multi-user.target"]).returncode == 0:
            return
        time.sleep(0.5)
    sys.exit("the container's systemd did not start")


def record():
    pid, fd = pty.fork()
    if pid == 0:
        os.execvp("docker", ["docker", "exec", "-it", "-w", "/root", "-e", "TERM=xterm-256color", "-e", f"PS1={PS1}", NAME, "bash", "--norc", "--noprofile"])
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", ROWS, COLS, 0, 0))
    start, events, seen, text = time.time(), [], bytearray(), codecs.getincrementaldecoder("utf-8")("replace")

    def read(until, limit):
        """Reads until the prompt (or for `limit` seconds): whether the prompt came."""
        end = time.time() + limit
        while time.time() < end:
            if until and MARK in seen:
                del seen[:]
                return True
            if select.select([fd], [], [], min(0.05, max(0, end - time.time())))[0]:
                b = os.read(fd, 65536)
                seen.extend(b)
                events.append((time.time() - start, text.decode(b.replace(MARK, b""))))
        return not until

    if not read(True, 20):
        sys.exit("no prompt")
    del events[:]
    start = time.time()
    events.append((0.0, "\x1b[H\x1b[2J\x1b[1;34mhomelab\x1b[0m:~# "))
    for pause, command in STEPS:
        for c in command:
            os.write(fd, c.encode())
            read(False, 0.022)
        read(False, 0.25)
        del seen[:]
        os.write(fd, b"\r")
        if not read(True, 120):
            sys.exit(f"`{command}` did not end in 2 minutes")
        read(False, pause)
    os.write(fd, b"\x04")
    os.close(fd)
    os.waitpid(pid, 0)
    return events


def main():
    cast = sys.argv[sys.argv.index("--cast") + 1] if "--cast" in sys.argv else os.path.join(ROOT, "docs", "demo.cast")
    machine()
    try:
        events = record()
        version = docker("exec", NAME, "kib", "--version")
    finally:
        subprocess.run(["docker", "rm", "-fv", NAME], stdout=subprocess.DEVNULL)
    with open(cast, "w") as f:
        f.write(json.dumps({"version": 2, "width": COLS, "height": ROWS, "title": version}) + "\n")
        for t, s in events:
            f.write(json.dumps([round(t, 3), "o", s], ensure_ascii=False) + "\n")
    out = os.environ.get("OUT", os.path.join(ROOT, "docs", "demo.gif"))
    subprocess.run([os.environ.get("AGG", "agg"), "--quiet", "--theme", "github-dark", "--font-size", "16", "--fps-cap", "12", "--idle-time-limit", "60", "--last-frame-duration", "4", cast, out], check=True)
    if "--cast" not in sys.argv:
        os.remove(cast)
    print(f"{version}: {events[-1][0]:.0f} s, {os.path.getsize(out) // 1024} kB, {out}")


if __name__ == "__main__":
    main()
