# Who is PID 1 in a container

Under kubelet the container's command is PID 1. Under kib, PID 1 is kib's own
init and the command its child (the init is `src/hold`, a program of 30 kB that
starts the command and stays; with `tty: true` kib itself starts it, then gives it its
place), unless the command needs to be PID 1 itself:
s6-overlay (every linuxserver.io image) stops with `s6-overlay-suexec: fatal:
can only run as pid 1`, and systemd, runit-init, openrc-init and busybox's init
refuse in the same way.

## What was weighed

The exit code of a PID namespace's PID 1 is known only to its parent, which is
outside that namespace; and when PID 1 ends, the kernel kills everything else in
the namespace at once. So with the command as PID 1, nothing inside the container
can write its exit code or finish its log.

| | Command is PID 1 | What it costs |
|---|---|---|
| kib's init is PID 1 (as before) | no | nothing on the node but the container; orphans are reaped for a command that does not, and a command without a SIGTERM handler still stops at once |
| The init forks a helper, then execs the command | yes | the helper dies with PID 1: no exit code, the last lines of the log lost; a child the command does not know |
| A second PID namespace, made by the init | yes | CAP_SYS_ADMIN in the container, another `/proc`; `crun exec` enters the outer namespace, where the command is not PID 1 |
| kib itself the parent | yes | a restarted kib is no longer the parent: the exit code is lost. Reading it through a pidfd (`PIDFD_INFO_EXIT`) needs Linux 6.13 |
| The kernel's process events, or ptrace | yes | events only in the node's first PID namespace, and lost while kib is down; ptrace takes the place of any debugger and slows every signal |
| **A parent on the node, one per container** | yes | one process per container outside it, as containerd's shim; orphans are the command's to reap, and a signal it has no handler for is ignored, SIGTERM included: as under kubelet |

Only the last keeps the exit code across restarts of kib. Given to every
container, it would take away two things the init gives (orphans reaped for
commands that do not; `sh -c "sleep 3600"` stopping at once rather than at the
end of its grace period), and leave every container's log depending on a process
on the node. A command that insists on being PID 1 is an init: it reaps, and
it handles its signals. So it is done where it is needed, and only there.

## Which containers

A container's command is PID 1 when:

- the image holds s6-overlay (`/package/admin/s6-overlay*`, or `/etc/s6/init` of its
  version 2), whatever command the pod gives: a script often ends in `exec /init`; or
- the command, its links followed, is a program named `init`, `systemd`,
  `runit-init`, `openrc-init`, `s6-linux-init` or `s6-svscan`; or
- the pod's annotation `kib.io/command-pid1` says so: `"true"` for all its
  containers, `"false"` for none, or `kib.io/command-pid1-<container>` for one
  ([annotations.md](annotations.md)).

Never with `shareProcessNamespace` or `hostPID`: PID 1 is then another process,
under kubelet too.

## How

`/.kib/init` still starts the container: it applies the image's and the pod's
command, environment, user and working directory, then execs the command in its
own place. On the node, `kib pid1-hold` started it (through crun, as its child
subreaper): it is the command's parent, writes its output to the log in the CRI
format, holds the terminal of `tty: true`, reaps the command and writes its exit
code where the init would have (`/.kib/exit`), then ends. It
outlives kib as the container does, and is the same small program as in the other
containers (`src/hold`): kib starts the command, then executes it in its own place. kib sends the container's stop signal itself,
with no init to translate SIGTERM. Containers already running keep
the init they started with.

## Measured

On 2026-12-19, Linux 6.18 (WSL2), crun 1.21, CRIU 4.1.1, nodes in Docker
(`hack/pid1-e2e.sh`, and checkpoints by hand):

- `lscr.io/linuxserver/openssh-server:latest` (s6-overlay 3.2.1.0): a crash loop,
  exit code 100, on kib 0.5.52; ready with this, with `hostUsers: false` too.
  Deleted, it is gone in 3.2 s (s6-overlay waits 3 s for what it stops).
- A holder has 0.7 MB of memory of its own, as the init it stands in for (0.7 MB).
- 50,000 lines written at once, then an exit: all in the log.
- kib killed with SIGKILL and started again: the same processes, no restart, no
  line of the log lost; the exit code of a container that ended while kib was
  down is written (7).
- A shell counting, its command as PID 1, with and without a terminal:
  checkpointed, then restored, it counts on.

On 2026-12-23, an init that gives its place to `src/hold`: 0.04 MB of memory at rest
instead of 0.6 (`hack/perf.py`, 60 pods).
