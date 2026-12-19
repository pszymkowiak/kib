#!/bin/sh
# As kind's node entrypoint does: move ourselves out of the cgroup root so
# containers can get child cgroups with every controller enabled.
if [ -f /sys/fs/cgroup/cgroup.controllers ]; then
  mkdir -p /sys/fs/cgroup/init.scope
  for p in $(cat /sys/fs/cgroup/cgroup.procs); do echo "$p" > /sys/fs/cgroup/init.scope/cgroup.procs 2>/dev/null; done
  for c in $(cat /sys/fs/cgroup/cgroup.controllers); do echo "+$c" > /sys/fs/cgroup/cgroup.subtree_control 2>/dev/null; done
fi
mkdir -p /run/netns
# The iSCSI initiator Longhorn's volumes attach through, as a host runs it (no systemd here).
command -v iscsid > /dev/null && mkdir -p /run/lock/iscsi && iscsid 2> /dev/null
exec /usr/local/bin/kib "$@"
