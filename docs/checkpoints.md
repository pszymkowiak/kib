# Checkpoints

A node answers kubelet's checkpoint API (ContainerCheckpoint, KEP-2008):
`POST /checkpoint/<namespace>/<pod>/<container>` on its port 10250, directly
(a token is authorized for `nodes/checkpoint`, as kubelet does) or through the
API server's `nodes/<node>/proxy/checkpoint/...`. The container is dumped by
crun with CRIU and keeps running; the archive is where kubelet writes it,
`/var/lib/kubelet/checkpoints/checkpoint-<pod>_<namespace>-<container>-<time>.tar`,
laid out as CRI-O's (`checkpoint/`, `config.dump`, `spec.dump`,
`rootfs-diff.tar`, `deleted.files`), and the answer is `{"items":["<path>"]}`.
The node needs `criu` and `libcriu2` (Debian's names); without them the answer
is a 500 saying so.

```
kubectl create --raw /api/v1/nodes/n1/proxy/checkpoint/default/web/nginx -f /dev/null
curl -k -X POST -H "Authorization: Bearer $TOKEN" https://n1:10250/checkpoint/default/web/nginx
```

A container whose `image` is the path of such an archive on its node (in
`/var/lib/kubelet/checkpoints`) is restored from it, not started: over the
image it was taken from (pulled by digest), with the files it changed and
removed, its processes and memory as they were (a counter goes on from where
it was); restarted, it is restored again. Not CRI-O's images made of an
archive: CRIU restores as root what its images say, so only the node's own
archives are taken.

A command that is PID 1 itself ([pid1.md](pid1.md)) is checkpointed and restored
as such, whatever the restoring pod's annotations say: its output is pipes that
the restored one gets anew, and no init is in the dump.

Limits: only containers started by kib 0.5.26 or later (their init lets go of
the node's log file while CRIU dumps, and takes the new one after a restore;
older ones get a 500 until they restart), and since kib was last updated on the node (the
same 500: their init is no longer there to restore them with); a restore checked with the same kib
binary only (the init's executable is part of the dump: `src/hold`, bound at `/.kib/init`, or at
`/.kib/hold` up to 0.5.68 and with a terminal; an older kib cannot give a restored container the first); `stdin: true`
containers cannot be dumped (their stdin is a FIFO of the node's); kubelet's `timeout` parameter is not applied.
