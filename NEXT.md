<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->
**Read this first**

- **Deleting a claim of the class `standard` now removes its data**, as its volume's reclaim policy (`Delete`) says. Until now the data stayed on the node, and a claim made again under the same name found it. To keep it, set the volume to `Retain` before you delete the claim ([how](https://github.com/pszymkowiak/kib/blob/main/docs/running.md)). Volumes made up to 0.5.70 are left as they are: kib never removes their data. It begins once every node runs this release, and only with kib's own API server: other provisioners' volumes are theirs. ([#45](https://github.com/pszymkowiak/kib/pull/45))
- **Servers installed with `KIB_TLS=self-signed`: run the same `install.sh` line again.** Their certificate did not name the `kubernetes` Service, so a pod that checks it, as operators and controllers do, refused the API. An update of kib does not change certificates; the server's log says it when yours lacks these names. The CA, the token and the nodes stay as they are ([how](https://github.com/pszymkowiak/kib/blob/main/docs/install.md)). ([#45](https://github.com/pszymkowiak/kib/pull/45))

**Right**

- A claim that names its volume (`volumeName`), or asks for no class (`storageClassName: ""`), is bound to a volume made by hand. It stayed Pending for ever. ([#45](https://github.com/pszymkowiak/kib/pull/45))

**Measured again**

- In place of kubelet on the same five nodes, kib 0.5.70 takes 4.3 MiB per pod, 90 % less; its agents take half of what 0.5.65's did ([figures](https://github.com/pszymkowiak/kib/blob/main/docs/benchmarks.md)). ([#45](https://github.com/pszymkowiak/kib/pull/45))
