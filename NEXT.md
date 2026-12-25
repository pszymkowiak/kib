<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->
**Read this first**

- **Limits on a pod's disk space are now enforced.** A pod past an `emptyDir`'s `sizeLimit` or its containers' `ephemeral-storage` limits is evicted, as under kubelet, and what its `emptyDir`s held is lost. One that is past a limit already is evicted within a minute or so of the update. Until now such a limit did nothing. ([#40](https://github.com/pszymkowiak/kib/pull/40))

**Lighter**

- Counting the files of pods that keep hundreds of thousands of them (CI runners, docker's data) costs about 1 % of a core at most. It took 6 to 10 %. ([#39](https://github.com/pszymkowiak/kib/pull/39))

**Right**

- A pod that is over gives its `emptyDir`s back to the disk at once, no longer only when it is deleted. ([#40](https://github.com/pszymkowiak/kib/pull/40))
- The size of a volume of more than a million files is right: it showed less than it held. ([#39](https://github.com/pszymkowiak/kib/pull/39))
