<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->

**Right**

- A node says which images it has (`status.images` of the Node), as under Kubernetes: the 50 largest, with their names and sizes. kib gave no list, and a node taken over from kubelet kept showing the one kubelet had left. A cluster's kube-scheduler can prefer again a node that already has a pod's image, and tools that read this list see the truth. The images a node already has appear within a minute or two of the update, those no pod uses at their next use.
