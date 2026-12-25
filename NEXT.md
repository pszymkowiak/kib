<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->
**Right**

- `kubectl get` shows the columns Kubernetes gives each kind. kib gave them to ten kinds only: a claim showed its name and its age, and neither its state nor its volume; so did StatefulSets, DaemonSets, Jobs, Ingresses, volumes, events and about fifty kinds in all. A Service of type LoadBalancer shows its address, where it always said `<pending>`; a pod, its init containers' progress (`Init:1/2`) and when it last restarted (`2 (5m ago)`). `kubectl get --sort-by` sorts, where it answered "No resources found". Scripts that cut these lines by column may need a look: `-o json`, `-o jsonpath` and `-o name` have not changed.
- A claim that names no class says the one it got (`standard`), and new objects carry the values Kubernetes writes when they are left out: `volumeMode` of claims and volumes, `suspend` and the history limits of CronJobs, `minReplicas` of autoscalers.
