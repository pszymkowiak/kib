// A kib cluster on Google Cloud, as deploy/terraform/gcp: the control plane on 1, 3 or 5 VMs
// (Raft) behind an external passthrough Network Load Balancer, the nodes in a regional
// Managed Instance Group that installs kib at boot; the CA, token and service-account key
// made by server 1, kept in Secret Manager.
import * as pulumi from "@pulumi/pulumi";
import * as gcp from "@pulumi/gcp";
import { raftPeers, serverIps, userData } from "../userdata";

const cfg = new pulumi.Config();
const project = gcp.config.project ?? cfg.require("project");
const region = gcp.config.region ?? "europe-west1";
const zone = cfg.get("zone") ?? `${region}-b`;
const name = cfg.get("name") ?? "kib";
const kibVersion = cfg.get("kibVersion") ?? "0.5.68";
// "off": kib sends no usage statistics (TELEMETRY.md).
const telemetry = cfg.get("telemetry") ?? "on";
const kibSha256 = cfg.get("kibSha256") ?? "";
const kibDownloadUrl = cfg.get("kibDownloadUrl") ?? "";
const servers = cfg.getNumber("servers") ?? 1;
if (![1, 3, 5].includes(servers)) {
    throw new Error("servers must be 1, 3 or 5");
}
const serverType = cfg.get("serverType") ?? "e2-medium";
const nodeType = cfg.get("nodeType") ?? "e2-medium";
// The server runs applications too: with nodesMin 0, the cluster is one VM until there is more to do.
const serverRunsPods = cfg.getBoolean("serverRunsPods") ?? false;
const nodesMin = cfg.getNumber("nodesMin") ?? 1;
const nodesMax = cfg.getNumber("nodesMax") ?? 5;
const cpuTarget = cfg.getNumber("cpuTarget") ?? 60;
const fromZero = nodesMin === 0;
if (fromZero && (servers !== 1 || !serverRunsPods)) {
    throw new Error("nodesMin 0 needs servers 1 and serverRunsPods true: else no VM runs the applications");
}
// The CPUs a type sustains, for those that share them: they show 1 or 2, and one that has all it
// may get still sees half of it idle. kib-gcp-size counts these.
const sharedCpus: Record<string, number> = { "e2-micro": 0.25, "e2-small": 0.5, "e2-medium": 1, "f1-micro": 0.2, "g1-small": 0.5 };
const sshPublicKey = cfg.get("sshPublicKey") ?? "";
const sshAllowedCidrs = cfg.getObject<string[]>("sshAllowedCidrs") ?? [];
// Where kubectl may reach the API from; none by default.
const apiAllowedCidrs = cfg.getObject<string[]>("apiAllowedCidrs") ?? [];
const podNetwork = cfg.get("podNetwork") ?? "10.90";
const subnetCidr = cfg.get("subnetCidr") ?? "10.0.1.0/24";

const podCidr = `${podNetwork}.0.0/16`;
const ips = serverIps(subnetCidr, servers);
const secretNames = ["ca-crt", "token", "ca-key", "sa-key", "join-key"];
const image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64";
const sshKeys: Record<string, string> = sshPublicKey ? { "ssh-keys": `ubuntu:${sshPublicKey}` } : {};
const common: Record<string, string> = {
    KIB_CLOUD: "gcp",
    KIB_CLUSTER: name,
    KIB_VERSION: kibVersion,
    KIB_TELEMETRY: telemetry,
    KIB_SERVER_PODS: serverRunsPods ? "on" : "off",
    // The server tells Google how many VMs the group should have (kib-gcp-size).
    KIB_GROUP_FROM_ZERO: fromZero ? "on" : "off",
    KIB_CPU_TARGET: String(cpuTarget),
    KIB_SERVER_CPUS: String(sharedCpus[serverType] ?? 0),
    KIB_NODE_CPUS: String(sharedCpus[nodeType] ?? 0),
    KIB_SHA256: kibSha256,
    KIB_DOWNLOAD_URL: kibDownloadUrl,
    KIB_POD_NETWORK: podNetwork,
    KIB_SERVERS: ips.join(","),
    KIB_PROJECT: project,
    KIB_SECRET_PREFIX: `${name}-`,
    // A deleted VM gets about 90 s of shutdown.
    KIB_DRAIN_TIMEOUT: "60",
};

// The network: each VM's pod network is an alias IP range of the pods' secondary range.
const net = new gcp.compute.Network(name, { name, autoCreateSubnetworks: false });
const subnet = new gcp.compute.Subnetwork(name, {
    name, network: net.id, region, ipCidrRange: subnetCidr,
    secondaryIpRanges: [{ rangeName: "pods", ipCidrRange: podCidr }],
});
const router = new gcp.compute.Router(name, { name, network: net.id, region });
const nat = new gcp.compute.RouterNat(name, {
    name, router: router.name, region, natIpAllocateOption: "AUTO_ONLY", sourceSubnetworkIpRangesToNat: "ALL_SUBNETWORKS_ALL_IP_RANGES",
});
new gcp.compute.Firewall(`${name}-internal`, {
    name: `${name}-internal`, network: net.id, sourceRanges: [subnetCidr, podCidr], targetTags: [name], allows: [{ protocol: "all" }],
});
new gcp.compute.Firewall(`${name}-api`, {
    name: `${name}-api`, network: net.id, targetTags: [`${name}-server`], allows: [{ protocol: "tcp", ports: ["6443"] }],
    sourceRanges: [...apiAllowedCidrs, "35.191.0.0/16", "209.85.152.0/22", "209.85.204.0/22"],
});
if (sshAllowedCidrs.length > 0) {
    new gcp.compute.Firewall(`${name}-ssh`, {
        name: `${name}-ssh`, network: net.id, sourceRanges: sshAllowedCidrs, targetTags: [name], allows: [{ protocol: "tcp", ports: ["22"] }],
    });
}

// The secrets, empty: server 1 adds their versions.
const secrets: Record<string, gcp.secretmanager.Secret> = {};
for (const s of secretNames) {
    secrets[s] = new gcp.secretmanager.Secret(`${name}-${s}`, { secretId: `${name}-${s}`, replication: { auto: {} } });
}

// Identities: servers read and add to the secrets; nodes read the CA certificate and the join key.
const serverSa = new gcp.serviceaccount.Account(`${name}-server`, { accountId: `${name}-server`, displayName: "kib control plane" });
const nodeSa = new gcp.serviceaccount.Account(`${name}-node`, { accountId: `${name}-node`, displayName: "kib node" });
const serverIam = secretNames.flatMap((s) => ["roles/secretmanager.secretAccessor", "roles/secretmanager.secretVersionAdder"].map((r) =>
    new gcp.secretmanager.SecretIamMember(`${name}-server-${s}-${r.split(".")[1]}`, {
        secretId: secrets[s].id, role: r, member: pulumi.interpolate`serviceAccount:${serverSa.email}`,
    })));
// With a group that starts from nothing, the server writes the metric its autoscaler follows.
// The cluster's own metric: two in one project do not delete each other's.
const groupSizeMetric = `custom.googleapis.com/kib/${name.replace(/-/g, "_")}/group_size`;
const groupSize: pulumi.Resource[] = [];
if (fromZero) {
    // The first value would make it: declared here to be deleted with the rest, after the server,
    // whose next value would make it again. The autoscaler says CUSTOM_METRIC_INVALID until some
    // time after the first value, a minute after the server's boot, and follows it all the same.
    groupSize.push(new gcp.monitoring.MetricDescriptor(`${name}-group-size`, {
        type: groupSizeMetric,
        displayName: "kib: VMs needed beside the server",
        description: "Written every minute by the server of a kib cluster whose group may be empty; label group_name.",
        metricKind: "GAUGE", valueType: "INT64",
        labels: [{ key: "group_name" }],
    }));
    new gcp.projects.IAMMember(`${name}-server-metrics`, {
        project, role: "roles/monitoring.metricWriter", member: pulumi.interpolate`serviceAccount:${serverSa.email}`,
    });
}
const nodeIam = ["ca-crt", "join-key"].map((s) => new gcp.secretmanager.SecretIamMember(`${name}-node-${s}`, {
    secretId: secrets[s].id, role: "roles/secretmanager.secretAccessor", member: pulumi.interpolate`serviceAccount:${nodeSa.email}`,
}));

// The API's load balancer, for clients; nodes talk to the servers directly.
const address = new gcp.compute.Address(`${name}-api`, { name: `${name}-api`, region });

// The control plane.
const serverVms = ips.map((ip, i) => new gcp.compute.Instance(`${name}-server-${i + 1}`, {
    name: `${name}-server-${i + 1}`,
    zone,
    machineType: serverType,
    canIpForward: true,
    tags: [name, `${name}-server`],
    bootDisk: { initializeParams: { image, size: 30, type: "pd-balanced" } },
    networkInterfaces: [{
        subnetwork: subnet.id, networkIp: ip, aliasIpRanges: [{ ipCidrRange: "/24", subnetworkRangeName: "pods" }],
    }],
    serviceAccount: { email: serverSa.email, scopes: ["cloud-platform"] },
    metadata: address.address.apply((host) => ({
        ...sshKeys,
        "user-data": userData("server", { ...common, KIB_RAFT_ID: String(i + 1), KIB_RAFT_PEERS: raftPeers(ips), KIB_API_HOST: host }),
    })),
}, { ignoreChanges: ["metadata", "bootDisk"], dependsOn: [...serverIam, nat, ...groupSize] }));

const group = new gcp.compute.InstanceGroup(`${name}-servers`, {
    name: `${name}-servers`, zone, instances: serverVms.map((vm) => vm.selfLink),
});
const hc = new gcp.compute.RegionHealthCheck(`${name}-api`, { name: `${name}-api`, region, tcpHealthCheck: { port: 6443 } });
const backend = new gcp.compute.RegionBackendService(`${name}-api`, {
    name: `${name}-api`, region, protocol: "TCP", loadBalancingScheme: "EXTERNAL", healthChecks: hc.id,
    backends: [{ group: group.id, balancingMode: "CONNECTION" }],
});
new gcp.compute.ForwardingRule(`${name}-api`, {
    name: `${name}-api`, region, ipAddress: address.address, ipProtocol: "TCP", ports: ["6443"],
    loadBalancingScheme: "EXTERNAL", backendService: backend.id,
});

// The nodes.
const template = new gcp.compute.InstanceTemplate(`${name}-node`, {
    namePrefix: `${name}-node-`,
    machineType: nodeType,
    canIpForward: true,
    tags: [name],
    disks: [{ sourceImage: image, diskSizeGb: 30, diskType: "pd-balanced", boot: true, autoDelete: true }],
    networkInterfaces: [{ subnetwork: subnet.id, aliasIpRanges: [{ ipCidrRange: "/24", subnetworkRangeName: "pods" }] }],
    serviceAccount: { email: nodeSa.email, scopes: ["cloud-platform"] },
    metadata: { ...sshKeys, "user-data": userData("node", common) },
});
const mig = new gcp.compute.RegionInstanceGroupManager(`${name}-nodes`, {
    name: `${name}-nodes`,
    region,
    baseInstanceName: `${name}-node`,
    versions: [{ instanceTemplate: template.id }],
}, { dependsOn: [...serverVms, ...nodeIam] });

// Google adds and removes the nodes, on a metric: the group's average CPU, or, for a group that
// may be empty and has none, how many VMs the server says are needed (kib-gcp-size).
new gcp.compute.RegionAutoscaler(`${name}-nodes`, {
    name: `${name}-nodes`,
    region,
    target: mig.id,
    autoscalingPolicy: {
        minReplicas: nodesMin, maxReplicas: nodesMax, cooldownPeriod: 180,
        ...(fromZero ? {
            metrics: [{
                name: groupSizeMetric,
                filter: `metric.labels.group_name = "${name}-nodes" AND resource.type = "global"`,
                singleInstanceAssignment: 1,
            }],
        } : { cpuUtilization: { target: cpuTarget / 100 } }),
    },
}, { dependsOn: groupSize });

export const apiUrl = pulumi.interpolate`https://${address.address}:6443`;
export const serverPrivateIps = ips;
export const kubeconfigCommand = pulumi.interpolate`../../kubeconfig.sh gcp ${project} ${name}- https://${address.address}:6443 > kubeconfig && KUBECONFIG=$PWD/kubeconfig kubectl get nodes`;
