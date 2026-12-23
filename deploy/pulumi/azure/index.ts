// A kib cluster on Azure, as deploy/terraform/azure: the control plane on 1, 3 or 5 VMs
// (Raft) behind a Standard Load Balancer, the nodes in a Flexible scale set that installs kib
// at boot; the CA, token and service-account key made by server 1, kept in two Key Vaults.
// Written with @pulumi/azure (the azurerm provider's resources, one for one with Terraform's).
import * as pulumi from "@pulumi/pulumi";
import * as azure from "@pulumi/azure";
import * as random from "@pulumi/random";
import { raftPeers, serverIps, userData } from "../userdata";

const cfg = new pulumi.Config();
const location = azure.config.location ?? "westeurope";
const name = cfg.get("name") ?? "kib";
if (!/^[a-z][a-z0-9]{1,11}$/.test(name)) {
    throw new Error("name: 2 to 12 lowercase letters and digits (it prefixes the Key Vault names)");
}
const kibVersion = cfg.get("kibVersion") ?? "0.5.68";
// "off": kib sends no usage statistics (TELEMETRY.md).
const telemetry = cfg.get("telemetry") ?? "on";
const kibSha256 = cfg.get("kibSha256") ?? "";
const kibDownloadUrl = cfg.get("kibDownloadUrl") ?? "";
const servers = cfg.getNumber("servers") ?? 1;
if (![1, 3, 5].includes(servers)) {
    throw new Error("servers must be 1, 3 or 5");
}
const serverSize = cfg.get("serverSize") ?? "Standard_B2s";
const nodeSize = cfg.get("nodeSize") ?? "Standard_B2s";
// The server runs applications too: with nodesMin 0, the cluster is one VM until there is more to do.
const serverRunsPods = cfg.getBoolean("serverRunsPods") ?? false;
const nodesMin = cfg.getNumber("nodesMin") ?? 1;
const nodesMax = cfg.getNumber("nodesMax") ?? 5;
const nodesDesired = cfg.getNumber("nodesDesired") ?? 2;
const cpuTarget = cfg.getNumber("cpuTarget") ?? 60;
const fromZero = nodesMin === 0;
if (fromZero && (servers !== 1 || !serverRunsPods)) {
    throw new Error("nodesMin 0 needs servers 1 and serverRunsPods true: else no VM runs the applications, and no single CPU says when to add one");
}
const sshPublicKey = cfg.require("sshPublicKey");
// Where kubectl may reach the API from; none by default.
const apiAllowedCidrs = cfg.getObject<string[]>("apiAllowedCidrs") ?? [];
const podNetwork = cfg.get("podNetwork") ?? "10.90";
const vnetCidr = cfg.get("vnetCidr") ?? "10.0.0.0/16";

const subnetCidr = vnetCidr.replace(/^(\d+)\.(\d+)\..*$/, "$1.$2.1.0/24");
const podCidr = `${podNetwork}.0.0/16`;
const ips = serverIps(subnetCidr, servers);
const me = azure.core.getClientConfigOutput();
const suffix = new random.RandomString("suffix", { length: 6, upper: false, special: false });
const vaultNode = pulumi.interpolate`${name}-nd-${suffix.result}`;
const vaultCp = pulumi.interpolate`${name}-cp-${suffix.result}`;
const image = { publisher: "Canonical", offer: "ubuntu-24_04-lts", sku: "server", version: "latest" };

const rg = new azure.core.ResourceGroup(name, { name, location });
const rgArgs = { resourceGroupName: rg.name, location: rg.location };

// The network: no public address on the VMs (outbound through the load balancer).
const vnet = new azure.network.VirtualNetwork(name, { ...rgArgs, name, addressSpaces: [vnetCidr] });
const subnet = new azure.network.Subnet(name, {
    name: "cluster", resourceGroupName: rg.name, virtualNetworkName: vnet.name, addressPrefixes: [subnetCidr],
});
const nsgRules: azure.types.input.network.NetworkSecurityGroupSecurityRule[] = [{
    name: "pods", priority: 100, direction: "Inbound", access: "Allow", protocol: "*",
    sourceAddressPrefix: podCidr, sourcePortRange: "*", destinationAddressPrefix: "*", destinationPortRange: "*",
}];
if (apiAllowedCidrs.length > 0) {
    nsgRules.push({
        name: "api", priority: 110, direction: "Inbound", access: "Allow", protocol: "Tcp",
        sourceAddressPrefixes: apiAllowedCidrs, sourcePortRange: "*", destinationAddressPrefix: "*", destinationPortRange: "6443",
    });
}
const nsg = new azure.network.NetworkSecurityGroup(name, { ...rgArgs, name, securityRules: nsgRules });
const nsgAssoc = new azure.network.SubnetNetworkSecurityGroupAssociation(name, { subnetId: subnet.id, networkSecurityGroupId: nsg.id });
// Each node adds its pod range here at boot (kib-route); Pulumi does not manage these routes.
const routes = new azure.network.RouteTable(`${name}-pods`, { ...rgArgs, name: `${name}-pods` }, { ignoreChanges: ["routes"] });
const rtAssoc = new azure.network.SubnetRouteTableAssociation(name, { subnetId: subnet.id, routeTableId: routes.id });

// The load balancer: the API to the servers, and every VM's outbound address.
const pip = new azure.network.PublicIp(`${name}-lb`, { ...rgArgs, name: `${name}-lb`, allocationMethod: "Static", sku: "Standard" });
const lb = new azure.lb.LoadBalancer(name, {
    ...rgArgs, name, sku: "Standard", frontendIpConfigurations: [{ name: "public", publicIpAddressId: pip.id }],
});
const apiPool = new azure.lb.BackendAddressPool("api", { name: "api", loadbalancerId: lb.id });
const outPool = new azure.lb.BackendAddressPool("outbound", { name: "outbound", loadbalancerId: lb.id });
const probe = new azure.lb.Probe("api", { name: "api", loadbalancerId: lb.id, protocol: "Tcp", port: 6443 });
new azure.lb.Rule("api", {
    name: "api", loadbalancerId: lb.id, protocol: "Tcp", frontendPort: 6443, backendPort: 6443,
    frontendIpConfigurationName: "public", backendAddressPoolIds: [apiPool.id], probeId: probe.id, disableOutboundSnat: true,
});
const outbound = new azure.lb.OutboundRule("outbound", {
    name: "outbound", loadbalancerId: lb.id, protocol: "All", backendAddressPoolId: outPool.id,
    frontendIpConfigurations: [{ name: "public" }],
});

// Identities and vaults: servers write both; nodes read the node vault (CA certificate, join key).
const serverId = new azure.authorization.UserAssignedIdentity(`${name}-server`, { ...rgArgs, name: `${name}-server` });
const nodeId = new azure.authorization.UserAssignedIdentity(`${name}-node`, { ...rgArgs, name: `${name}-node` });
const vault = (id: string, vaultName: pulumi.Output<string>) => new azure.keyvault.KeyVault(id, {
    ...rgArgs, name: vaultName, tenantId: me.tenantId, skuName: "standard",
    enableRbacAuthorization: true, softDeleteRetentionDays: 7, purgeProtectionEnabled: false,
});
const kvNode = vault("node", vaultNode);
const kvCp = vault("cp", vaultCp);
const role = (id: string, scope: pulumi.Input<string>, roleName: string, principal: pulumi.Input<string>) =>
    new azure.authorization.Assignment(id, { scope, roleDefinitionName: roleName, principalId: principal });
const serverRoles = [
    role("server-node-vault", kvNode.id, "Key Vault Secrets Officer", serverId.principalId),
    role("server-cp-vault", kvCp.id, "Key Vault Secrets Officer", serverId.principalId),
    role("server-routes", routes.id, "Network Contributor", serverId.principalId),
    // Which machines exist, to delete the Nodes of those that are gone (kib-azure-nodes).
    role("server-reads", rg.id, "Reader", serverId.principalId),
];
const nodeRoles = [
    role("node-vault", kvNode.id, "Key Vault Secrets User", nodeId.principalId),
    role("node-routes", routes.id, "Network Contributor", nodeId.principalId),
];
// You, to read the CA (node vault) and the token (server vault) for kubectl (kubeconfig.sh).
role("me-vault", kvNode.id, "Key Vault Secrets User", me.objectId);
role("me-cp-vault", kvCp.id, "Key Vault Secrets User", me.objectId);

const common = pulumi.all([vaultNode, vaultCp, routes.id]).apply(([vn, vc, rt]) => ({
    KIB_CLOUD: "azure",
    KIB_CLUSTER: name,
    KIB_VERSION: kibVersion,
    KIB_TELEMETRY: telemetry,
    KIB_SERVER_PODS: serverRunsPods ? "on" : "off",
    KIB_SHA256: kibSha256,
    KIB_DOWNLOAD_URL: kibDownloadUrl,
    KIB_POD_NETWORK: podNetwork,
    KIB_SERVERS: ips.join(","),
    KIB_VAULT_NODE: vn,
    KIB_VAULT_SERVER: vc,
    KIB_ROUTE_TABLE_ID: rt,
}));

// The control plane.
const serverVms = ips.map((ip, i) => {
    const nic = new azure.network.NetworkInterface(`${name}-server-${i + 1}`, {
        ...rgArgs, name: `${name}-server-${i + 1}`, ipForwardingEnabled: true,
        ipConfigurations: [{ name: "internal", subnetId: subnet.id, privateIpAddressAllocation: "Static", privateIpAddress: ip }],
    });
    const pools = [apiPool, outPool].map((pool, j) => new azure.network.NetworkInterfaceBackendAddressPoolAssociation(`${name}-server-${i + 1}-${j}`, {
        networkInterfaceId: nic.id, ipConfigurationName: "internal", backendAddressPoolId: pool.id,
    }));
    return new azure.compute.LinuxVirtualMachine(`${name}-server-${i + 1}`, {
        ...rgArgs,
        name: `${name}-server-${i + 1}`,
        size: serverSize,
        adminUsername: "azureuser",
        networkInterfaceIds: [nic.id],
        adminSshKeys: [{ username: "azureuser", publicKey: sshPublicKey }],
        identity: { type: "UserAssigned", identityIds: [serverId.id] },
        osDisk: { caching: "ReadWrite", storageAccountType: "Premium_LRS", diskSizeGb: 30 },
        sourceImageReference: image,
        customData: pulumi.all([common, pip.ipAddress, serverId.clientId]).apply(([c, host, clientId]) => Buffer.from(userData("server", {
            ...c, KIB_RAFT_ID: String(i + 1), KIB_RAFT_PEERS: raftPeers(ips), KIB_API_HOST: host, KIB_AZURE_CLIENT_ID: clientId,
        })).toString("base64")),
    }, { ignoreChanges: ["customData"], dependsOn: [...serverRoles, ...pools, outbound, rtAssoc, nsgAssoc] });
});

// The nodes: a Flexible scale set.
const nodes = new azure.compute.OrchestratedVirtualMachineScaleSet(`${name}-nodes`, {
    ...rgArgs,
    name: `${name}-nodes`,
    skuName: nodeSize,
    instances: nodesDesired,
    platformFaultDomainCount: 1,
    identity: { type: "UserAssigned", identityIds: [nodeId.id] },
    osProfile: {
        customData: pulumi.all([common, nodeId.clientId]).apply(([c, clientId]) =>
            Buffer.from(userData("node", { ...c, KIB_AZURE_CLIENT_ID: clientId })).toString("base64")),
        linuxConfiguration: {
            adminUsername: "azureuser",
            computerNamePrefix: `${name}-node-`,
            disablePasswordAuthentication: true,
            adminSshKeys: [{ username: "azureuser", publicKey: sshPublicKey }],
        },
    },
    networkInterfaces: [{
        name: "nic",
        primary: true,
        enableIpForwarding: true,
        ipConfigurations: [{ name: "internal", primary: true, subnetId: subnet.id, loadBalancerBackendAddressPoolIds: [outPool.id] }],
    }],
    osDisk: { caching: "ReadWrite", storageAccountType: "Premium_LRS", diskSizeGb: 30 },
    sourceImageReference: image,
    // The Terminate scheduled event kib-azure-events drains the node on (5 minutes at most).
    terminationNotification: { enabled: true, timeout: "PT5M" },
}, { ignoreChanges: ["instances"], dependsOn: [...nodeRoles, outbound, ...serverVms] });

// Azure adds and removes the nodes, on a metric: one more when any "Increase" rule holds, one
// fewer when all the "Decrease" rules do. A group without a VM has no CPU to read: with nodesMin
// 0 the server's brings the first node ("ExactCount": up to 1, never down to it), and has to be
// low too for a node to go. A burstable size (Standard_B) out of credits is held at a fifth or so
// of its CPU and would read as idle: its credits count too. See deploy/terraform/azure.
const watch = (of: pulumi.Input<string>, size: string, type = "ChangeCount") => {
    const rule = (up: boolean, metricName: string, operator: string, threshold: number) => ({
        metricTrigger: {
            metricName, metricResourceId: of, timeGrain: "PT1M", statistic: "Average",
            timeWindow: up ? "PT5M" : "PT10M", timeAggregation: "Average", operator, threshold,
        },
        scaleAction: { direction: up ? "Increase" : "Decrease", type: up ? type : "ChangeCount", value: 1, cooldown: up ? "PT5M" : "PT10M" },
    });
    return [
        rule(true, "Percentage CPU", "GreaterThan", cpuTarget),
        rule(false, "Percentage CPU", "LessThan", Math.floor(cpuTarget / 2)),
        ...(size.startsWith("Standard_B") ? [
            rule(true, "CPU Credits Remaining", "LessThan", 1),
            rule(false, "CPU Credits Remaining", "GreaterThan", 2),
        ] : []),
    ];
};
new azure.monitoring.AutoscaleSetting(`${name}-nodes`, {
    ...rgArgs,
    name: `${name}-nodes`,
    targetResourceId: nodes.id,
    profiles: [{
        name: "cpu",
        // The default is what Azure goes back up to when it cannot read a metric: an empty group has none.
        capacity: { default: fromZero ? 0 : nodesDesired, minimum: nodesMin, maximum: nodesMax },
        rules: [
            ...watch(nodes.id, nodeSize),
            ...(fromZero ? watch(serverVms[0].id, serverSize, "ExactCount") : []),
        ],
    }],
});

export const apiUrl = pulumi.interpolate`https://${pip.ipAddress}:6443`;
export const serverPrivateIps = ips;
export const nodeVault = vaultNode;
export const kubeconfigCommand = pulumi.interpolate`../../kubeconfig.sh azure ${vaultNode} https://${pip.ipAddress}:6443 > kubeconfig && KUBECONFIG=$PWD/kubeconfig kubectl get nodes`;
