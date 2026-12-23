// A kib cluster on AWS, as deploy/terraform/aws: the control plane on 1, 3 or 5 instances
// (Raft) behind a Network Load Balancer, the nodes in an Auto Scaling group that installs kib
// at boot; the CA, token and service-account key made by server 1, kept in Secrets Manager.
import * as pulumi from "@pulumi/pulumi";
import * as aws from "@pulumi/aws";
import { raftPeers, serverIps, userData } from "../userdata";

const cfg = new pulumi.Config();
const region = aws.config.region ?? "eu-west-1";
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
const serverType = cfg.get("serverType") ?? "t3.medium";
const nodeType = cfg.get("nodeType") ?? "t3.medium";
const nodesMin = cfg.getNumber("nodesMin") ?? 1;
const nodesMax = cfg.getNumber("nodesMax") ?? 5;
const nodesDesired = cfg.getNumber("nodesDesired") ?? 2;
const cpuTarget = cfg.getNumber("cpuTarget") ?? 60;
const sshPublicKey = cfg.get("sshPublicKey") ?? "";
const sshAllowedCidrs = cfg.getObject<string[]>("sshAllowedCidrs") ?? [];
// Where kubectl may reach the API from; none by default.
const apiAllowedCidrs = cfg.getObject<string[]>("apiAllowedCidrs") ?? [];
const podNetwork = cfg.get("podNetwork") ?? "10.90";
const vpcCidr = cfg.get("vpcCidr") ?? "10.0.0.0/16";

const tags = { "kib-cluster": name };
// One subnet: EC2 delivers a node's pod traffic within a subnet once the source/destination
// check is off (done at boot).
const subnetCidr = vpcCidr.replace(/^(\d+)\.(\d+)\..*$/, "$1.$2.1.0/24");
const ips = serverIps(subnetCidr, servers);
const asgName = `${name}-nodes`;
const hookName = `${name}-drain`;
const secretNames = ["ca-crt", "token", "ca-key", "sa-key", "join-key"];
const common: Record<string, string> = {
    KIB_CLOUD: "aws",
    KIB_CLUSTER: name,
    KIB_VERSION: kibVersion,
    KIB_TELEMETRY: telemetry,
    KIB_SHA256: kibSha256,
    KIB_DOWNLOAD_URL: kibDownloadUrl,
    KIB_POD_NETWORK: podNetwork,
    KIB_SERVERS: ips.join(","),
    KIB_REGION: region,
    KIB_SECRET_PREFIX: `${name}/`,
};

const azs = aws.getAvailabilityZonesOutput({ state: "available" });
const ubuntu = aws.ec2.getAmiOutput({
    mostRecent: true,
    owners: ["099720109477"],
    filters: [{ name: "name", values: ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"] }],
});
const me = aws.getCallerIdentityOutput({});
const partition = aws.getPartitionOutput({});

// The network.
const vpc = new aws.ec2.Vpc(name, { cidrBlock: vpcCidr, enableDnsHostnames: true, tags: { ...tags, Name: name } });
const igw = new aws.ec2.InternetGateway(name, { vpcId: vpc.id, tags });
const subnet = new aws.ec2.Subnet(name, {
    vpcId: vpc.id,
    cidrBlock: subnetCidr,
    availabilityZone: azs.names[0],
    mapPublicIpOnLaunch: true,
    tags: { ...tags, Name: name },
});
const rt = new aws.ec2.RouteTable(name, { vpcId: vpc.id, routes: [{ cidrBlock: "0.0.0.0/0", gatewayId: igw.id }], tags });
const rta = new aws.ec2.RouteTableAssociation(name, { subnetId: subnet.id, routeTableId: rt.id });

const lbSg = new aws.ec2.SecurityGroup(`${name}-api-lb`, { vpcId: vpc.id, description: "kib API load balancer", tags });
apiAllowedCidrs.forEach((cidr, i) => new aws.vpc.SecurityGroupIngressRule(`${name}-lb-api-${i}`, {
    securityGroupId: lbSg.id, cidrIpv4: cidr, fromPort: 6443, toPort: 6443, ipProtocol: "tcp",
}));
new aws.vpc.SecurityGroupEgressRule(`${name}-lb-api`, {
    securityGroupId: lbSg.id, cidrIpv4: subnetCidr, fromPort: 6443, toPort: 6443, ipProtocol: "tcp",
});

const sg = new aws.ec2.SecurityGroup(`${name}-cluster`, { vpcId: vpc.id, description: "kib servers and nodes", tags });
new aws.vpc.SecurityGroupIngressRule(`${name}-self`, { securityGroupId: sg.id, referencedSecurityGroupId: sg.id, ipProtocol: "-1" });
new aws.vpc.SecurityGroupIngressRule(`${name}-pods`, { securityGroupId: sg.id, cidrIpv4: `${podNetwork}.0.0/16`, ipProtocol: "-1" });
new aws.vpc.SecurityGroupIngressRule(`${name}-api-from-lb`, {
    securityGroupId: sg.id, referencedSecurityGroupId: lbSg.id, fromPort: 6443, toPort: 6443, ipProtocol: "tcp",
});
sshAllowedCidrs.forEach((cidr, i) => new aws.vpc.SecurityGroupIngressRule(`${name}-ssh-${i}`, {
    securityGroupId: sg.id, cidrIpv4: cidr, fromPort: 22, toPort: 22, ipProtocol: "tcp",
}));
new aws.vpc.SecurityGroupEgressRule(`${name}-all`, { securityGroupId: sg.id, cidrIpv4: "0.0.0.0/0", ipProtocol: "-1" });

// The secrets, empty: server 1 writes their values.
const secrets: Record<string, aws.secretsmanager.Secret> = {};
for (const s of secretNames) {
    secrets[s] = new aws.secretsmanager.Secret(`${name}-${s}`, { name: `${name}/${s}`, recoveryWindowInDays: 0, tags });
}

// Identities.
const assume = JSON.stringify({
    Version: "2012-10-17",
    Statement: [{ Effect: "Allow", Action: "sts:AssumeRole", Principal: { Service: "ec2.amazonaws.com" } }],
});
const ownInstances = pulumi.interpolate`arn:${partition.partition}:ec2:${region}:${me.accountId}:instance/*`;
const modifySelf = {
    Effect: "Allow",
    Action: "ec2:ModifyInstanceAttribute",
    Resource: ownInstances,
    Condition: { StringEquals: { "aws:ResourceTag/kib-cluster": name } },
};
const serverRole = new aws.iam.Role(`${name}-server`, { name: `${name}-server`, assumeRolePolicy: assume, tags });
const serverPolicy = new aws.iam.RolePolicy(`${name}-server`, {
    role: serverRole.id,
    policy: pulumi.jsonStringify({
        Version: "2012-10-17",
        Statement: [
            { Effect: "Allow", Action: ["secretsmanager:GetSecretValue", "secretsmanager:PutSecretValue"], Resource: secretNames.map((s) => secrets[s].arn) },
            modifySelf,
        ],
    }),
});
const serverProfile = new aws.iam.InstanceProfile(`${name}-server`, { name: `${name}-server`, role: serverRole.name });
const nodeRole = new aws.iam.Role(`${name}-node`, { name: `${name}-node`, assumeRolePolicy: assume, tags });
const nodePolicy = new aws.iam.RolePolicy(`${name}-node`, {
    role: nodeRole.id,
    policy: pulumi.jsonStringify({
        Version: "2012-10-17",
        Statement: [
            { Effect: "Allow", Action: "secretsmanager:GetSecretValue", Resource: [secrets["ca-crt"].arn, secrets["join-key"].arn] },
            modifySelf,
            {
                Effect: "Allow",
                Action: "autoscaling:CompleteLifecycleAction",
                Resource: pulumi.interpolate`arn:${partition.partition}:autoscaling:${region}:${me.accountId}:autoScalingGroup:*:autoScalingGroupName/${asgName}`,
            },
        ],
    }),
});
const nodeProfile = new aws.iam.InstanceProfile(`${name}-node`, { name: `${name}-node`, role: nodeRole.name });
const keyName = sshPublicKey ? new aws.ec2.KeyPair(name, { keyName: name, publicKey: sshPublicKey }).keyName : undefined;

// The API's load balancer, for clients; nodes talk to the servers directly.
const lb = new aws.lb.LoadBalancer(`${name}-api`, {
    name: `${name}-api`, loadBalancerType: "network", internal: false, subnets: [subnet.id], securityGroups: [lbSg.id], tags,
});
const tg = new aws.lb.TargetGroup(`${name}-api`, {
    name: `${name}-api`, port: 6443, protocol: "TCP", vpcId: vpc.id, healthCheck: { protocol: "TCP", port: "6443" }, tags,
});
new aws.lb.Listener(`${name}-api`, {
    loadBalancerArn: lb.arn, port: 6443, protocol: "TCP", defaultActions: [{ type: "forward", targetGroupArn: tg.arn }],
});

// The control plane.
const metadataOptions = { httpTokens: "required", httpPutResponseHopLimit: 1 };
const serverVms = ips.map((ip, i) => new aws.ec2.Instance(`${name}-server-${i + 1}`, {
    ami: ubuntu.id,
    instanceType: serverType,
    subnetId: subnet.id,
    privateIp: ip,
    vpcSecurityGroupIds: [sg.id],
    iamInstanceProfile: serverProfile.name,
    keyName,
    metadataOptions,
    rootBlockDevice: { volumeSize: 30, volumeType: "gp3" },
    userData: lb.dnsName.apply((host) => userData("server", {
        ...common, KIB_RAFT_ID: String(i + 1), KIB_RAFT_PEERS: raftPeers(ips), KIB_API_HOST: host,
    })),
    tags: { ...tags, Name: `${name}-server-${i + 1}` },
}, { ignoreChanges: ["ami", "userData"], dependsOn: [serverPolicy, rta] }));
serverVms.forEach((vm, i) => new aws.lb.TargetGroupAttachment(`${name}-api-${i + 1}`, { targetGroupArn: tg.arn, targetId: vm.id, port: 6443 }));

// The nodes.
const lt = new aws.ec2.LaunchTemplate(`${name}-node`, {
    namePrefix: `${name}-node-`,
    imageId: ubuntu.id,
    instanceType: nodeType,
    keyName,
    iamInstanceProfile: { arn: nodeProfile.arn },
    networkInterfaces: [{ associatePublicIpAddress: "true", securityGroups: [sg.id] }],
    metadataOptions,
    blockDeviceMappings: [{ deviceName: "/dev/sda1", ebs: { volumeSize: 30, volumeType: "gp3" } }],
    userData: Buffer.from(userData("node", { ...common, KIB_ASG_NAME: asgName, KIB_LIFECYCLE_HOOK: hookName })).toString("base64"),
    tagSpecifications: [{ resourceType: "instance", tags: { ...tags, Name: `${name}-node` } }],
    tags,
});
const asg = new aws.autoscaling.Group(asgName, {
    name: asgName,
    vpcZoneIdentifiers: [subnet.id],
    minSize: nodesMin,
    maxSize: nodesMax,
    desiredCapacity: nodesDesired,
    launchTemplate: { id: lt.id, version: lt.latestVersion.apply(String) },
    initialLifecycleHooks: [{
        name: hookName, lifecycleTransition: "autoscaling:EC2_INSTANCE_TERMINATING", defaultResult: "CONTINUE", heartbeatTimeout: 300,
    }],
    tags: [{ key: "kib-cluster", value: name, propagateAtLaunch: true }],
}, { ignoreChanges: ["desiredCapacity"], dependsOn: [...serverVms, nodePolicy] });

// The group's own scaling on its average CPU: kib has no cluster autoscaler.
new aws.autoscaling.Policy(`${name}-cpu`, {
    autoscalingGroupName: asg.name,
    policyType: "TargetTrackingScaling",
    targetTrackingConfiguration: {
        predefinedMetricSpecification: { predefinedMetricType: "ASGAverageCPUUtilization" },
        targetValue: cpuTarget,
    },
});

export const apiUrl = pulumi.interpolate`https://${lb.dnsName}:6443`;
export const serverPrivateIps = ips;
export const kubeconfigCommand = pulumi.interpolate`../../kubeconfig.sh aws ${region} ${name}/ https://${lb.dnsName}:6443 > kubeconfig && KUBECONFIG=$PWD/kubeconfig kubectl get nodes`;
