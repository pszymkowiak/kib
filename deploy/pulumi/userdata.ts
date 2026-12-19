// A VM's user data, as the Terraform examples make it: its variables, then
// deploy/cloud-init/lib.sh, then the role's script (server.sh or node.sh).
import * as fs from "fs";
import * as path from "path";

const dir = path.join(__dirname, "..", "cloud-init");

export function userData(role: "server" | "node", env: Record<string, string>): string {
    const vars = Object.keys(env).sort().map((k) => `${k}='${env[k]}'`);
    return ["#!/bin/bash", ...vars, read("lib.sh"), read(`${role}.sh`)].join("\n");
}

function read(file: string): string {
    return fs.readFileSync(path.join(dir, file), "utf8");
}

// The private addresses of the servers (the 10th address of the subnet on), and the Raft
// members they make when there are several.
export function serverIps(subnetCidr: string, count: number): string[] {
    const [base] = subnetCidr.split("/");
    const parts = base.split(".").map(Number);
    return Array.from({ length: count }, (_, i) => [parts[0], parts[1], parts[2], parts[3] + 10 + i].join("."));
}

export function raftPeers(ips: string[]): string {
    return ips.length > 1 ? ips.map((ip, i) => `${i + 1}=${ip}:6443`).join(",") : "";
}
