import { Cluster } from "./raft.js";

const cluster = new Cluster(["n1", "n2", "n3", "n4", "n5"]);

console.log("elect n1", cluster.elect("n1"));
console.log("put region=us-east", cluster.put("n1", "region", "us-east"));

cluster.partition(["n1", "n2"], ["n3", "n4", "n5"]);
console.log("minority write", cluster.put("n1", "deploy", "v1"));

console.log("elect n3 in majority partition", cluster.elect("n3"));
console.log("majority write", cluster.put("n3", "deploy", "v2"));

cluster.heal();
cluster.syncFromLeader("n3");

console.table(cluster.snapshot());

