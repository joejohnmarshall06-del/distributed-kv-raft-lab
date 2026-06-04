import test from "node:test";
import assert from "node:assert/strict";
import { Cluster } from "../src/raft.js";

test("elects a leader with majority quorum", () => {
  const cluster = new Cluster(["a", "b", "c"]);

  assert.equal(cluster.elect("a"), true);
  assert.equal(cluster.node("a").role, "leader");
  assert.equal(cluster.node("b").currentTerm, 1);
  assert.equal(cluster.node("c").currentTerm, 1);
});

test("commits writes after majority acknowledgement", () => {
  const cluster = new Cluster(["a", "b", "c"]);

  cluster.elect("a");
  const result = cluster.put("a", "plan", "ship");

  assert.equal(result.committed, true);
  assert.equal(cluster.read("a", "plan"), "ship");
  assert.equal(cluster.read("b", "plan"), "ship");
  assert.equal(cluster.read("c", "plan"), "ship");
});

test("minority partition cannot commit a write", () => {
  const cluster = new Cluster(["a", "b", "c", "d", "e"]);

  cluster.elect("a");
  cluster.partition(["a", "b"], ["c", "d", "e"]);

  const result = cluster.put("a", "flag", "minority");

  assert.equal(result.committed, false);
  assert.equal(cluster.read("a", "flag"), undefined);
  assert.equal(cluster.read("b", "flag"), undefined);
});

test("majority partition can elect a new leader and commit", () => {
  const cluster = new Cluster(["a", "b", "c", "d", "e"]);

  cluster.elect("a");
  cluster.partition(["a", "b"], ["c", "d", "e"]);

  assert.equal(cluster.elect("c"), true);
  const result = cluster.put("c", "flag", "majority");

  assert.equal(result.committed, true);
  assert.equal(cluster.read("c", "flag"), "majority");
  assert.equal(cluster.read("d", "flag"), "majority");
  assert.equal(cluster.read("e", "flag"), "majority");
});

test("healing syncs followers from the current leader", () => {
  const cluster = new Cluster(["a", "b", "c", "d", "e"]);

  cluster.elect("a");
  cluster.put("a", "release", "v1");
  cluster.partition(["a", "b"], ["c", "d", "e"]);
  cluster.elect("c");
  cluster.put("c", "release", "v2");

  cluster.heal();
  cluster.syncFromLeader("c");

  for (const id of ["a", "b", "c", "d", "e"]) {
    assert.equal(cluster.read(id, "release"), "v2");
  }
});

test("stale leaders step down when observing a newer term", () => {
  const cluster = new Cluster(["a", "b", "c", "d", "e"]);

  cluster.elect("a");
  cluster.partition(["a", "b"], ["c", "d", "e"]);
  cluster.elect("c");
  cluster.heal();

  assert.throws(() => cluster.put("a", "x", "old"), /Leader stepped down/);
  assert.equal(cluster.node("a").role, "follower");
});

