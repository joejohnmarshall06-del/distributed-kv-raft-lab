export class Cluster {
  constructor(nodeIds) {
    if (nodeIds.length < 3 || nodeIds.length % 2 === 0) {
      throw new Error("Cluster requires an odd number of at least 3 nodes.");
    }

    this.nodes = new Map(nodeIds.map((id) => [id, new RaftNode(id)]));
    this.blockedLinks = new Set();
  }

  majority() {
    return Math.floor(this.nodes.size / 2) + 1;
  }

  node(id) {
    const node = this.nodes.get(id);
    if (!node) {
      throw new Error(`Unknown node: ${id}`);
    }
    return node;
  }

  connected(from, to) {
    return !this.blockedLinks.has(linkKey(from, to));
  }

  partition(left, right) {
    for (const a of left) {
      for (const b of right) {
        this.blockedLinks.add(linkKey(a, b));
        this.blockedLinks.add(linkKey(b, a));
      }
    }
  }

  heal() {
    this.blockedLinks.clear();
  }

  elect(candidateId) {
    const candidate = this.node(candidateId);
    candidate.currentTerm += 1;
    candidate.role = "candidate";
    candidate.votedFor = candidate.id;

    let votes = 1;

    for (const peer of this.peers(candidate.id)) {
      if (!this.connected(candidate.id, peer.id)) {
        continue;
      }

      const response = peer.requestVote({
        term: candidate.currentTerm,
        candidateId: candidate.id,
        lastLogIndex: candidate.lastLogIndex(),
        lastLogTerm: candidate.lastLogTerm()
      });

      if (response.term > candidate.currentTerm) {
        candidate.stepDown(response.term);
        return false;
      }

      if (response.voteGranted) {
        votes += 1;
      }
    }

    if (votes >= this.majority()) {
      candidate.role = "leader";
      for (const peer of this.peers(candidate.id)) {
        if (this.connected(candidate.id, peer.id)) {
          peer.stepDown(candidate.currentTerm);
        }
      }
      return true;
    }

    candidate.role = "follower";
    return false;
  }

  put(leaderId, key, value) {
    const leader = this.node(leaderId);
    if (leader.role !== "leader") {
      throw new Error(`${leaderId} is not the leader.`);
    }

    const entry = {
      index: leader.log.length + 1,
      term: leader.currentTerm,
      command: { type: "put", key, value }
    };
    leader.log.push(entry);

    let acknowledgements = 1;

    for (const peer of this.peers(leader.id)) {
      if (!this.connected(leader.id, peer.id)) {
        continue;
      }

      const response = peer.appendEntries({
        term: leader.currentTerm,
        leaderId: leader.id,
        entries: [entry],
        leaderCommit: leader.commitIndex
      });

      if (response.term > leader.currentTerm) {
        leader.stepDown(response.term);
        throw new Error("Leader stepped down because a newer term was observed.");
      }

      if (response.success) {
        acknowledgements += 1;
      }
    }

    if (acknowledgements >= this.majority()) {
      leader.commitIndex = entry.index;
      leader.applyCommitted();

      for (const peer of this.peers(leader.id)) {
        if (this.connected(leader.id, peer.id)) {
          peer.appendEntries({
            term: leader.currentTerm,
            leaderId: leader.id,
            entries: [],
            leaderCommit: leader.commitIndex
          });
        }
      }

      return { committed: true, acknowledgements, index: entry.index };
    }

    return { committed: false, acknowledgements, index: entry.index };
  }

  read(nodeId, key) {
    return this.node(nodeId).state.get(key);
  }

  syncFromLeader(leaderId) {
    const leader = this.node(leaderId);
    if (leader.role !== "leader") {
      throw new Error(`${leaderId} is not the leader.`);
    }

    for (const peer of this.peers(leader.id)) {
      if (!this.connected(leader.id, peer.id)) {
        continue;
      }

      peer.appendEntries({
        term: leader.currentTerm,
        leaderId: leader.id,
        entries: leader.log,
        leaderCommit: leader.commitIndex,
        replaceLog: true
      });
    }
  }

  peers(nodeId) {
    return [...this.nodes.values()].filter((node) => node.id !== nodeId);
  }

  snapshot() {
    return [...this.nodes.values()].map((node) => ({
      id: node.id,
      role: node.role,
      term: node.currentTerm,
      commitIndex: node.commitIndex,
      logLength: node.log.length,
      state: Object.fromEntries(node.state)
    }));
  }
}

export class RaftNode {
  constructor(id) {
    this.id = id;
    this.currentTerm = 0;
    this.votedFor = null;
    this.role = "follower";
    this.log = [];
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.state = new Map();
  }

  requestVote({ term, candidateId, lastLogIndex, lastLogTerm }) {
    if (term < this.currentTerm) {
      return { term: this.currentTerm, voteGranted: false };
    }

    if (term > this.currentTerm) {
      this.stepDown(term);
    }

    const candidateLogIsFresh =
      lastLogTerm > this.lastLogTerm() ||
      (lastLogTerm === this.lastLogTerm() && lastLogIndex >= this.lastLogIndex());

    const canVote = this.votedFor === null || this.votedFor === candidateId;
    const voteGranted = canVote && candidateLogIsFresh;

    if (voteGranted) {
      this.votedFor = candidateId;
    }

    return { term: this.currentTerm, voteGranted };
  }

  appendEntries({ term, leaderId, entries, leaderCommit, replaceLog = false }) {
    if (term < this.currentTerm) {
      return { term: this.currentTerm, success: false };
    }

    if (term > this.currentTerm || this.role !== "follower") {
      this.stepDown(term);
    }

    this.leaderId = leaderId;

    if (replaceLog) {
      this.log = entries.map(cloneEntry);
    } else {
      for (const entry of entries) {
        const existing = this.log[entry.index - 1];
        if (!existing) {
          this.log.push(cloneEntry(entry));
          continue;
        }

        if (existing.term !== entry.term) {
          this.log = this.log.slice(0, entry.index - 1);
          this.log.push(cloneEntry(entry));
        }
      }
    }

    this.commitIndex = Math.min(leaderCommit, this.log.length);
    this.applyCommitted();
    return { term: this.currentTerm, success: true };
  }

  stepDown(term) {
    this.currentTerm = term;
    this.role = "follower";
    this.votedFor = null;
  }

  applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      const entry = this.log[this.lastApplied];
      if (entry.command.type === "put") {
        this.state.set(entry.command.key, entry.command.value);
      }
      this.lastApplied += 1;
    }
  }

  lastLogIndex() {
    return this.log.length;
  }

  lastLogTerm() {
    return this.log.at(-1)?.term ?? 0;
  }
}

function linkKey(from, to) {
  return `${from}->${to}`;
}

function cloneEntry(entry) {
  return {
    index: entry.index,
    term: entry.term,
    command: { ...entry.command }
  };
}

