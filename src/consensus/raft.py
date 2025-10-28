import asyncio
import random
import json
from dataclasses import dataclass, asdict
from typing import Dict, Any, Optional, Callable
from typing import Dict, Any, Optional, Callable
from redis.asyncio import Redis

from redis.asyncio import Redis

ELECTION_MIN_MS = 350
ELECTION_MAX_MS = 700
HEARTBEAT_MS = 120

@dataclass
class RaftPersistentState:
    current_term: int = 0
    voted_for: Optional[str] = None

@dataclass
class RaftVolatileState:
    commit_index: int = -1
    last_applied: int = -1

class RaftRole:
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"

class RaftNode:
    def __init__(self, node_id: str, peers: list[str], redis_url: str,
                 send_rpc: Callable[[str, str, Dict[str, Any]], "asyncio.Future"],
                 logger=None):
        self.node_id = node_id
        self.peers = peers
        self.role = RaftRole.FOLLOWER
        self.state_p = RaftPersistentState()
        self.state_v = RaftVolatileState()
        self._send_rpc = send_rpc
        self._redis = Redis.from_url(redis_url, decode_responses=True)
        self._election_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._stopped = asyncio.Event()
        self._last_leader_heartbeat = asyncio.get_event_loop().time()
        self.log = logger

    async def status(self) -> Dict[str, Any]:
        return {
            "role": self.role,
            "term": self.state_p.current_term,
            "last_leader_heartbeat": self._last_leader_heartbeat,
        }

    # ---------- persistence ----------
    def _key(self, k: str) -> str:
        return f"raft:{self.node_id}:{k}"

    async def load(self):
        term = await self._redis.get(self._key("current_term"))
        voted = await self._redis.get(self._key("voted_for"))
        if term is not None:
            self.state_p.current_term = int(term)
        if voted is not None and voted != "null":
            self.state_p.voted_for = voted

    async def _flush_state(self):
        await self._redis.mset({
            self._key("current_term"): self.state_p.current_term,
            self._key("voted_for"): self.state_p.voted_for if self.state_p.voted_for is not None else "null",
        })

    # ---------- lifecycle ----------
    async def start(self):
        await self.load()
        self._stopped.clear()
        if self.log: self.log.info(f"raft start (term={self.state_p.current_term})", extra={"role": self.role})
        self._election_task = asyncio.create_task(self._election_loop())

    async def stop(self):
        self._stopped.set()
        for t in (self._election_task, self._heartbeat_task):
            if t and not t.done():
                t.cancel()
        await self._redis.close()

    # ---------- timers ----------
    def _rand_timeout(self) -> float:
        return random.uniform(ELECTION_MIN_MS, ELECTION_MAX_MS) / 1000.0

    async def _election_loop(self):
        while not self._stopped.is_set():
            timeout = self._rand_timeout()
            await asyncio.sleep(timeout)
            if (asyncio.get_event_loop().time() - self._last_leader_heartbeat) < timeout:
                continue
            await self._start_election()

    async def _start_election(self):
        prev_term = self.state_p.current_term
        self.role = RaftRole.CANDIDATE
        self.state_p.current_term += 1
        self.state_p.voted_for = self.node_id
        await self._flush_state()
        if self.log:
            self.log.info(f"election started (term {prev_term}->{self.state_p.current_term})",
                          extra={"role": self.role})

        votes = 1
        term = self.state_p.current_term

        async def ask(peer):
            try:
                payload = {
                    "type": "raft",
                    "rpc": "request_vote",
                    "data": {
                        "term": term,
                        "candidate_id": self.node_id,
                        "last_log_index": -1,
                        "last_log_term": 0,
                    },
                }
                return await self._send_rpc(peer, "/rpc", payload)
            except Exception:
                return None

        results = await asyncio.gather(*[ask(p) for p in self.peers], return_exceptions=True)
        for r in results:
            if not r or isinstance(r, Exception):
                continue
            if r.get("term", term) > self.state_p.current_term:
                self.state_p.current_term = r["term"]
                self.state_p.voted_for = None
                await self._flush_state()
                self.role = RaftRole.FOLLOWER
                return
            if r.get("vote_granted"):
                votes += 1

        if votes > (len(self.peers) + 1)//2:
            await self._become_leader()
        else:
            if self.log:
                self.log.debug(f"election not won (votes={votes})", extra={"role": self.role})


    async def _become_leader(self):
        self.role = RaftRole.LEADER
        if self.log: self.log.info("became LEADER", extra={"role": self.role})
        
        if self._election_task and not self._election_task.done():
            self._election_task.cancel()

        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self):
        interval = HEARTBEAT_MS / 1000.0
        while not self._stopped.is_set() and self.role == RaftRole.LEADER:
            if self.log: self.log.debug("send heartbeat", extra={"role": self.role})
            await asyncio.gather(*[self._send_heartbeat(p) for p in self.peers], return_exceptions=True)
            await asyncio.sleep(interval)

    async def _send_heartbeat(self, peer):
        self._last_leader_heartbeat = asyncio.get_event_loop().time()
        payload = {
            "type": "raft",
            "rpc": "append_entries",
            "data": {
                "term": self.state_p.current_term,
                "leader_id": self.node_id,
                "prev_log_index": -1,
                "prev_log_term": 0,
                "entries": [],
                "leader_commit": self.state_v.commit_index,
            },
        }
        try:
            await self._send_rpc(peer, "/rpc", payload)
        except Exception:
            pass

    # ---------- RPC handlers ----------
    async def on_request_vote(self, data: Dict[str, Any]) -> Dict[str, Any]:
        term = data["term"]
        candidate_id = data["candidate_id"]

        if self.log:
            self.log.debug(f"RequestVote from {candidate_id} term={term}", extra={"role": self.role})

        if term < self.state_p.current_term:
            return {"term": self.state_p.current_term, "vote_granted": False}

        if term > self.state_p.current_term:
            self.state_p.current_term = term
            self.state_p.voted_for = None
            await self._flush_state()
            self.role = RaftRole.FOLLOWER

        vote_granted = False
        if self.state_p.voted_for in (None, candidate_id):
            self.state_p.voted_for = candidate_id
            await self._flush_state()
            vote_granted = True

        return {"term": self.state_p.current_term, "vote_granted": vote_granted}

    async def on_append_entries(self, data: Dict[str, Any]) -> Dict[str, Any]:
        term = data["term"]
        leader_id = data.get("leader_id","?")

        if self.log:
            self.log.debug(f"AppendEntries from {leader_id} term={term}", extra={"role": self.role})

        if term < self.state_p.current_term:
            return {"term": self.state_p.current_term, "success": False}

        if term >= self.state_p.current_term:
            if term > self.state_p.current_term:
                self.state_p.current_term = term
                self.state_p.voted_for = None
                await self._flush_state()
            self.role = RaftRole.FOLLOWER
            self._last_leader_heartbeat = asyncio.get_event_loop().time()

        return {"term": self.state_p.current_term, "success": True}

    async def handle_rpc(self, subrpc: str, data: Dict[str, Any]) -> Dict[str, Any]:
        if subrpc == "request_vote":
            return await self.on_request_vote(data)
        if subrpc == "append_entries":
            return await self.on_append_entries(data)
        return {"error": "unknown raft rpc"}
