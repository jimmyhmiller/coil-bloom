"""Single-partition byte adapter with zero-based offsets and a committed high watermark."""
import asyncio

from raft.runtime import peer_request
from raft.wire import InvalidRequest


class Partition:
    def __init__(self, port, transport=None):
        self.port, self.transport = port, transport

    async def rpc(self, request):
        if self.transport is not None:
            return await asyncio.wait_for(self.transport(request), timeout=3)
        return await asyncio.wait_for(peer_request(self.port, request, byte_frames=True), timeout=3)

    async def produce(self, records, synced=None):
        try:
            accepted = await self.rpc({"op": "submit_batch", "records": list(records)})
        except (OSError, TimeoutError, InvalidRequest, asyncio.IncompleteReadError):
            return {"status": "outcome-unknown"}
        if accepted["status"] != "accepted":
            return accepted
        token = {key: accepted[key] for key in ("first", "count", "term")}
        request = {"op": "await_batch", **token}
        if synced is not None:
            request["synced"] = synced
        try:
            final = await self.rpc(request)
        except (OSError, TimeoutError, InvalidRequest, asyncio.IncompleteReadError):
            final = {"status": "pending"}
        if final["status"] == "applied" and final != {"status": "applied", **token}:
            raise InvalidRequest("unmatched applied token")
        if final["status"] in ("applied", "pending"):
            return {"status": final["status"], "base_offset": token["first"] - 1,
                    "count": token["count"], "term": token["term"]}
        return final

    async def fetch(self, offset, limit, leader_term=None, synced=None):
        request = {"op": "fetch_range", "index": offset + 1, "limit": limit}
        if leader_term is not None:
            request["leader_term"] = leader_term
        if synced is not None:
            request["synced"] = synced
        result = await self.rpc(request)
        if "status" in result:
            return result
        return {"offset": result["index"] - 1, "high_watermark": result["high_watermark"],
                "records": [value for _, value in result["entries"]]}
