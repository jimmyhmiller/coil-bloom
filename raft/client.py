"""Submit once, then ask the same node whether the accepted token was applied."""
import argparse
import json
from time import monotonic, sleep

from raft.wire import InvalidRequest, exchange


def append(port, value, timeout=5, poll=0.005):
    deadline = monotonic() + timeout
    try:
        accepted = exchange(port, {"op": "submit", "value": value}, timeout=timeout)
    except (OSError, InvalidRequest):
        # The submission may have been written before the connection failed.
        return {"status": "outcome-unknown"}
    if accepted["status"] != "accepted":
        return accepted

    token = {key: accepted[key] for key in ("index", "term")}
    check = {"op": "status", **token}
    while (remaining := deadline - monotonic()) > 0:
        try:
            result = exchange(port, check, timeout=remaining)
        except (OSError, InvalidRequest):
            break
        if result["status"] != "pending":
            return {**result, "token": token}
        sleep(min(poll, max(0, deadline - monotonic())))
    return {"status": "accepted", "token": token}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int)
    parser.add_argument("value", type=int)
    parser.add_argument("--timeout", type=float, default=5)
    args = parser.parse_args()
    if not 0 < args.timeout <= 300:
        parser.error("--timeout must be greater than 0 and no more than 300 seconds")
    result = append(args.port, args.value, args.timeout)
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "applied" else 1


if __name__ == "__main__":
    raise SystemExit(main())
