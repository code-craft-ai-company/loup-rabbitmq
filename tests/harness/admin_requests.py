# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""What administrators' requests leave in the broker's memory, with ten policies and ten virtual hosts there.
Needs `pip install pika`; run tools/build.sh first. `admin_requests.py LOGDIR`."""
import sys
import time
from broker import Broker
from shovel_lives import Api

MANY = 1500
MOST = 200          # bytes for each request, of the best but one of six rounds
LIMIT = "/vhost-limits/%2F/max-queues"


def policy(pattern="^x$"): return {"pattern": pattern, "definition": {"max-length": 5}, "priority": 0, "apply-to": "queues"}


CASES = {
    "policies": lambda api, i: api("GET", "/policies"),
    "one policy": lambda api, i: api("GET", "/policies/%2F/p1"),
    "a policy, as it was": lambda api, i: api("PUT", "/policies/%2F/p1", policy()),
    "an operator policy": lambda api, i: api("PUT", "/operator-policies/%2F/p1", policy()),
    "a policy that changes": lambda api, i: api("PUT", "/policies/%2F/p2", policy("^x%d$" % (i % 5))),
    "a policy that goes": lambda api, i: api("DELETE", "/policies/%2F/q") if i % 2 else api("PUT", "/policies/%2F/q", policy()),
    "a limit": lambda api, i: api("PUT", LIMIT, {"value": 5000 + i % 2}),
    "a global parameter": lambda api, i: api("PUT", "/global-parameters/x", {"value": {"a": i % 2}}),
    "permissions": lambda api, i: api("PUT", "/permissions/%2F/guest", {"configure": ".*", "write": ".*", "read": ".*"}),
    "a user's permissions": lambda api, i: api("GET", "/users/guest/permissions"),
}


def main():
    bad = 0
    with Broker(sys.argv[1] + "/admin-requests.log", plugins=["rabbitmq_management"]) as b:
        api = Api(b.management_port)
        for i in range(10):
            api("PUT", "/policies/%%2F/p%d" % i, policy())
            api("PUT", "/vhosts/v%d" % i, {})
        # (until the log of definitions is as large as it gets: these are the longest entries)
        for i in range(9000): CASES["a policy that changes"](api, i)
        for name, act in CASES.items():
            for i in range(MANY): act(api, i)
            time.sleep(1)
            left = []
            for _ in range(6):
                was = b.rss_kb()
                for i in range(MANY): act(api, i)
                time.sleep(0.5)
                left.append((b.rss_kb() - was) * 1024 // MANY)
            isFine = sorted(left)[1] <= MOST
            bad += not isFine
            print("%s %-22s bytes for each: %s" % ("ok  " if isFine else "FAIL", name, left), flush=True)
    print("%d failed" % bad)
    return bad > 0


if __name__ == "__main__": sys.exit(main())
