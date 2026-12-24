"""Find a free localhost test block outside the usual ephemeral range."""
import random
import socket
import sys
from contextlib import ExitStack

width = int(sys.argv[1])
for first in random.sample(range(20000, 40000 - width, width), 100):
    try:
        with ExitStack() as stack:
            for port in range(first, first + width):
                for kind in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
                    sock = stack.enter_context(socket.socket(socket.AF_INET, kind))
                    sock.bind(("127.0.0.1", port))
            print(first)
            break
    except OSError:
        continue
else:
    sys.exit(f"no free localhost fixture block of width {width}")
