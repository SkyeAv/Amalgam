#!/usr/bin/env sh
# Run on wenceslaus. Only SSH port 22 crosses the host firewalls. Spark's
# loopback-advertised driver and master use reverse forwards on hypatia. The
# wenceslaus block managers advertise localhost:17080/17081. Those reverse
# forwards occupy 127.0.0.1:17080/17081 on hypatia, so its block manager
# advances to 17082, which is locally forwarded from wenceslaus. The distinct
# localhost versus 127.0.0.1 identities prevent false host-local shuffle reads.
set -eu

remote="${1:-hypatia}"
exec ssh -N \
  -o ExitOnForwardFailure=yes \
  -o ServerAliveInterval=15 \
  -o ServerAliveCountMax=3 \
  -L 127.0.0.1:17082:127.0.0.1:17082 \
  -R 127.0.0.1:17080:127.0.0.1:17080 \
  -R 127.0.0.1:17081:127.0.0.1:17081 \
  -R 127.0.0.1:7077:10.2.9.11:7077 \
  -R 127.0.0.1:17077:127.0.0.1:17077 \
  -R 127.0.0.1:17078:127.0.0.1:17078 \
  "$remote"
