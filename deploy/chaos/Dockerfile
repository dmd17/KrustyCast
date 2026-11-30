# KrustyCast for chaos runs (deploy/chaos/run.sh builds it from the release
# binaries, staged next to this file, and loads it into kind).
FROM ubuntu:24.04
COPY krusty-node krusty-admin krusty-stat krusty-chaos /usr/local/bin/
# StatefulSet pod krusty-<k> is node k + 1, with /config/node<k+1>.toml.
CMD ["/bin/sh", "-c", "exec krusty-node --config /config/node$((${HOSTNAME##*-} + 1)).toml"]
