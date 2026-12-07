FROM lscr.io/linuxserver/chromium:latest@sha256:47fc8bb18cdb0844199a16e1e14b3b38ba97f6ad1659895c243ba5f2384aad1e
COPY chrome /opt/google/chrome
COPY wrapped-chromium /usr/bin/wrapped-chromium
RUN chmod 755 /usr/bin/wrapped-chromium && mkdir -p /etc/opt/chrome/policies && ln -s /etc/chromium/policies/managed /etc/opt/chrome/policies/managed
LABEL org.opencontainers.image.title="browser-pool-chromium" org.opencontainers.image.version="153.0.8010.52-r1"
