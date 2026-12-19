FROM debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3 python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/uv \
    && /opt/uv/bin/pip install --no-cache-dir uv==0.14.0 \
    && mkdir -p /run/iaut-kasa /var/lib/iaut/drivers/kasa \
    && chown -R 10001:10001 /run/iaut-kasa /var/lib/iaut/drivers/kasa
WORKDIR /opt/kasa
COPY pyproject.toml uv.lock README.md ./
COPY src/ src/
RUN /opt/uv/bin/uv sync --locked --no-dev --python /usr/bin/python3
COPY manager.py /opt/kasa/manager.py
USER 10001:10001
ENV IAUT_DRIVER_SOCKET=/run/iaut-kasa/driver.sock
ENTRYPOINT ["/usr/bin/python3", "/opt/kasa/manager.py", "/opt/kasa/.venv/bin/iaut-driver-kasa-switch"]
