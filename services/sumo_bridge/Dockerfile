FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive
ENV SUMO_HOME=/usr/share/sumo

ENV SUMO_HOME=/usr/share/sumo
ENV PYTHONPATH=/usr/share/sumo/tools

RUN apt-get update && apt-get install -y --no-install-recommends \
    sumo \
    sumo-tools \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY services/sumo_bridge/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY config /app/config
COPY sumo_net /app/sumo_net
COPY services/sumo_bridge /app/services/sumo_bridge

RUN sed -i 's/\r$//' /app/services/sumo_bridge/entrypoint.sh && chmod +x /app/services/sumo_bridge/entrypoint.sh

ENTRYPOINT ["/app/services/sumo_bridge/entrypoint.sh"]