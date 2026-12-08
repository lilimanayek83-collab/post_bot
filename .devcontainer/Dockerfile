FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm
ENV DEBIAN_FRONTEND=noninteractive
RUN (apt-get update || true) \
 && apt-get install -y --no-install-recommends ffmpeg aria2 openssh-server gcc libc6-dev \
 && mkdir -p /run/sshd && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
