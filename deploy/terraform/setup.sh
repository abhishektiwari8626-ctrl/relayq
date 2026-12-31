#!/bin/bash
# Runs once, when the server is created. Everything after that is a deploy.
set -euxo pipefail

dnf install --assumeyes docker

# Amazon Linux has no package for compose.
plugins=/usr/local/lib/docker/cli-plugins
mkdir -p "$plugins" /opt/relayq
curl --fail --location --retry 5 --output "$plugins/docker-compose" \
  https://github.com/docker/compose/releases/download/v5.8.1/docker-compose-linux-aarch64
echo "e169103deb35aa6633a78eca0a2a0658275d573dd689a33c839c71badfa00cce  $plugins/docker-compose" |
  sha256sum --check
chmod +x "$plugins/docker-compose"

# One gigabyte of memory is enough, but not while old and new containers overlap.
dd if=/dev/zero of=/swap bs=1M count=1024 status=none
chmod 600 /swap
mkswap /swap
swapon /swap
echo "/swap none swap defaults 0 0" >>/etc/fstab

systemctl enable --now docker
