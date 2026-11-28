#!/usr/bin/env bash
# Run inside Ubuntu (WSL2), from the project folder: bash scripts/2-setup-wsl.sh
set -e
sudo apt update
sudo apt install -y openjdk-17-jre-headless software-properties-common
sudo add-apt-repository -y ppa:deadsnakes/ppa
sudo apt update
sudo apt install -y python3.11 python3.11-venv python3.11-dev
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
echo "Done. Next: docker compose -f docker/docker-compose.yml up -d"
