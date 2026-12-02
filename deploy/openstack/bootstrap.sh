
#!/usr/bin/env bash

# ==================================================
# SENSORSTREAM - OPENSTACK VM BOOTSTRAP
#
# Target: Ubuntu 24.04 LTS
# Architecture: Single VM demonstration deployment
#
# Installs:
# - Java 21
# - Apache Kafka 4.4.0 (KRaft)
# - Python 3.12
# - SensorStream application
# - DuckDB and Parquet dependencies
# - Systemd consumer service
# - Systemd dashboard service
# ==================================================

set -Eeuo pipefail

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

REPO_URL="https://github.com/dev-bhoomi17/SensorStream.git"

APP_USER="sensorstream"
APP_DIR="/opt/sensorstream"

KAFKA_VERSION="4.4.0"
KAFKA_ARCHIVE="kafka_2.13-${KAFKA_VERSION}.tgz"
KAFKA_HOME="/opt/kafka_2.13-${KAFKA_VERSION}"

KAFKA_DATA_DIR="/var/lib/sensorstream/kafka-data"

SERVER_PROPERTIES="${KAFKA_HOME}/config/server.properties"

KAFKA_TOPIC="iot-sensor-data"

# --------------------------------------------------
# ROOT CHECK
# --------------------------------------------------

if [[ "${EUID}" -ne 0 ]]; then
    echo "ERROR: Run this script with sudo."
    echo "Example: sudo bash bootstrap.sh"
    exit 1
fi

# --------------------------------------------------
# OPERATING SYSTEM CHECK
# --------------------------------------------------

if [[ ! -f /etc/os-release ]]; then
    echo "ERROR: Cannot identify operating system."
    exit 1
fi

source /etc/os-release

if [[ "${ID:-}" != "ubuntu" || "${VERSION_ID:-}" != "24.04" ]]; then
    echo "ERROR: This script targets Ubuntu 24.04 LTS."
    exit 1
fi

echo "=============================================="
echo "SENSORSTREAM OPENSTACK DEPLOYMENT"
echo "=============================================="

# --------------------------------------------------
# INSTALL SYSTEM DEPENDENCIES
# --------------------------------------------------

export DEBIAN_FRONTEND=noninteractive

apt-get update

apt-get install -y \
    openjdk-21-jre-headless \
    python3.12 \
    python3.12-venv \
    git \
    curl \
    ca-certificates \
    tar

# --------------------------------------------------
# CREATE APPLICATION USER
# --------------------------------------------------

if ! id "${APP_USER}" >/dev/null 2>&1; then

    useradd \
        --system \
        --create-home \
        --home-dir "/var/lib/sensorstream" \
        --shell /usr/sbin/nologin \
        "${APP_USER}"

fi

# --------------------------------------------------
# CLONE OR UPDATE REPOSITORY
# --------------------------------------------------

if [[ -d "${APP_DIR}/.git" ]]; then

    echo "Updating SensorStream repository..."

    git -C "${APP_DIR}" pull --ff-only origin main

else

    if [[ -e "${APP_DIR}" ]]; then
        echo "ERROR: ${APP_DIR} exists but is not a Git repository."
        exit 1
    fi

    echo "Cloning SensorStream..."

    git clone "${REPO_URL}" "${APP_DIR}"

fi

# --------------------------------------------------
# CREATE APPLICATION DIRECTORIES
# --------------------------------------------------

mkdir -p \
    "${APP_DIR}/data/raw" \
    "${APP_DIR}/data/processed" \
    "${APP_DIR}/data/quarantine" \
    "${APP_DIR}/logs" \
    "${KAFKA_DATA_DIR}"

chown -R "${APP_USER}:${APP_USER}" \
    "${APP_DIR}" \
    "/var/lib/sensorstream"

# --------------------------------------------------
# DOWNLOAD APACHE KAFKA
# --------------------------------------------------

if [[ ! -x "${KAFKA_HOME}/bin/kafka-server-start.sh" ]]; then

    echo "Downloading Apache Kafka ${KAFKA_VERSION}..."

    curl \
        --fail \
        --location \
        --retry 8 \
        --retry-all-errors \
        --retry-delay 4 \
        --output "/tmp/${KAFKA_ARCHIVE}" \
        "https://dlcdn.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_ARCHIVE}"

    tar -xzf "/tmp/${KAFKA_ARCHIVE}" -C /opt

    rm -f "/tmp/${KAFKA_ARCHIVE}"

fi

chown -R "${APP_USER}:${APP_USER}" "${KAFKA_HOME}"

# --------------------------------------------------
# CONFIGURE KAFKA STORAGE
# --------------------------------------------------

echo "Configuring Kafka storage..."

if grep -qE '^[[:space:]]*log\.dirs=' "${SERVER_PROPERTIES}"; then

    sed -i -E \
        "s|^[[:space:]]*log\.dirs=.*|log.dirs=${KAFKA_DATA_DIR}|" \
        "${SERVER_PROPERTIES}"

else

    echo "log.dirs=${KAFKA_DATA_DIR}" >> "${SERVER_PROPERTIES}"

fi

# Keep Kafka accessible only on the local VM.
if grep -qE '^[[:space:]]*advertised\.listeners=' "${SERVER_PROPERTIES}"; then

    sed -i -E \
        's|^[[:space:]]*advertised\.listeners=.*|advertised.listeners=PLAINTEXT://127.0.0.1:9092|' \
        "${SERVER_PROPERTIES}"

else

    echo "advertised.listeners=PLAINTEXT://127.0.0.1:9092" \
        >> "${SERVER_PROPERTIES}"

fi

chown -R "${APP_USER}:${APP_USER}" \
    "${KAFKA_HOME}" \
    "/var/lib/sensorstream"

# --------------------------------------------------
# INITIALIZE KRAFT STORAGE ONCE
# --------------------------------------------------

if [[ ! -f "${KAFKA_DATA_DIR}/meta.properties" ]]; then

    echo "Initializing Kafka KRaft storage..."

    CLUSTER_ID="$(
        runuser -u "${APP_USER}" -- \
        "${KAFKA_HOME}/bin/kafka-storage.sh" random-uuid |
        tail -n 1 |
        tr -d '\r'
    )"

    if [[ -z "${CLUSTER_ID}" ]]; then
        echo "ERROR: Could not generate Kafka cluster ID."
        exit 1
    fi

    runuser -u "${APP_USER}" -- \
        "${KAFKA_HOME}/bin/kafka-storage.sh" \
        format \
        --standalone \
        -t "${CLUSTER_ID}" \
        -c "${SERVER_PROPERTIES}"

else

    echo "Existing KRaft storage detected. Skipping formatting."

fi

# --------------------------------------------------
# CONFIGURE KAFKA SYSTEMD SERVICE
# --------------------------------------------------

cat > /etc/systemd/system/kafka.service <<EOF
[Unit]
Description=Apache Kafka KRaft Broker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${APP_USER}
Group=${APP_USER}

Environment="KAFKA_HEAP_OPTS=-Xms512M -Xmx512M"

ExecStart=${KAFKA_HOME}/bin/kafka-server-start.sh ${SERVER_PROPERTIES}

Restart=on-failure
RestartSec=5
TimeoutStopSec=120
LimitNOFILE=100000

[Install]
WantedBy=multi-user.target
EOF

# --------------------------------------------------
# CREATE PYTHON VIRTUAL ENVIRONMENT
# --------------------------------------------------

if [[ ! -x "${APP_DIR}/.venv/bin/python" ]]; then

    runuser -u "${APP_USER}" -- \
        python3.12 -m venv "${APP_DIR}/.venv"

fi

runuser -u "${APP_USER}" -- \
    "${APP_DIR}/.venv/bin/python" -m pip install --upgrade pip

runuser -u "${APP_USER}" -- \
    "${APP_DIR}/.venv/bin/python" -m pip install \
    -r "${APP_DIR}/requirements.txt"

# --------------------------------------------------
# START KAFKA
# --------------------------------------------------

systemctl daemon-reload

systemctl enable --now kafka.service

echo "Waiting for Kafka broker..."

KAFKA_READY=0

for attempt in $(seq 1 60); do

    if runuser -u "${APP_USER}" -- \
        "${KAFKA_HOME}/bin/kafka-topics.sh" \
        --bootstrap-server 127.0.0.1:9092 \
        --list >/dev/null 2>&1; then

        KAFKA_READY=1
        break

    fi

    sleep 2

done

if [[ "${KAFKA_READY}" -ne 1 ]]; then

    echo "ERROR: Kafka did not become ready."

    systemctl status kafka.service --no-pager || true

    exit 1

fi

# --------------------------------------------------
# CREATE KAFKA TOPIC
# --------------------------------------------------

runuser -u "${APP_USER}" -- \
    "${KAFKA_HOME}/bin/kafka-topics.sh" \
    --bootstrap-server 127.0.0.1:9092 \
    --create \
    --if-not-exists \
    --topic "${KAFKA_TOPIC}" \
    --partitions 1 \
    --replication-factor 1

# --------------------------------------------------
# CONSUMER SYSTEMD SERVICE
# --------------------------------------------------

cat > /etc/systemd/system/sensorstream-consumer.service <<EOF
[Unit]
Description=SensorStream Continuous Kafka Consumer
Requires=kafka.service
After=kafka.service network-online.target

[Service]
Type=simple
User=${APP_USER}
Group=${APP_USER}

WorkingDirectory=${APP_DIR}

Environment=PYTHONUNBUFFERED=1

ExecStart=${APP_DIR}/.venv/bin/python -m src.consumer

Restart=on-failure
RestartSec=5

KillSignal=SIGINT
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
EOF

# --------------------------------------------------
# DASHBOARD SYSTEMD SERVICE
# --------------------------------------------------

cat > /etc/systemd/system/sensorstream-dashboard.service <<EOF
[Unit]
Description=SensorStream Streamlit Dashboard
After=network-online.target sensorstream-consumer.service
Wants=sensorstream-consumer.service

[Service]
Type=simple
User=${APP_USER}
Group=${APP_USER}

WorkingDirectory=${APP_DIR}

Environment=PYTHONUNBUFFERED=1

ExecStart=${APP_DIR}/.venv/bin/python -m streamlit run ${APP_DIR}/dashboard/app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true

Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

# --------------------------------------------------
# ENABLE APPLICATION SERVICES
# --------------------------------------------------

systemctl daemon-reload

systemctl enable --now \
    sensorstream-consumer.service \
    sensorstream-dashboard.service

# --------------------------------------------------
# FINAL STATUS
# --------------------------------------------------

echo ""
echo "=============================================="
echo "SENSORSTREAM DEPLOYMENT PREPARATION COMPLETE"
echo "=============================================="

echo ""
echo "Kafka:"
systemctl is-active kafka.service

echo ""
echo "Consumer:"
systemctl is-active sensorstream-consumer.service

echo ""
echo "Dashboard:"
systemctl is-active sensorstream-dashboard.service

echo ""
echo "Kafka topic:"
runuser -u "${APP_USER}" -- \
    "${KAFKA_HOME}/bin/kafka-topics.sh" \
    --list \
    --bootstrap-server 127.0.0.1:9092

echo ""
echo "Dashboard is listening on:"
echo "127.0.0.1:8501"

echo ""
echo "Kafka is listening locally on:"
echo "127.0.0.1:9092"

echo ""
echo "Use an SSH tunnel to access the dashboard."
echo "See deploy/openstack/README.md."
