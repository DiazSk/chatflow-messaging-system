#!/bin/bash
# First half of every server's first-boot script. The second half is kafka.sh.tftpl or cassandra.sh.tftpl.
set -euxo pipefail

# fetch <path on the Apache mirrors> <sha512>: unpacks it in /opt/app. The first mirror is fast but
# drops old versions; the archive keeps them all.
fetch() {
    local url
    for url in "https://dlcdn.apache.org/$1" "https://archive.apache.org/dist/$1"; do
        if curl -fsSL --retry 3 -o /tmp/app.tgz "$url"; then break; fi
    done
    echo "$2  /tmp/app.tgz" | sha512sum -c -
    mkdir -p /opt/app
    tar -xzf /tmp/app.tgz -C /opt/app --strip-components=1
    rm /tmp/app.tgz
    useradd --system --home-dir /opt/app app
}

# start_service <command>: runs it as user "app" with the settings in /etc/app.env, now and after every
# reboot, and again if it crashes.
start_service() {
    chown -R app:app /opt/app
    cat > /etc/systemd/system/app.service <<UNIT
[Unit]
After=network-online.target
Wants=network-online.target
[Service]
User=app
EnvironmentFile=/etc/app.env
ExecStart=$*
Restart=always
RestartSec=2
LimitNOFILE=100000
[Install]
WantedBy=multi-user.target
UNIT
    if [ -d /run/systemd/system ]; then
        systemctl enable --now app
    else # an emulator that runs servers as containers has no systemd
        setsid nohup runuser -u app -- bash -c "set -a; . /etc/app.env; exec $*" > /var/log/app.log 2>&1 < /dev/null &
    fi
}
