#!/bin/sh
# Run as root with the absolute deployment directory and deployment user.
set -eu
deploy_dir=$(realpath "${1:?Absolute path to DanceMusicPy/deploy required}")
deploy_user=${2:?Deployment user required}
test -f "$deploy_dir/compose.yaml"
case "$deploy_dir" in *[!a-zA-Z0-9_./-]*) echo 'Use a deployment path without whitespace or shell metacharacters'; exit 1;; esac
id "$deploy_user" >/dev/null
deploy_group=$(id -gn "$deploy_user")
project_dir=$(dirname "$deploy_dir")
command -v logrotate >/dev/null || { echo 'Install logrotate before registering the retention schedules'; exit 1; }
install -d -o "$deploy_user" -g "$deploy_group" -m 750 "$deploy_dir/logs" "$deploy_dir/backups"
install -d -o 10001 -g 10001 -m 750 "$deploy_dir/logs/api"
install -d -m 755 /var/log/dancesongs.vain-software.de
touch "$deploy_dir/logs/scheduler.log"
chown "$deploy_user:$deploy_group" "$deploy_dir/logs/scheduler.log"
chmod 640 "$deploy_dir/logs/scheduler.log"
cat > /etc/systemd/system/dancemusic@.service <<EOF
[Unit]
Description=DanceMusic %i job
After=docker.service network-online.target
Requires=docker.service
StartLimitIntervalSec=2h
StartLimitBurst=3
[Service]
Type=oneshot
User=$deploy_user
WorkingDirectory=$deploy_dir
StandardOutput=append:$deploy_dir/logs/scheduler.log
StandardError=inherit
UMask=0027
ExecStart=/usr/bin/docker compose --profile ops run --rm jobs python -m helpers.run_job %i
TimeoutStartSec=35min
Nice=10
Restart=on-failure
RestartSec=5min
EOF
for job in monthly global personal dirty retention; do
  case "$job" in
    monthly) calendar='*-*-01 02:15:00 Europe/Berlin';;
    global) calendar='Mon *-*-* 02:30:00 Europe/Berlin';;
    personal) calendar='Mon *-*-* 03:00:00 Europe/Berlin';;
    dirty) calendar='*-*-* *:0/15:00 Europe/Berlin';;
    retention) calendar='*-*-* *:05:00 Europe/Berlin';;
  esac
  cat > "/etc/systemd/system/dancemusic-$job.timer" <<EOF
[Unit]
Description=DanceMusic $job schedule (single owner: systemd)
[Timer]
OnCalendar=$calendar
Persistent=true
RandomizedDelaySec=30
Unit=dancemusic@$job.service
[Install]
WantedBy=timers.target
EOF
done
cat > /etc/systemd/system/dancemusic-file-retention.service <<EOF
[Unit]
Description=DanceMusic backup and host-file retention (no database dependency)
[Service]
Type=oneshot
User=$deploy_user
WorkingDirectory=$project_dir
Environment=BACKUP_DIR=$deploy_dir/backups
ExecStart=/usr/bin/python3 -m helpers.retention --files-only
StandardOutput=append:$deploy_dir/logs/scheduler.log
StandardError=inherit
UMask=0077
EOF
cat > /etc/systemd/system/dancemusic-file-retention.timer <<EOF
[Unit]
Description=DanceMusic hourly backup and host-file retention
[Timer]
OnCalendar=*-*-* *:10:00 Europe/Berlin
Persistent=true
Unit=dancemusic-file-retention.service
[Install]
WantedBy=timers.target
EOF
cat > /etc/logrotate.d/dancemusic <<EOF
"$deploy_dir/logs/scheduler.log" "/var/log/dancesongs.vain-software.de/*.log" {
    daily
    rotate 29
    maxage 30
    missingok
    notifempty
    compress
    delaycompress
    copytruncate
    su root root
}
EOF
systemctl daemon-reload
systemctl enable --now dancemusic-monthly.timer dancemusic-global.timer dancemusic-personal.timer dancemusic-dirty.timer dancemusic-retention.timer dancemusic-file-retention.timer
systemctl list-timers 'dancemusic-*'
