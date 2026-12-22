#!/bin/sh
# After the package: systemd learns the units; nothing starts until asked.
if command -v systemctl > /dev/null 2>&1; then
  systemctl daemon-reload > /dev/null 2>&1 || true
fi
echo "kib installed. Start the control plane: systemctl enable --now kib-server"
echo "Run pods on this machine too:          systemctl enable --now kib-node"
echo "Anonymous usage statistics are sent once a day; to stop them: sudo kib telemetry off"
