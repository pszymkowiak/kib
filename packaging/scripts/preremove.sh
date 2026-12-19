#!/bin/sh
if command -v systemctl > /dev/null 2>&1; then
  systemctl stop kib-node kib-server > /dev/null 2>&1 || true
  systemctl disable kib-node kib-server > /dev/null 2>&1 || true
fi
