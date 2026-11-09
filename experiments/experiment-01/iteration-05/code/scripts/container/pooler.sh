#!/bin/sh
set -eu
busybox-extras httpd -p 9181 -h /telemetry
exec pgbouncer /secrets/pgbouncer.ini
