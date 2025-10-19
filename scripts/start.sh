#!/bin/bash
rm -r var/log
rm -r etc/key
rm -r etc/thresprf_key
$GOBIN/keygen 3 2
$GOBIN/ecdsagen 0 2
$GOBIN/server 0 &
$GOBIN/server 1 &
$GOBIN/server 2 &
# $GOBIN/server 3 &
$GOBIN/client 100 0 1 hi