#!/bin/bash
rm -r var/log
rm -r etc/key
rm -r etc/thresprf_key
go install src/main/server.go
go install src/main/client.go
go install src/main/keygen.go
go install src/main/ecdsagen.go