# Protoc #


cd src
protoc -I proto/ proto/communication.proto --go_out=plugins=grpc:proto


# Requirements #
Go 

# Configure #
export GOBIN = $PWD/bin
export GOPATH = $PWD 

# Build #
windows 
call scripts/build.bat

Linux 
./scripts/build.sh

go get github.com/klauspost/cpuid
go get github.com/klauspost/reedsolomon
go get github.com/cbergoon/merkletree

