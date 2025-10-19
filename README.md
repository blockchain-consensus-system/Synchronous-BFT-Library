# Synchronous BFT Library

#### Description
Implementation of several synchronous BFT protocols from a modular software framework
1. Sonic & P-Sonic (IEEE SRDS 2025)
2. Sync HotStuff (IEEE S&P 2020)
3. Sync HotStuff-R (OPODIS 2022)
4. ADDNR (FC 2019)


#### Installation

1.  Build the repo:

Windows: call scripts/build.bat

Linux:   ./scripts/build.sh


#### Instructions

set up PATHs 

 export GOPATH=$PWD
 
 export GOBIN=$PWD/bin


1.  generate the keys
For ECDSA: 
```
	go build src/main/ecdsagen.go 
```

For Threshold PRF (common coin):
```
	go build src/main/keygen.go 
```

Genenrate ECDSA Keys:
```
	ecdsagen [initid] [endid]
```
[initid] is the first node's id, [endid] is the last node's id, e.g., ecdsagen 0 3 generates keys for node 0 to 3

Genenrate Therehold PRF Keys:
```
	keygen [n] [k]
```
[k] is the threshold, most of the time k can be set to f+1 (for low-threshold common coin)


2.  start the servers 
server [id]


3.  start the client
client [cid] [TypeOfRequest]

    [TypeOfRequest]:
    	0 - write
		1 - write batch


    Write request:
    client-start [id] 0 [numberRequestsPerClient] [message] [frequency]

    [message]:
    	optional 

    Eamples:
    	1. client-start 100 0 1 hi 
    	//start a client with ID = 100, and send one write request with content "hi"

    	2. client-start 100 0 10 
    	//start a client with ID = 100, and send 10 write requests with default "hello" message
		
		3. client-start 100 1 10 hi 5
    	//start a client with ID = 100, and send batch requests with size 10 and default "hi" message,frequency is 5
	

