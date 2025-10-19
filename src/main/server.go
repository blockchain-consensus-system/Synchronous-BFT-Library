/*
Main function for servers. Start a replica.
*/

package main

import (
	"asynclib/src/communication/receiver"
	"flag"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
)

const (
	helpText = `
Main function for servers. Start a replica. 
server [ReplicaID]
`
)

func main() {
	helpPtr := flag.Bool("help", false, helpText)
	flag.Parse()

	if *helpPtr || len(os.Args) < 2 {
		log.Printf(helpText)
		os.Stdin.Read(make([]byte, 1))
		return
	}

	id := "0"
	if len(os.Args) > 1 {
		id = os.Args[1]
	}

	go pprofListen(id)

	log.Printf("**Starting replica %s", id)
	receiver.StartReceiver(id, true)
}

// pprof analyze cpu profile command:
// go tool pprof http://:8080/debug/pprof/profile
func pprofListen(id string) {
	err := http.ListenAndServe(":808"+id, nil)
	if err != nil {
		fmt.Println("ListenAndServe Err:", err.Error())
		return
	}
}
