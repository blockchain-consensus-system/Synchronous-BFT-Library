/*
Test functions of the system
*/

package main

import (
	prf "asynclib/src/cryptolib/threshprf"
	"log"
)

func main() {
	log.Printf("[Testing] Start testing")
	prf.SetHomeDir()
	prf.Test_course_10()
	log.Printf("[Testing] Successful.")
}
