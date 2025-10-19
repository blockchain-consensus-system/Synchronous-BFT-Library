/*
Test functions of the system
*/

package main

import (
	utils "asynclib/src/utils"
	"fmt"
)

func main() {
	fmt.Printf("[Testing] Start testing\n")
	var m utils.IntInt64IntSetMap
	m.Init()
	fmt.Printf("IntInt64IntSetMap: %v\n", m)
	m.Insert(0, 1, 2, 3)
	fmt.Printf("IntInt64IntSetMap: %v\n", m)
	m.Insert(0, 2, 3, 4)
	fmt.Printf("IntInt64IntSetMap: %v\n", m)
	m.Insert(1, 3, 4, 5)
	fmt.Printf("IntInt64IntSetMap: %v\n", m)
	m.Insert(2, 4, 5, 6)
	es := m.GetVal(1, 3, 4)
	fmt.Printf("GetVal(1,3,4): %v\n", es)
	fmt.Printf("[Testing] Successful.\n")
	fmt.Scanln()
}
