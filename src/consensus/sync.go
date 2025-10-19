package consensus

import (
	"asynclib/src/syncba/addnr"
	ba "asynclib/src/syncba/sonic"
	"asynclib/src/syncba/synchotstuff"
	"log"

	//"asynclib/src/quorum"
	"asynclib/src/utils"
	"time"

	//"asynclib/src/message"

	"asynclib/src/config"
)

func StartADDNR() {

	/*initial value set to 0
	r := rand.New(rand.NewSource(time.Now().UnixNano() + id))
	input := r.Intn(1)
	*/

	//initial value set to 1
	input := 1

	/*
		r := rand.New(rand.NewSource(time.Now().UnixNano() + id))
		input := r.Int() % 2
	*/
	t1 = utils.MakeTimestamp()
	instanceid := outerEpoch.Get()
	log.Printf("starting addnr epoch %v with input %v!", instanceid, input)

	//add session id
	sessionid := config.SessionID()
	addnr.StartMBA(instanceid, 0, sessionid, input)
	MonitorADDNRBAStatus(instanceid)
}

func StartSonic(mbainstance *ba.MBAInstance) {
	/*initial value set to 0
	var randv int
	for i := 0; i < 10; i++ {
		r := rand.New(rand.NewSource(time.Now().UnixNano() + id))
		randv += r.Intn(1)
	}
	input := randv % 2
	*/

	//initial value set to 1
	input := 1

	/*initial value set to be random
	var randv int
	r := rand.New(rand.NewSource(time.Now().UnixNano() + id))
	input := r.Int() % 2
	*/

	instanceid := mbainstance.InnerEpoch.Get()
	//add session id
	sessionid := config.SessionID()
	log.Printf("starting ba epoch %v with input %v!", instanceid, input)
	t1 = utils.MakeTimestamp()
	ba.StartBA(mbainstance, instanceid, 0, sessionid, input, 0, nil)
	//go MonitorSonicBAStatus(mbainstance, instanceid)
}

func MonitorSonicBAStatus(mbainstance *ba.MBAInstance, e int) {
	for {
		if mbainstance.InnerEpoch.Get() > e {
			return
		}

		instanceid := e
		status := ba.QueryStatus(instanceid)

		if status {
			curStatus.SetStatus(mbainstance.InnerEpoch.Get(), READY)
			ExitBAEpoch(mbainstance, nil)
			return
		}

		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	}
}

func MonitorADDNRBAStatus(e int) {
	for {
		if outerEpoch.Get() > e {
			return
		}

		instanceid := e
		status := addnr.QueryStatus(instanceid)

		if status {
			curStatus.SetStatus(outerEpoch.Get(), READY)
			ExitBAEpoch(nil, nil)
			return
		}

		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	}
}

func MonitorSyncHotStuffStatus(mbainstance *synchotstuff.MBAInstance, e int) {
	for {
		if mbainstance.InnerEpoch.Get() > e {
			return
		}

		instanceid := e
		status := synchotstuff.QueryStatus(instanceid)

		if status {
			curStatus.SetStatus(mbainstance.InnerEpoch.Get(), READY)
			ExitBAEpoch(nil, mbainstance)
			return
		}

		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	}
}

func MonitorBFTProposeStatus(e int) {
	for {
		if outerEpoch.Get() > e {
			return
		}
		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	}
}

func ExitBAEpoch(sonicinstance *ba.MBAInstance, synchotstuffinstance *synchotstuff.MBAInstance) {
	t2 := utils.MakeTimestamp()
	if (t2 - t1) == 0 {
		log.Printf("Latancy is zero!")
		return
	}

	log.Printf("*****epoch ends with latency %v ms", t2-t1)
	//outerEpoch.Increment()

	switch consensus {
	case ADDNR:
		addnr.InitParametersForEpoch(outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case Sonic:
		ba.InitParametersForEpoch(sonicinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case ADDNR_MBA:
		addnr.InitParametersForEpoch(outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case Sonic_MBA:
		ba.InitParametersForEpoch(sonicinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case SyncHotStuff_MBA:
		synchotstuff.InitParametersForEpoch(synchotstuffinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case BFT_MBA_SV_Sonic:
		ba.InitParametersForEpoch(sonicinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		//case BFT_MBA_SV_ADDNR:
		//	addnr.InitParametersForEpoch(outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case SyncHotStuff_Original:
		synchotstuff.InitParametersForEpoch(synchotstuffinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
	case SyncHotStuff_Original_Rotate:
		synchotstuff.InitParametersForEpoch(synchotstuffinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		/*case BFT_MBA_SyncHotStuff:
			synchotstuff.InitParametersForEpoch(synchotstuffinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		case BFT_MBA_SyncHotStuff_Election:
			synchotstuff.InitParametersForEpoch(synchotstuffinstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())*/
	}
}

func InitSyncBA(ba int) {
	log.Printf("running ba!")
}

func StartADDNR_MBA(input int) {
	t1 = utils.MakeTimestamp()
	instanceid := outerEpoch.Get()
	log.Printf("starting addnr epoch %v with input %v!", instanceid, input)

	//add session id
	sessionid := config.SessionID()
	go addnr.StartMBA(instanceid, 0, sessionid, input)
	if consensus == ADDNR || consensus == ADDNR_MBA {
		MonitorADDNRBAStatus(instanceid)
	}
}

func StartSonic_MBA(mbainstance *ba.MBAInstance, input int) {
	instanceid := mbainstance.InnerEpoch.Get()
	//add session id
	sessionid := config.SessionID()
	log.Printf("starting ba epoch %v with input %v!", instanceid, input)
	t1 = utils.MakeTimestamp()
	ba.StartMBA(mbainstance, instanceid, 0, sessionid, input)
	if consensus == Sonic || consensus == Sonic_MBA {
		MonitorSonicBAStatus(mbainstance, instanceid)
	}
}

func StartSyncHotStuff_Original(mbainstance *synchotstuff.MBAInstance, input int, data []byte) {
	dataPayload := make([][]byte, 1)
	dataPayload[0] = data
	t1 = utils.MakeTimestamp()
	instanceid := mbainstance.InnerEpoch.Get()
	sessionid := config.SessionID()
	log.Printf("starting ba epoch %v with input %v!", instanceid, input)

	go synchotstuff.StartMBA(mbainstance, instanceid, sessionid, input, nil, dataPayload)
	if consensus == SyncHotStuff_MBA {
		MonitorSyncHotStuffStatus(mbainstance, instanceid)
	}
}

// func StartSyncHotStuff(mbainstance *synchotstuff.MBAInstance, input int) {
/*func StartSyncHotStuff(mbainstance *synchotstuff.MBAInstance, input int, hashchain [][]byte, bftcert [][]byte) {
	t1 = utils.MakeTimestamp()
	instanceid := mbainstance.InnerEpoch.Get()
	sessionid := config.SessionID()
	log.Printf("starting ba epoch %v with input %v!", instanceid, input)

	go synchotstuff.MonitorViewChange(mbainstance)
	go synchotstuff.StartMBA(mbainstance, instanceid, sessionid, input, hashchain, bftcert)
	//synchotstuff.StartMBA(mbainstance, instanceid, sessionid, input)
	if consensus == SyncHotStuff_MBA {
		MonitorSyncHotStuffStatus(mbainstance, instanceid)
	}
}*/
