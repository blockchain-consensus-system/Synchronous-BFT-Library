package sonic

import (
	"asynclib/src/aba/coin"
	"asynclib/src/communication/sender"
	"asynclib/src/cryptolib"
	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"time"
)

var id int64
var iid int
var n int
var verbose bool
var members []int
var sleepTimerValue int
var mapMembers map[int]int

type MBAInstance struct {
	curinstance int
	permutation []int
	allids      []int
	shuffledids []int
	InnerEpoch  utils.IntValue //epoch number
	mbaVal      int
	curCer      []byte //C_i
	Leader      bool
	curLeader   int64
	curVal      int
	inputVal    int
	timer       *time.Timer
	sessionId   int
	//sv_flag     utils.IntBoolMap
	outerRound int
}

var round utils.IntIntIntMap       // round number
var instancestatus utils.IntIntMap // status for each instance
var finalstatus utils.IntIntMap    // status for each instance
var decidedround utils.IntIntMap
var decidedvalue utils.IntIntMap
var decidedMBAvalue utils.IntIntMap

var bvalMap utils.IntIntDoubleSetMap
var auxvals utils.IntIntSetMap
var auxnodes utils.IntIntInt64SetMap
var bvalCert quorum.ThresholdSig
var initMap_MBA utils.IntInt64IntSetMap
var initValCount utils.IntIntIntMap
var distvals utils.IntIntSetMap
var distnodes utils.IntIntInt64SetMap
var initCert quorum.ThresholdSig
var distCert quorum.ThresholdSig
var sv_distCert utils.IntBytesMap
var sendTerminateNodes utils.IntIntInt64SetMap
var terminateflag utils.BoolValue
var repeatflag utils.IntBoolMap

var findTimerStart utils.IntIntInt64Map
var findTimerFinish utils.IntIntInt64Map
var findTimerNum utils.IntIntIntMap

var testInput utils.IntIntIntMap

func InitParametersForMBAInstance(mbainstance *MBAInstance) {
	//mbainstance.sv_flag.Init()
}

func QueryStatus(instanceid int) bool {
	v, exist := finalstatus.Get(instanceid)
	return exist && v >= int(STATUS_DECIDED)
}

func HandleABAMsg(inputMsg []byte) {
	tmp := message.DeserializeMessageWithSignature(inputMsg)
	input := tmp.Msg
	content := message.DeserializeReplicaMessage(input)
	mtype := content.Mtype

	if !cryptolib.VerifyMAC(content.Source, tmp.Msg, tmp.Sig) {
		log.Printf("[Authentication Error] The signature of aba message has not been verified.")
		return
	}

	//log.Printf("handling message from %v, type %v", content.Source, mtype)
	switch mtype {
	case message.ABA_BVAL:
		HandleBVAL(content)
	case message.ABA_AUX:
		HandleAUX(content)
	case message.ABA_INIT_MBA:
		HandleInit_MBA(content)
	case message.ABA_DIST_MBA:
		HandleDist_MBA(content)
	case message.ABA_TERMINATE_MBA:
		HandleTerminate_MBA(content)
	default:
		log.Printf("not supported")
	}
}

func GenHashOfMessages(instanceid int, val []byte) []byte {
	return cryptolib.GenInstanceHash(utils.IntToBytes(instanceid), val)
}

func StartBA(mbainstance *MBAInstance, instanceid int, roundnum int, sessionid int, input int, mbaval int, ba_cert []byte) {
	mbainstance.curinstance = instanceid
	mbainstance.sessionId = sessionid
	r, _ := round.Get(instanceid, mbainstance.outerRound)

	mbainstance.curCer = ba_cert
	mbainstance.mbaVal = mbaval

	/*
		if r != roundnum {
			return
		}
	*/

	p := fmt.Sprintf("[%v] Starting Sonic BA round %v with value %v", instanceid, r, input)
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Starting BA round %v with value %v", instanceid, r, input)

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_BVAL,
		Instance: instanceid,
		Source:   id,
		Value:    input,
		Round:    r,
	}

	if r == 0 && input == 1 {
		msg.AuxVal = mbainstance.mbaVal
		msg.Payload = mbainstance.curCer
	}

	h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
	h1 := GenHashOfMessages(msg.Round, h)
	sig := cryptolib.GenSig(msg.Source, h1)
	msg.Sig = sig
	//log.Printf("bval sig val %v, id %v", input, id)

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize BA message")
	}
	sender.MACBroadcast(msgbyte, message.ABA)                     // pre-vote
	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond) // timer t1
	SecondStage(mbainstance)
}

func InitBA(thisid int64, numNodes int, ver bool, mem []int, st int) {
	id = thisid
	iid, _ = utils.Int64ToInt(id)
	n = numNodes
	verbose = ver
	quorum.StartMajQuorum(n)
	members = mem
	sleepTimerValue = st
	cryptolib.StartECDSA(thisid, numNodes)
	round.Init()

	//log.Printf("starting BA!!!n %d quorum size %d", n, quorum.SQuorumSize())
	//initialize round numbers to 0 for all instances
	mapMembers = make(map[int]int)

	InitParameters()

	instancestatus.Init()
	finalstatus.Init()
	decidedround.Init()
	decidedvalue.Init()
	decidedMBAvalue.Init()

	coin.InitCoin(n, id, quorum.SQuorumSize(), mem, ver)
}

func InitPer() {
	coin.InitCoin(n, id, quorum.SQuorumSize(), members, verbose)
	coin.SetMode(false) // obtain entire hash instead of one coin by setting cointype/coinmode to false
}

func InitParameters() {
	initMap_MBA.Init()
	//distMap_MBA.Init()
	distvals.Init()
	distnodes.Init()
	bvalMap.Init()
	auxvals.Init()
	auxnodes.Init()
	initCert.Init()
	distCert.Init()
	bvalCert.Init()
	initValCount.Init()
	sv_distCert.Init()
	sendTerminateNodes.Init()
	terminateflag.Init()
	repeatflag.Init()
	testInput.Init()
}

func InitParametersForEpoch(mbainstance *MBAInstance, e int, instanceids []int) {
	if mbainstance.InnerEpoch.Get() <= e {
		mbainstance.InnerEpoch.Set(e)
	} else {
		return
	}
	mbainstance.allids = instanceids
	mbainstance.curVal = -1
}

func StartMBA(mbainstance *MBAInstance, instanceid int, roundnum int, sessionid int, input int) {
	mbainstance.curinstance = instanceid
	mbainstance.sessionId = sessionid
	mbainstance.outerRound = 0
	testInput.Insert(instanceid, mbainstance.outerRound, input)

	/*
		if r != roundnum {
			return
		}
	*/

	p := fmt.Sprintf("[%v] Starting Sonic MBA round %v with value %v", instanceid, mbainstance.outerRound, input)
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Starting BA round %v with value %v", instanceid, r, input)

	if mbainstance.outerRound == 0 {
		p := fmt.Sprintf("[%v] Starting Sonic MBA pre-round with value %v", instanceid, input)
		logging.PrintLog(verbose, logging.NormalLog, p)
		msg := message.ReplicaMessage{
			Mtype:    message.ABA_INIT_MBA,
			Instance: mbainstance.curinstance,
			Source:   id,
			Value:    input,
			Round:    mbainstance.outerRound,
		}

		h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
		h2 := GenHashOfMessages(msg.Round, h)
		sig := cryptolib.GenSig(msg.Source, h2)
		msg.Sig = sig
		//log.Printf("init sig instance %v, round %v, val %v", mbainstance.curinstance, r, input)

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize init message")
		}

		sender.MACBroadcast(msgbyte, message.ABA) // input
		findTimerStart.Insert(msg.Instance, msg.Epoch, utils.MakeTimestamp())
		time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond) // timer t1
		ElectAndDistribute_MBA(mbainstance)
	}
}

func InitMBA(thisid int64, numNodes int, ver bool, mem []int, st int) {
	id = thisid
	iid, _ = utils.Int64ToInt(id)
	n = numNodes
	verbose = ver
	quorum.StartMajQuorum(n)
	members = mem
	sleepTimerValue = st
	cryptolib.StartECDSA(thisid, numNodes)
	round.Init()

	//log.Printf("starting BA!!!n %d quorum size %d", n, quorum.SQuorumSize())
	//initialize round numbers to 0 for all instances
	mapMembers = make(map[int]int)

	InitParameters()
	InitPer()
	instancestatus.Init()
	finalstatus.Init()
	decidedround.Init()
	decidedvalue.Init()
	decidedMBAvalue.Init()

	findTimerStart.Init()
	findTimerFinish.Init()
	findTimerNum.Init()
}
