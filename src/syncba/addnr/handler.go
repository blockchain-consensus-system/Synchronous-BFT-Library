package addnr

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
var cointype bool
var changevote bool
var curinstance int

var permutation []int
var localinput int
var allids []int
var shuffledids []int
var epoch utils.IntValue //epoch number
var localk utils.IntValue
var mbaVal int
var curCer []byte //C_i
var Leader bool
var curLeader int64
var curVal int = -1
var inputVal int
var timer *time.Timer

var sessionId int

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
	/*
		case message.ABA_INIT:
			HandleInit(content)
		case message.ABA_PREPARE1:
			HandlePrepare1(content)
		case message.ABA_PREPARE2:
			HandlePrepare2(content)
		case message.ABA_BVAL:
			HandleBVAL(content)
		case message.ABA_AUX:
			HandleAUX(content)
		case message.ABA_CONF:
			HandleConf(content)
		case message.ABA_FINAL:
			HandleFinal(content)
	*/
	case message.ABA_INIT_MBA:
		HandleInit_MBA(content)
	case message.ABA_PREPARE1_MBA:
		HandlePrepare1_MBA(content)
	case message.ABA_PREPARE2_MBA:
		HandlePrepare2_MBA(content)
	case message.ABA_BVAL_MBA:
		HandleBVAL_MBA(content)
	case message.ABA_AUX_MBA:
		HandleAUX_MBA(content)
	case message.ABA_CONF_MBA:
		HandleConf_MBA(content)
	case message.ABA_FINAL_MBA:
		HandleFinal_MBA(content)
	default:
		log.Printf("not supported")
	}
}

func GenHashOfMessages(instanceid int, val []byte) []byte {
	return cryptolib.GenInstanceHash(utils.IntToBytes(instanceid), val)
}

/*
func StartBA(instanceid int, roundnum int, sessionid int, input int) {
	localinput = input
	inputVal = input

	curinstance = instanceid
	sessionId = sessionid
	r, _ := round.Get(instanceid)

	//if r != roundnum {
	//	return
	//}

	p := fmt.Sprintf("[%v] Starting ADDNR BA round %v with value %v", instanceid, r, input)
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Starting BA round %v with value %v", instanceid, r, input)

	//add one step to get the initial certificate to transform synod protocol to BA
	if roundnum == 0 {
		p := fmt.Sprintf("[%v] Starting ADDNR BA pre-round with value %v", instanceid, input)
		logging.PrintLog(verbose, logging.NormalLog, p)
		msg := message.ReplicaMessage{
			Mtype:    message.ABA_INIT,
			Instance: curinstance,
			Source:   id,
			Value:    input,
			Round:    r,
		}

		h := GenHashOfMessages(instanceid, utils.IntToBytes(input))
		h1 := GenHashOfMessages(r, h)
		sig := cryptolib.GenSig(id, h1)
		msg.Sig = sig

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize init message")
		}

		sender.MACBroadcast(msgbyte, message.ABA)
		time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
		PreRound()
	}

	Prepare1()
}
*/

/*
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
	for i := 0; i < len(members); i++ {
		round.Insert(members[i], 0)
		mapMembers[members[i]] = i
	}

	InitParameters()
	InitPer()
	instancestatus.Init()
	finalstatus.Init()
	decidedround.Init()
	//decidedvalue.Init()
	decidedMBAvalue.Init()

	curVal = -1
}
*/

func InitPer() {
	coin.InitCoin(n, id, quorum.SQuorumSize(), members, verbose)
	coin.SetMode(false) // obtain entire hash instead of one coin by setting cointype/coinmode to false
}

func InitParameters() {
	//initMap.Init()
	initMap_MBA.Init()
	//prepare1Map.Init()
	prepare2Map.Init()
	//bvalMap.Init()
	bvalMap_MBA.Init()
	auxvals.Init()
	auxnodes.Init()
	localk.Init()
	initCert.Init()
	confCert.Init()
}

func InitParametersForEpoch(e int, instanceids []int) {
	if epoch.Get() <= e {
		epoch.Set(e)
	} else {
		return
	}
	allids = instanceids
	curVal = -1
}

// implement ADDNR_MBA
func StartMBA(instanceid int, roundnum int, sessionid int, input int) {
	localinput = input
	inputVal = input

	curinstance = instanceid
	sessionId = sessionid
	r, _ := round.Get(instanceid)

	/*
		if r != roundnum {
			return
		}
	*/

	p := fmt.Sprintf("[%v] Starting ADDNR MBA round %v with value %v", instanceid, r, input)
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Starting BA round %v with value %v", instanceid, r, input)

	//add one step to get the initial certificate to transform synod protocol to BA
	if roundnum == 0 {
		p := fmt.Sprintf("[%v] Starting ADDNR MBA pre-round with value %v", instanceid, input)
		logging.PrintLog(verbose, logging.NormalLog, p)
		msg := message.ReplicaMessage{
			Mtype:    message.ABA_INIT_MBA,
			Instance: curinstance,
			Source:   id,
			Value:    input,
			Round:    r,
		}

		h := GenHashOfMessages(curinstance, utils.IntToBytes(input))
		h1 := GenHashOfMessages(r, h)
		sig := cryptolib.GenSig(id, h1)
		msg.Sig = sig

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize init message")
		}

		sender.MACBroadcast(msgbyte, message.ABA) //extra step for byzantine agreement
		time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
		PreRound_MBA()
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
	for i := 0; i < len(members); i++ {
		round.Insert(members[i], 0)
		mapMembers[members[i]] = i
	}

	InitParameters()
	InitPer()
	instancestatus.Init()
	finalstatus.Init()
	decidedround.Init()
	//decidedvalue.Init()
	decidedMBAvalue.Init()

	curVal = -1
}
