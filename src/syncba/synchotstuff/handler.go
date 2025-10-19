package synchotstuff

import (
	"asynclib/src/aba/coin"
	"asynclib/src/communication/sender"
	"asynclib/src/config"
	"asynclib/src/cryptolib"
	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"sync"
	"time"
)

var id int64
var iid int
var n int
var verbose bool
var members []int
var sleepTimerValue int
var mapMembers map[int]int
var changevote bool

type MBAInstance struct {
	curinstance int
	allids      []int
	permutation []int
	shuffledids []int
	InnerEpoch  utils.IntValue //epoch number
	curLeader   int64
	timer       *time.Timer
	sessionId   int
}

func (m *MBAInstance) CurLeaderGet() int64 {
	return m.curLeader
}

var mbaInput utils.IntIntMap

var curVal utils.IntIntIntMap

var prev Prev

//var proposalQueueMap utils.IntIntInt64PropertyMapQueueMap

var view utils.IntValue //view number
var viewchangeflag utils.IntBoolMap
var viewchangetransferflag utils.IntBoolMap

var forwarded utils.IntIntSetMap
var forwardedNewCert utils.IntIntSetMap
var txnumepoch utils.IntIntMap

var finalstatus utils.IntIntMap // status for each instance
var decidedMBAvalue utils.IntIntMap

var proposalCert quorum.ThresholdSig
var prev_cert utils.IntByteMap

var blamenodes utils.IntIntInt64SetMap
var blameCert quorum.ThresholdSig

var proposals utils.IntIntSetMap

var findTimerStart utils.IntIntInt64Map
var findTimerFinish utils.IntIntInt64Map
var findTimerNum utils.IntIntIntMap

var AuxMap AuxMap_BFT

var equivocating utils.IntBoolMap

func QueryStatus(instanceid int) bool {
	v, exist := finalstatus.Get(instanceid)
	return exist && v >= int(STATUS_DECIDED)
}

func InitParametersForEpoch(mbainstance *MBAInstance, e int, instanceids []int) {
	if mbainstance.InnerEpoch.Get() <= e {
		mbainstance.InnerEpoch.Set(e)
	} else {
		return
	}
	mbainstance.allids = instanceids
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
	case message.ABA_PROPOSE_MBA:
		HandlePropose_MBA(content)
	case message.ABA_BLAME_MBA:
		HandleBlame_MBA(content)
	case message.ABA_VC_MBA:
		HandleVC_MBA(content)
	case message.ABA_QUITVIEW_MBA:
		HandleQuitView_MBA(content)
	case message.ABA_NEW_MBA:
		HandleNew_MBA(content)
	case message.ABA_NEWCERT_MBA:
		HandleNewCert_MBA(content)
	default:
		log.Printf("not supported")
	}
}

func GenHashOfMessages(instanceid int, val []byte) []byte {
	return cryptolib.GenInstanceHash(utils.IntToBytes(instanceid), val)
}

// func StartMBA(mbainstance *MBAInstance, instanceid int, sessionid int, input int) {
func StartMBA(mbainstance *MBAInstance, instanceid int, sessionid int, input int, hashchain [][]byte, bftcert [][]byte) {
	ops := bftcert[0]

	mbainstance.curinstance = instanceid
	mbainstance.sessionId = sessionid
	mbaInput.Insert(instanceid, input)
	AuxMap.SetAux(mbainstance.curinstance, hashchain, bftcert)
	certLen := 0
	for _, certSlice := range bftcert {
		certLen += len(certSlice)
	}
	log.Printf("setAux for instance %v, len of bftcert %v", mbainstance.curinstance, certLen)

	v := view.Get()

	if instanceid == 0 {
		prev.Set(input, 0, 0)
	}

	txnum := txnumepoch.GetValue(v)
	if txnum == -1 {
		txnum = 0
	}

	/*var permutation []int
	if config.Consensus() == 39 {
		permutation = GetRandomPermutation(mbainstance, mbainstance.curinstance)
		mbainstance.curLeader = int64(permutation[0] % n)
	} else {
		mbainstance.curLeader = int64(members[v%n])
	}*/

	if config.Consensus() == 37 && mbainstance.curinstance > 0 {
		mbainstance.curLeader = int64(members[v%n])
		viewchangeflag.Insert(view.Get(), true)
		viewchange(mbainstance, ops)
	} else {
		mbainstance.curLeader = int64(members[v%n])
		p := fmt.Sprintf("[%v] Starting SyncHotStuff view %v with value %v, leader %v", mbainstance.curinstance, v, input, mbainstance.curLeader)
		logging.PrintLog(verbose, logging.NormalLog, p)
		log.Printf(p)
		go MonitorViewChange(mbainstance, ops)

		if id == mbainstance.curLeader {
			v := view.Get()
			log.Printf("I am the leader")
			//log.Printf("curinstance %v, prev %v, v %v", curinstance, prev.GetValue(curinstance), v)
			msg := message.ReplicaMessage{
				Mtype:      message.ABA_PROPOSE_MBA,
				Instance:   mbainstance.curinstance,
				Source:     id,
				Value:      input,
				Epoch:      v, //view
				Round:      txnum,
				TS:         mbainstance.curLeader,
				Flag:       true,
				AuxVal_BFT: hashchain,
				Cert_BFT:   bftcert,
			}

			h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
			h1 := GenHashOfMessages(msg.Epoch, h)
			sig := cryptolib.GenSig(msg.Source, h1)
			msg.Sig = sig

			msgbyte, err := msg.Serialize()
			if err != nil {
				log.Fatalf("failed to serialize propose message")
			}
			sender.MACBroadcast(msgbyte, message.ABA) // propose
		}
		go MonitorQuitView(mbainstance, ops, v)
		//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond) // timer t1
		EndOfRound_MBA(mbainstance)
	}
}

func MonitorViewChange(mbainstance *MBAInstance, data []byte) {
	//for {
	log.Printf("monitor view change")
	time.Sleep(time.Duration(4*sleepTimerValue) * time.Millisecond)
	for i := 1; ; {
		//if curview < view.Get() {
		//	return
		//}
		if viewchangeflag.GetStatus(view.Get()) {
			continue
		}
		time.Sleep(time.Duration(2*sleepTimerValue) * time.Millisecond)
		v := view.Get()
		if QueryStatus(mbainstance.curinstance) {
			return
		}
		txnum := txnumepoch.GetValue(v)
		if txnum == -1 {
			txnum = 0
		}
		log.Printf("txnum %v, i %v", txnum, i)
		if txnum < i || equivocating.GetStatus(v) {
			//if !viewchangeflag.GetStatus(v) {
			// viewchangeflag.Insert(v, true)
			// log.Printf("starting view change")
			v := view.Get()
			msg := message.ReplicaMessage{
				Mtype:    message.ABA_BLAME_MBA,
				Instance: mbainstance.curinstance,
				Source:   id,
				Epoch:    v, //view
				TS:       mbainstance.curLeader,
			}

			h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Epoch))
			sig := cryptolib.GenSig(msg.Source, h)
			msg.Sig = sig

			msgbyte, err := msg.Serialize()
			if err != nil {
				log.Fatalf("failed to serialize blame message")
			}
			sender.MACBroadcast(msgbyte, message.ABA) // blame
			break
			//}
		}
		i++
	}
	var v int
	for {
		v = view.Get()
		if blamenodes.GetLen(mbainstance.curinstance, v) >= quorum.QuorumSize() {
			break
		}
		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	}

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_QUITVIEW_MBA,
		Instance: mbainstance.curinstance,
		Source:   id,
		Epoch:    v, //view
		TS:       mbainstance.curLeader,
	}

	h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Epoch))
	sig := cryptolib.GenSig(msg.Source, h)
	msg.Sig = sig

	sigs, err := blameCert.Serialize(mbainstance.curinstance, v, v)
	if err != nil {
		log.Printf("failed to serialize quitview cert")
		return
	}
	msg.Payload = sigs

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize quitview message")
	}
	sender.MACBroadcast(msgbyte, message.ABA) // quitview

	//viewchange(mbainstance)
	//}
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
	curVal.Init()
	view.Init()
	mbaInput.Init()
	blamenodes.Init()
	blameCert.Init()
	proposalCert.Init()
	prev.Init()
	prev_cert.Init()
	txnumepoch.Init()
	forwarded.Init()
	forwardedNewCert.Init()
	viewchangeflag.Init()
	viewchangetransferflag.Init()
	proposals.Init()
	findTimerStart.Init()
	findTimerFinish.Init()
	findTimerNum.Init()
	AuxMap.Init()
	equivocating.Init()

	//log.Printf("starting BA!!!n %d quorum size %d", n, quorum.SQuorumSize())
	//initialize round numbers to 0 for all instances
	mapMembers = make(map[int]int)
	for i := 0; i < len(members); i++ {
		mapMembers[members[i]] = i
	}

	finalstatus.Init()
	decidedMBAvalue.Init()

	InitPer()
}

func InitPer() {
	coin.InitCoin(n, id, quorum.SQuorumSize(), members, verbose)
	coin.SetMode(false) // obtain entire hash instead of one coin by setting cointype/coinmode to false
}

type Prev struct {
	prevVal      int
	prevInstance int
	prevEpoch    int
	sync.RWMutex
}

func (p *Prev) Init() {
	p.Lock()
	defer p.Unlock()
	p.prevVal = 0
	p.prevInstance = 0
	p.prevEpoch = 0
}

func (p *Prev) Set(prevVal, prevInstance, prevEpoch int) {
	p.Lock()
	defer p.Unlock()
	p.prevVal = prevVal
	p.prevInstance = prevInstance
	p.prevEpoch = prevEpoch
}

func (p *Prev) GetPrevVal() int {
	p.RLock()
	defer p.RUnlock()
	return p.prevVal
}

func (p *Prev) SetPrevVal(val int) {
	p.Lock()
	defer p.Unlock()
	p.prevVal = val
}

func (p *Prev) GetPrevInstance() int {
	p.RLock()
	defer p.RUnlock()
	return p.prevInstance
}

func (p *Prev) SetPrevInstance(instance int) {
	p.Lock()
	defer p.Unlock()
	p.prevInstance = instance
}

func (p *Prev) GetPrevEpoch() int {
	p.RLock()
	defer p.RUnlock()
	return p.prevEpoch
}

func (p *Prev) SetPrevEpoch(epoch int) {
	p.Lock()
	defer p.Unlock()
	p.prevEpoch = epoch
}

type Aux struct {
	AuxVal_BFT [][]byte
	Cert_BFT   [][]byte
}

func (a *Aux) Init() {
	a.AuxVal_BFT = nil
	a.Cert_BFT = nil
}

func (a *Aux) SetAux(auxval [][]byte, cert [][]byte) {
	a.AuxVal_BFT = auxval
	a.Cert_BFT = cert
}

func (a *Aux) GetAux() ([][]byte, [][]byte) {
	return a.AuxVal_BFT, a.Cert_BFT
}

type AuxMap_BFT struct {
	sync.RWMutex
	AuxMap map[int]Aux
}

func (a *AuxMap_BFT) Init() {
	a.Lock()
	defer a.Unlock()
	a.AuxMap = make(map[int]Aux)
}

func (a *AuxMap_BFT) SetAux(instance int, auxval [][]byte, cert [][]byte) {
	a.Lock()
	defer a.Unlock()

	aux, exists := a.AuxMap[instance]
	if !exists {
		aux = Aux{}
	}
	aux.SetAux(auxval, cert)

	// must rewrite back to map
	a.AuxMap[instance] = aux
}

func (a *AuxMap_BFT) GetAux(instance int) ([][]byte, [][]byte) {
	a.RLock()
	defer a.RUnlock()

	aux, exists := a.AuxMap[instance]
	if !exists {
		return nil, nil
	}
	return aux.GetAux()
}
