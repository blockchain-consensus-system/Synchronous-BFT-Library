package addnr

/*
import (

	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"time"

	//"sync"
	"asynclib/src/aba/coin"
	"asynclib/src/communication/sender"
	"asynclib/src/cryptolib"
	"math/rand"

)

type ABAStatus int

const (

	STATUS_READY     ABAStatus = 0
	STATUS_AUX       ABAStatus = 1
	STATUS_DECIDED   ABAStatus = 2
	STATUS_TERMINATE ABAStatus = 3

)

var round utils.IntIntMap          //round number
var instancestatus utils.IntIntMap // status for each instance
var finalstatus utils.IntIntMap    // status for each instance
var decidedround utils.IntIntMap
var decidedvalue utils.IntIntMap
var decidedMBAvalue utils.IntIntMap
var bvalMap utils.IntIntDoubleSetMap
var auxvals utils.IntIntSetMap
var auxnodes utils.IntIntInt64SetMap

// add the message type for the first step of ADDNR
var initMap utils.IntIntDoubleSetMap

// var prepare1Map utils.IntIntDoubleSetMap
var prepare2Map utils.IntIntInt64SetMap

	func HandleInit(m message.ReplicaMessage) {
		if m.Round != 0 {
			return
		}
		p := fmt.Sprintf("[%v] Handling init message, vote %v from %v", m.Instance, m.Value, m.Source)
		logging.PrintLog(verbose, logging.NormalLog, p)

		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply signature from %v not verified", m.Source)
			return
		}
		quorum.Add(m.Source, utils.BytesToString(h2), m.Sig, quorum.PP)

		initMap.Insert(m.Instance, 0, m.Value, m.Source)
	}

	func PreRound() {
		//log.Printf("init 0 %v", initMap.GetCount(curinstance, 0, 0))
		//log.Printf("init 1 %v", initMap.GetCount(curinstance, 0, 1))
		//r, _ := round.Get(curinstance)
		if initMap.GetCount(curinstance, 0, 0) < quorum.QuorumSize() && initMap.GetCount(curinstance, 0, 1) < quorum.QuorumSize() {
			//log.Printf("not enough init messages")
			time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, PreRound)
		}
		initval := 2
		for i := 0; i < 2; i++ {
			//log.Printf("count %v", initMap.GetCount(curinstance, 0, i))
			if initMap.GetCount(curinstance, 0, i) >= quorum.QuorumSize() {
				initval = i
				//log.Printf("initval %v", initval)
				break
			}
		}

		if initval != 2 {
			inputVal = initval
			//log.Printf("inputval %v", inputVal)
		} else {
			log.Printf("error in preround")
		}
	}

// add the message type for the prepare step of ADDNR

	func HandlePrepare1(m message.ReplicaMessage) {
		r, _ := round.Get(curinstance)
		p := fmt.Sprintf("[%v] Handling prepare1 message, round %v, vote %v from %v, curR %v", m.Instance, m.Round, m.Value, m.Source, r)
		logging.PrintLog(verbose, logging.NormalLog, p)

		if m.Round != r {
			return
		}

		//prepare1Map.Insert(m.Instance, m.Round, m.Value, m.Source)

		rm, _ := m.Serialize()

		msg := message.ReplicaMessage{
			Mtype:    message.ABA_PREPARE2,
			Instance: curinstance,
			Source:   id,
			Round:    r,
			Value:    m.Value,
			Payload:  rm,
		}

		h := GenHashOfMessages(curinstance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h)
		sig := cryptolib.GenSig(id, h2)
		msg.Sig = sig

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize prepare2 message message")
		}
		sender.SendToNode(msgbyte, m.Source, message.ABA)
	}

	func Prepare1() {
		r, _ := round.Get(curinstance)
		msg := message.ReplicaMessage{
			Mtype:    message.ABA_PREPARE1,
			Instance: curinstance,
			Source:   id,
			Value:    inputVal,
			Round:    r,
		}

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize prepare1 message")
		}

		sender.MACBroadcast(msgbyte, message.ABA)

		time.AfterFunc(time.Duration(2*sleepTimerValue)*time.Millisecond, Prepare2)
	}

	func HandlePrepare2(m message.ReplicaMessage) {
		r, _ := round.Get(curinstance)
		p := fmt.Sprintf("[%v] Handling prepare2 message, round %v, vote %v from %v, curR %v", m.Instance, m.Round, m.Value, m.Source, r)
		logging.PrintLog(verbose, logging.NormalLog, p)

		if m.Round != r || m.Value != inputVal {
			return
		}

		if len(m.Sig) > 0 && len(m.Payload) > 0 {
			h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
			h2 := GenHashOfMessages(m.Round, h1)
			if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
				log.Printf("PC Reply signature from %v not verified", m.Source)
				return
			}
			prepare2Map.Insert(m.Instance, m.Round, m.Source)
		}
	}

	func Prepare2() {
		r, _ := round.Get(curinstance)

		if prepare2Map.GetLen(curinstance, r) < quorum.QuorumSize() {
			time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, Prepare2)
			return
		}

		ProposeAndElect()
	}

	func ProposeAndElect() {
		r, _ := round.Get(curinstance)

		h := GenHashOfMessages(curinstance, utils.IntToBytes(inputVal))
		h2 := GenHashOfMessages(r, h)
		curCer = quorum.FetchCer(utils.BytesToString(h2))

		msg := message.ReplicaMessage{
			Mtype:    message.ABA_BVAL,
			Instance: curinstance,
			Source:   id,
			Value:    inputVal,
			Round:    r,
			Maj:      localk.Get(), //local k
			Payload:  curCer,
			//Epoch:    k,            // k in the paper
		}

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize BA message")
		}
		sender.MACBroadcast(msgbyte, message.ABA)
		//send to all nodes including the potential leader to achieve additive security
		//sender.SendToNode(msgbyte, curLeader, message.ABA)

		//elect after propose to achieve additive security
		permutation = GetRandomPermutation(epoch.Get())
		k := permutation[0] % n
		log.Printf("selected k %v", k)
		curLeader = utils.IntToInt64(k)
		if curLeader == id {
			//log.Printf("cur leader")
			Leader = true
			curVal = -1
		}

		if Leader {
			//log.Printf("I am the leader")
			//log.Printf("I am %v", id)
			Leader = false
			time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, SecondStage)
		} else {
			//log.Printf("I am not the leader")
			//log.Printf("The leader is %v", curLeader)
			//log.Printf("I am %v", id)
			Leader = false
			time.AfterFunc(time.Duration(3*sleepTimerValue)*time.Millisecond, EndOfRound)
		}
	}

	func HandleBVAL(m message.ReplicaMessage) {
		p := fmt.Sprintf("[%v] Handling bval message, round %v, vote %v, maj %v from %v", m.Instance, m.Round, m.Value, m.Maj, m.Source)
		logging.PrintLog(verbose, logging.NormalLog, p)
		//log.Printf("[%v] Handling bval message, round %v, vote %v, maj %v from %v", m.Instance, m.Round, m.Value,m.Maj, m.Source)
		r, _ := round.Get(curinstance)
		if m.Round != r {
			return
		}

		if len(m.Payload) > 0 && m.Maj > localk.Get() {
			h, sigs, ids := message.DeserializeSignatures(m.Payload)
			if len(sigs) != len(ids) {
				return
			}
			for i := 0; i < len(sigs); i++ {
				if !cryptolib.VerifySig(ids[i], h, sigs[i]) {
					log.Printf("[%v] PC signature from %v not verified", curinstance, ids[i])
					return
				}
			}
			/*
				_, sigs, ids := message.DeserializeSignatures(m.Payload)
				h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
				h2 := GenHashOfMessages(m.Maj, h1)
				for i := 0; i < len(sigs); i++ {
					if !cryptolib.VerifySig(ids[i], h2, sigs[i]) {
						log.Printf("PC Reply signature from %v not verified", m.Source)
						return
					}
				}

			localk.Set(m.Maj)
			curCer = m.Payload
			curVal = m.Value
		}
	}

	func SecondStage() {
		//log.Printf("Leader ready to enter round 2")
		r, _ := round.Get(curinstance)
		stat, _ := instancestatus.Get(curinstance)
		if stat >= int(STATUS_AUX) {
			return
		}

		kl, _ := utils.Int64ToInt(curLeader)
		msg := message.ReplicaMessage{
			Mtype:    message.ABA_AUX,
			Instance: curinstance,
			Source:   id,
			Round:    r,
			Maj:      localk.Get(), //local k
			Epoch:    kl,           //k
			Payload:  curCer,
			Value:    2,
		}
		if curVal == -1 && localk.Get() == 0 {
			msg.Value = inputVal
		} else {
			msg.Value = curVal
		}
		//log.Printf("value %v", msg.Value)

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize aux message message")
		}
		sender.MACBroadcast(msgbyte, message.ABA)
		timer = time.AfterFunc(time.Duration(2*sleepTimerValue)*time.Millisecond, EndOfRound)
	}

	func HandleAUX(m message.ReplicaMessage) {
		r, _ := round.Get(curinstance)
		//log.Printf("round %d, handling aux message from %d", r, m.Source)
		p := fmt.Sprintf("[%v] Handling aux message, round %v, vote %v from %v, curR %v", m.Instance, m.Round, m.Value, m.Source, r)
		logging.PrintLog(verbose, logging.NormalLog, p)
		//log.Printf("handling round 2 message from leader")

		if m.Round != r {
			return
		}

		h, sigs, ids := message.DeserializeSignatures(m.Payload)
		if len(sigs) != len(ids) {
			return
		}
		for i := 0; i < len(sigs); i++ {
			if !cryptolib.VerifySig(ids[i], h, sigs[i]) {
				log.Printf("[%v] PC signature from %v not verified", curinstance, ids[i])
				return
			}
		}

		rm, _ := m.Serialize()
		if m.Value == 2 || m.Value < 0 {
			if timer != nil {
				timer.Stop()
			}
			time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, EndOfRound)
			return
		}
		msg := message.ReplicaMessage{
			Mtype:    message.ABA_CONF,
			Instance: curinstance,
			Source:   id,
			Round:    r,
			Value:    m.Value,
			Payload:  rm,
		}

		h1 := GenHashOfMessages(curinstance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h1)
		sig := cryptolib.GenSig(id, h2)
		msg.Sig = sig

		msgbyte, err := msg.Serialize()
		if err != nil {
			log.Fatalf("failed to serialize conf message message")
		}
		sender.MACBroadcast(msgbyte, message.ABA)
	}

	func HandleConf(m message.ReplicaMessage) {
		//log.Printf("recevied commit message")
		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("Commit message from %v not verified", m.Source)
			return
		}
		quorum.Add(m.Source, utils.BytesToString(h2), m.Sig, quorum.CM)

		bvalMap.Insert(m.Instance, m.Round, m.Value, m.Source)
	}

	func EndOfRound() {
		r, _ := round.Get(curinstance)
		//stat, _ := finalstatus.Get(curinstance)
		//log.Printf("end of round")
		if bvalMap.GetCount(curinstance, r, 0)+bvalMap.GetCount(curinstance, r, 1) < quorum.QuorumSize() {
			timer.Stop()
			timer = time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, EndOfRound)
			return
		}
		//log.Printf("ready to end the round")

		defaultval := 2
		for i := 0; i < 2; i++ {
			//log.Printf("count %v", bvalMap.GetCount(curinstance, r, i))
			if bvalMap.GetCount(curinstance, r, i) >= quorum.QuorumSize() {
				defaultval = i
				break
			}
		}
		if defaultval != 2 {
			h := GenHashOfMessages(curinstance, utils.IntToBytes(defaultval))
			h2 := GenHashOfMessages(r, h)
			sigs := quorum.FetchCer2(utils.BytesToString(h2))

			msg := message.ReplicaMessage{ //notification
				Mtype:    message.ABA_FINAL,
				Instance: curinstance,
				Source:   id,
				Round:    r,
				Value:    defaultval,
				Payload:  sigs,
			}
			msgbyte, err := msg.Serialize()
			if err != nil {
				log.Fatalf("failed to serialize conf message message")
			}
			sender.MACBroadcast(msgbyte, message.ABA)
		}
		if timer != nil {
			timer.Stop()
		}
		timer = time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, NextIteration)
	}

	func HandleFinal(m message.ReplicaMessage) {
		//log.Printf("ready to terminate")

		if m.Value != 2 {
			h, sigs, ids := message.DeserializeSignatures(m.Payload)
			if len(sigs) != len(ids) {
				return
			}
			for i := 0; i < len(sigs); i++ {
				if !cryptolib.VerifySig(ids[i], h, sigs[i]) {
					log.Printf("[%v] PC signature from %v not verified", curinstance, ids[i])
					return
				}
			}
		}

		auxnodes.Insert(m.Instance, m.Round, m.Source)
		auxvals.InsertValue(m.Instance, m.Round, m.Value)
	}

	func NextIteration() {
		r, _ := round.Get(curinstance)
		stat, _ := finalstatus.Get(curinstance)
		var estr int

		if auxnodes.GetLen(curinstance, r) >= quorum.QuorumSize() {
			//log.Printf("terminate")
			if stat == int(STATUS_DECIDED) {
				_, e := decidedvalue.Get(curinstance)
				if e {
					finalstatus.Insert(curinstance, int(STATUS_TERMINATE))
					//log.Printf("[%v] ******************************** terminate in round %v", curinstance, r)
					p := fmt.Sprintf("[%v] terminate in round %v", curinstance, r)
					logging.PrintLog(verbose, logging.NormalLog, p)
					return
				}
			}
			if stat == int(STATUS_TERMINATE) {
				//clock.Unlock()
				return
			}

			if stat < int(STATUS_DECIDED) {
				l, tv := auxvals.GetLenAndVal(curinstance, r)
				p := fmt.Sprintf("[%v] l %v tv %v", curinstance, l, tv)
				logging.PrintLog(verbose, logging.NormalLog, p)
				if l == 1 {
					estr = tv

					finalstatus.Insert(curinstance, int(STATUS_DECIDED))
					decidedround.Insert(curinstance, r)
					decidedvalue.Insert(curinstance, estr)
					log.Printf("[%v] decide %v in round %v****************************************\n%v\n", curinstance, estr, r, finalstatus.GetAll())
					//logging.PrintLog(verbose, logging.NormalLog, p)

				} else {
					estr = 0
				}
			} else {
				v, _ := decidedvalue.Get(curinstance)
				estr = v
			}
			round.Set(curinstance, r+1)
			quorum.ClearCer()
			StartBA(curinstance, r+1, sessionId, estr)
			instancestatus.Insert(curinstance, int(STATUS_READY))
		} else {
			log.Printf("bad timer in end of round")
			log.Printf("num of notify messages %v", auxnodes.GetLen(curinstance, r))
			decidedMBAvalue.Insert(curinstance, 0)
			//time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, NextIteration)
		}
	}

	func GetRandomPermutation(e int) []int {
		p := fmt.Sprintf("BA [%v] start to get permutation", e)
		logging.PrintLog(verbose, logging.NormalLog, p)

		coinval := make(chan int)
		go GetCoin(e, 0, sessionId, coinval)
		c := <-coinval
		shuffledids = allids
		rand.Seed(utils.IntToInt64(c))
		rand.Shuffle(len(shuffledids), func(i, j int) { shuffledids[i], shuffledids[j] = shuffledids[j], shuffledids[i] })

		return shuffledids
	}

	func GetCoin(instanceid int, roundnum int, sessionid int, r chan int) {
		for {
			coin.ClearCoin(instanceid)
			coin.GenCoin(id, instanceid, roundnum, sessionid)
			for i := 0; i < 8; i++ { // try 8 times to get a valid coin, regenerate coin if 8 tries failed
				v := coin.QueryCoin(instanceid, roundnum)
				//log.Printf("@@@ Coin: %v @@@", v)
				if v != -1 { // could not be "if v >= 0" because int hash value could be negative
					r <- v
					return
				}
				//log.Printf("invalid coin -1")
				time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
			}
		}
	}

	func GetDecidedValue(epoch int) int {
		value, exist := decidedMBAvalue.Get(epoch)
		if !exist {
			return -1
		}
		if value == 0 {
			decidedMBAvalue.Delete(epoch)
		}
		return value
	}
*/
