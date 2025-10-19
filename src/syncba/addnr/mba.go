package addnr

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

// var decidedvalue utils.IntIntMap
var decidedMBAvalue utils.IntIntMap

// var bvalMap utils.IntIntDoubleSetMap
var auxvals utils.IntIntSetMap
var auxnodes utils.IntIntInt64SetMap

// add the message type for the first step of ADDNR
//var initMap utils.IntIntDoubleSetMap

// var prepare1Map utils.IntIntDoubleSetMap
var prepare2Map utils.IntIntInt64SetMap

var initMap_MBA utils.IntIntSeveralSetMap
var bvalMap_MBA utils.IntIntSeveralSetMap

var initCert quorum.ThresholdSig
var confCert quorum.ThresholdSig

func HandleInit_MBA(m message.ReplicaMessage) {
	if m.Round != 0 {
		return
	}
	p := fmt.Sprintf("[%v] Handling init message, vote %v from %v", m.Instance, m.Value, m.Source)
	logging.PrintLog(verbose, logging.NormalLog, p)

	if len(m.Sig) > 0 {
		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply init signature from %v not verified", m.Source)
			return
		}
		initCert.Add(m.Instance, m.Round, m.Value, m.Source, m.Sig)

		initMap_MBA.Insert(m.Instance, m.Round, m.Value, m.Source)
	} else {
		log.Printf("empty sig in init message")
	}
}

func PreRound_MBA() {
	//log.Printf("init 0 %v", initMap.GetCount(curinstance, 0, 0))
	//log.Printf("init 1 %v", initMap.GetCount(curinstance, 0, 1))
	initval := -1
	total_init_MBA := 0
	tmplist := initMap_MBA.FindValues(curinstance, 0)
	for _, i := range tmplist {
		total_init_MBA += initMap_MBA.GetCount(curinstance, 0, i)
		if initMap_MBA.GetCount(curinstance, 0, i) >= quorum.QuorumSize() {
			//log.Printf("initMap_MBA %v", initMap_MBA)
			initval = i
			//log.Printf("initval %v", initval)
		}
	}
	//log.Printf("total_init_MBA %v, %v", total_init_MBA, curinstance)
	if initval == -1 {
		if total_init_MBA < quorum.QuorumSize() {
			//log.Printf("not enough init messages")
			//if timer != nil {
			//	timer.Stop()
			//}
			//timer = time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, PreRound_MBA)
			log.Printf("[%v] bad timer in PreRound_MBA", curinstance)
			// zxf: how to deal with initval?
			//return
		} else {
			initval = 0
		}
	} else {
		inputVal = initval
		//log.Printf("inputval %v", inputVal)
	}

	Status_MBA()
}

func Status_MBA() {
	r, _ := round.Get(curinstance)

	//h := GenHashOfMessages(curinstance, utils.IntToBytes(inputVal))
	//h2 := GenHashOfMessages(0, h)

	var err error
	curCer, err = initCert.Serialize(curinstance, 0, inputVal)
	if err != nil {
		log.Printf("failed to serialize init cert")
		return
	}
	//curCer = quorum.FetchCer(utils.BytesToString(h2))

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_BVAL_MBA,
		Instance: curinstance,
		Source:   id,
		Value:    inputVal,
		Round:    r,
		Maj:      localk.Get(), //local k
		Payload:  curCer,
		Epoch:    epoch.Get(), //k in the paper
	}

	h := GenHashOfMessages(curinstance, utils.IntToBytes(inputVal))
	h2 := GenHashOfMessages(r, h)
	sig := cryptolib.GenSig(id, h2)
	msg.Sig = sig

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize BA message")
	}

	sender.MACBroadcast(msgbyte, message.ABA) // status message

	//send to all nodes including the potential leader to achieve additive security
	//sender.SendToNode(msgbyte, curLeader, message.ABA)

	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	Prepare1_MBA()
}

func HandleBVAL_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling bval message, round %v, vote %v, maj %v from %v", m.Instance, m.Round, m.Value, m.Maj, m.Source)
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Handling bval message, round %v, vote %v, maj %v from %v", m.Instance, m.Round, m.Value,m.Maj, m.Source)

	/* be recorded also when m.Round is not equal to r for robustness
	r, _ := round.Get(curinstance)
	if m.Round != r {
		return
	}
	*/
	if len(m.Payload) > 0 && len(m.Sig) > 0 {
		if m.Maj > localk.Get() {
			h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
			h2 := GenHashOfMessages(m.Round, h1)
			if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
				log.Printf("PC Reply bval signature from %v not verified", m.Source)
				return
			}

			sigs, err := quorum.Deserialize(m.Payload)
			if err != nil {
				log.Printf("failed to deserialize initial certificate of bval message from %v in round %v", m.Source, m.Round)
				return
			}

			var i int
			for sourceid, tsig := range sigs {
				//p2 := fmt.Sprintf("init cert verified for %v, %v, %v, %v", m.Instance, m.Round, m.Value, sourceid)
				//logging.PrintLog(verbose, logging.NormalLog, p2)
				if !cryptolib.VerifySig(sourceid, h2, tsig) {
					log.Printf("[%v] PC bval threshold signature from %v not verified", curinstance, sourceid)
					return
				}
				i++
			}
			if i < quorum.QuorumSize() {
				log.Printf("[%v] not enough signatures in initial certificate of bval message from %v in round %v, only %v", curinstance, m.Source, m.Round, i)
				return
			}

			localk.Set(m.Maj)
			curCer = m.Payload
			curVal = m.Value
		}
	} else {
		log.Printf("empty sig or payload in bval message")
	}
}

func Prepare1_MBA() {
	r, _ := round.Get(curinstance)
	msg := message.ReplicaMessage{
		Mtype:    message.ABA_PREPARE1_MBA,
		Instance: curinstance,
		Source:   id,
		Value:    inputVal,
		Round:    r,
		Epoch:    epoch.Get(), //k in the paper
	}

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize prepare1 message")
	}

	sender.MACBroadcast(msgbyte, message.ABA)

	time.Sleep(time.Duration(2*sleepTimerValue) * time.Millisecond)
	Prepare2_MBA()
}

func HandlePrepare1_MBA(m message.ReplicaMessage) {
	r, _ := round.Get(curinstance)
	p := fmt.Sprintf("[%v] Handling prepare1 message, round %v, vote %v from %v, curR %v", m.Instance, m.Round, m.Value, m.Source, r)
	logging.PrintLog(verbose, logging.NormalLog, p)

	//if m.Round != r {
	//	return
	//}

	//prepare1Map.Insert(m.Instance, m.Round, m.Value, m.Source)

	rm, _ := m.Serialize()

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_PREPARE2_MBA,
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

func HandlePrepare2_MBA(m message.ReplicaMessage) {
	r, _ := round.Get(curinstance)
	p := fmt.Sprintf("[%v] Handling prepare2 message, round %v, vote %v from %v, curR %v", m.Instance, m.Round, m.Value, m.Source, r)
	logging.PrintLog(verbose, logging.NormalLog, p)

	//if m.Round != r {
	//	return
	//}
	//if m.Value != inputVal {
	//	return
	//}

	if len(m.Sig) > 0 && len(m.Payload) > 0 {
		payload := message.DeserializeReplicaMessage(m.Payload)
		if payload.Value != m.Value {
			log.Printf("inconsistent value in prepare2 message")
			return
		}
		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply prepare2 signature from %v not verified", m.Source)
			return
		}
		prepare2Map.Insert(m.Instance, m.Round, m.Source)
	} else {
		log.Printf("empty sig or payload in prepare2 message")
	}
}

func Prepare2_MBA() {
	r, _ := round.Get(curinstance)

	if prepare2Map.GetLen(curinstance, r) < quorum.QuorumSize() {
		//if timer != nil {
		//	timer.Stop()
		//}
		//timer = time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, Prepare2_MBA)
		//return
		log.Printf("[%v] bad timer in Prepare2_MBA", curinstance)
	}

	Elect_MBA()
}

func Elect_MBA() {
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
		time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
		SecondStage_MBA()
	} else {
		//log.Printf("I am not the leader")
		//log.Printf("The leader is %v", curLeader)
		//log.Printf("I am %v", id)
		Leader = false
		time.Sleep(time.Duration(3*sleepTimerValue) * time.Millisecond)
		EndOfRound_MBA()
	}
}

func SecondStage_MBA() {
	//log.Printf("Leader ready to enter round 2")
	r, _ := round.Get(curinstance)
	stat, _ := instancestatus.Get(curinstance)
	if stat >= int(STATUS_AUX) {
		return
	}

	//kl, _ := utils.Int64ToInt(curLeader)
	msg := message.ReplicaMessage{
		Mtype:    message.ABA_AUX_MBA,
		Instance: curinstance,
		Source:   id,
		Round:    r,
		Maj:      localk.Get(), //local k
		Epoch:    epoch.Get(),  //k
		Payload:  curCer,
		Value:    -1,
	}
	if curVal == -1 && localk.Get() == 0 {
		msg.Value = inputVal
	} else {
		msg.Value = curVal
	}
	//log.Printf("value %v", msg.Value)

	h := GenHashOfMessages(curinstance, utils.IntToBytes(msg.Value))
	h2 := GenHashOfMessages(r, h)
	sig := cryptolib.GenSig(id, h2)
	msg.Sig = sig

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize aux message message")
	}

	sender.MACBroadcast(msgbyte, message.ABA) // propose message
	time.Sleep(time.Duration(2*sleepTimerValue) * time.Millisecond)
	EndOfRound_MBA()
}

func HandleAUX_MBA(m message.ReplicaMessage) {
	r, _ := round.Get(curinstance)
	//log.Printf("round %d, handling aux message from %d", r, m.Source)
	p := fmt.Sprintf("[%v] Handling aux message, round %v, vote %v from %v, curR %v", m.Instance, m.Round, m.Value, m.Source, r)
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("handling round 2 message from leader")

	//if m.Round != r {
	//	return
	//}

	if len(m.Sig) > 0 && len(m.Payload) > 0 {
		//h, sigs, ids := message.DeserializeSignatures(m.Payload)

		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply prepare2 signature from %v not verified", m.Source)
			return
		}

		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize initial certificate of bval message from %v in round %v", m.Source, m.Round)
			return
		}

		var i int
		h3 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h4 := GenHashOfMessages(0, h3)
		for sourceid, tsig := range sigs {
			//p2 := fmt.Sprintf("aux cert verified for %v, %v, %v, %v", m.Instance, 0, m.Value, sourceid)
			//logging.PrintLog(verbose, logging.NormalLog, p2)
			if !cryptolib.VerifySig(sourceid, h4, tsig) {
				log.Printf("[%v] PC aux threshold signature from %v not verified", curinstance, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in initial certificate of aux message from %v in round %v, only %v", curinstance, m.Source, m.Round, i)
			return
		}

		rm, _ := m.Serialize()
		if m.Value != -1 {
			msg := message.ReplicaMessage{
				Mtype:    message.ABA_CONF_MBA,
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
			sender.MACBroadcast(msgbyte, message.ABA) // commit message
		}
	} else {
		log.Printf("empty sig or payload in aux message")
	}
}

func HandleConf_MBA(m message.ReplicaMessage) {
	//log.Printf("recevied commit message")
	if len(m.Sig) > 0 && len(m.Payload) > 0 {
		payload := message.DeserializeReplicaMessage(m.Payload)
		if payload.Value != m.Value {
			log.Printf("inconsistent value in commit message")
			return
		}

		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("Commit message from %v not verified", m.Source)
			return
		}

		if len(payload.Payload) > 0 {
			sigs, err := quorum.Deserialize(payload.Payload)
			if err != nil {
				log.Printf("failed to deserialize initial certificate of conf message from %v in round %v", m.Source, m.Round)
				return
			}

			var i int
			h3 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
			h4 := GenHashOfMessages(0, h3)
			for sourceid, tsig := range sigs {
				//p2 := fmt.Sprintf("conf cert verified for %v, %v, %v, %v", m.Instance, 0, m.Value, sourceid)
				//logging.PrintLog(verbose, logging.NormalLog, p2)
				if !cryptolib.VerifySig(sourceid, h4, tsig) {
					log.Printf("[%v] PC conf threshold signature from %v not verified", curinstance, sourceid)
					return
				}
				i++
			}
			if i < quorum.QuorumSize() {
				log.Printf("[%v] not enough signatures in initial certificate of conf message from %v in round %v, only %v", curinstance, m.Source, m.Round, i)
				return
			}

			confCert.Add(m.Instance, m.Round, m.Value, m.Source, m.Sig)

			bvalMap_MBA.Insert(m.Instance, m.Round, m.Value, m.Source)
		} else {
			log.Printf("empty cert in commit message")
		}
	} else {
		log.Printf("empty sig or payload in commit message")
	}
}

func EndOfRound_MBA() {
	r, _ := round.Get(curinstance)
	//stat, _ := finalstatus.Get(curinstance)
	//log.Printf("end of round")
	defaultval := -1
	total_bval_MBA := 0
	tmplist := bvalMap_MBA.FindValues(curinstance, r)
	for _, i := range tmplist {
		total_bval_MBA += bvalMap_MBA.GetCount(curinstance, r, i)
		//log.Printf("count %v", bvalMap_MBA.GetCount(curinstance, r, i))
		if bvalMap_MBA.GetCount(curinstance, r, i) >= quorum.QuorumSize() {
			//log.Printf("bvalMap_MBA %v", bvalMap_MBA)
			defaultval = i
			//log.Printf("defaultval %v", defaultval)
		}
	}
	if defaultval == -1 {
		if total_bval_MBA < quorum.QuorumSize() {
			//if timer != nil {
			//	timer.Stop()
			//}
			//timer = time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, EndOfRound_MBA)
			log.Printf("[%v] malicious leader or bad timer in EndOfRound_MBA", curinstance)
			//return
		}
		//log.Printf("ready to end the round")
	}

	h := GenHashOfMessages(curinstance, utils.IntToBytes(defaultval))
	h2 := GenHashOfMessages(r, h)
	sigs, err := confCert.Serialize(curinstance, r, defaultval)
	if err != nil {
		log.Printf("failed to serialize conf cert")
		return
	}

	msg := message.ReplicaMessage{ //notification
		Mtype:    message.ABA_FINAL_MBA,
		Instance: curinstance,
		Source:   id,
		Round:    r,
		Value:    defaultval,
		Payload:  sigs,
	}

	sig := cryptolib.GenSig(id, h2)
	msg.Sig = sig

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize final message message")
	}
	sender.MACBroadcast(msgbyte, message.ABA) // notify message

	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	NextIteration_MBA()
}

func HandleFinal_MBA(m message.ReplicaMessage) {
	//log.Printf("ready to terminate")
	if m.Value != -1 {
		if len(m.Sig) > 0 && len(m.Payload) > 0 {
			h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
			h2 := GenHashOfMessages(m.Round, h1)
			if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
				log.Printf("PC Reply final signature from %v not verified", m.Source)
				return
			}

			sigs, err := quorum.Deserialize(m.Payload)
			if err != nil {
				log.Printf("failed to deserialize bval certificate of aux message from %v in round %v", m.Source, m.Round)
				return
			}

			var i int
			for sourceid, tsig := range sigs {
				//p2 := fmt.Sprintf("final cert verified for %v, %v, %v, %v", m.Instance, m.Round, m.Value, sourceid)
				//logging.PrintLog(verbose, logging.NormalLog, p2)
				if !cryptolib.VerifySig(sourceid, h2, tsig) {
					log.Printf("[%v] PC final threshold signature from %v not verified", curinstance, sourceid)
					//log.Printf("final cert verified fail for %v, %v, %v, %v", m.Instance, m.Round, m.Value, sourceid)
					return
				}
				i++
			}
			if i < quorum.QuorumSize() {
				log.Printf("[%v] not enough signatures in bval certificate of aux message from %v in round %v, only %v", curinstance, m.Source, m.Round, i)
				return
			}

			auxnodes.Insert(m.Instance, m.Round, m.Source)
			auxvals.InsertValue(m.Instance, m.Round, m.Value)
		} else {
			log.Printf("empty sig or payload in final message")
			return
		}
	} else {
		log.Printf("bot value in final message")
	}
}

func NextIteration_MBA() {
	r, _ := round.Get(curinstance)
	stat, _ := finalstatus.Get(curinstance)
	var estr int

	if auxnodes.GetLen(curinstance, r) >= quorum.QuorumSize() {
		//log.Printf("terminate")
		if stat == int(STATUS_DECIDED) {
			_, e := decidedMBAvalue.Get(curinstance)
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
				p := fmt.Sprintf("[%v] decide %v in round %v****************************************", curinstance, estr, r)
				logging.PrintLog(verbose, logging.NormalLog, p)
				log.Printf(p)
				//logging.PrintLog(verbose, logging.NormalLog, p)
				decidedMBAvalue.Insert(curinstance, estr)
			} else {
				estr = 0
			}
		} else {
			v, _ := decidedMBAvalue.Get(curinstance)
			estr = v
		}
		round.Set(curinstance, r+1)
		StartMBA(curinstance, r+1, sessionId, estr)
		instancestatus.Insert(curinstance, int(STATUS_READY))
	} else {
		log.Printf("[%v] bad timer in next iteration", curinstance)
		log.Printf("num of notify messages %v", auxnodes.GetLen(curinstance, r))
		decidedMBAvalue.Insert(curinstance, 0)
		round.Set(curinstance, r+1)
		//quorum.ClearCer()

		Status_MBA()

		instancestatus.Insert(curinstance, int(STATUS_READY))
		//time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, NextIteration_MBA)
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
