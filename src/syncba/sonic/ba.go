package sonic

import (
	"asynclib/src/aba/coin"
	"asynclib/src/config"
	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"math/rand"
	"time"

	//"sync"
	"asynclib/src/communication/sender"
	"asynclib/src/cryptolib"
)

type ABAStatus int

const (
	STATUS_READY     ABAStatus = 0
	STATUS_AUX       ABAStatus = 1
	STATUS_DECIDED   ABAStatus = 2
	STATUS_TERMINATE ABAStatus = 3
)

func HandleBVAL(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling bval message, round %v, vote %v from %v, length of message %v", m.Instance, m.Round, m.Value, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Handling bval message, round %v, vote %v, maj %v from %v", m.Instance, m.Round, m.Value, m.Maj, m.Source)

	/* be recorded when m.Round is not equal to r for robustness
	r, _ := round.Get(curinstance)
	if m.Round != r {
		return
	}
	*/
	h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
	h2 := GenHashOfMessages(m.Round, h)
	if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
		log.Printf("PC Reply bval signature from %v not verified", m.Source)
		return
	}

	if m.Round == 0 && m.Value == 1 {
		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize initial certificate of bval message from %v in round %v", m.Source, m.Round)
			return
		}

		var i int
		h3 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.AuxVal))
		h4 := GenHashOfMessages(m.Round, h3)
		for sourceid, tsig := range sigs {
			//p2 := fmt.Sprintf("init cert verified for %v, %v, %v, %v", m.Instance, m.Round, m.AuxVal, sourceid)
			//logging.PrintLog(verbose, logging.NormalLog, p2)
			if !cryptolib.VerifySig(sourceid, h4, tsig) {
				log.Printf("[%v] PC init cert signature from %v not verified", m.Instance, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in initial certificate of bval message from %v in round %v, only %v", m.Instance, m.Source, m.Round, i)
			return
		}
	}

	bvalCert.Add(m.Instance, m.Round, m.Value, m.Source, m.Sig)
	//p1 := fmt.Sprintf("bval cert added for %v, %v, %v, %v", m.Instance, m.Round, m.Value, m.Source)
	//logging.PrintLog(verbose, logging.NormalLog, p1)

	bvalMap.Insert(m.Instance, m.Round, m.Value, m.Source)
}

func SecondStage(mbainstance *MBAInstance) {
	r, _ := round.Get(mbainstance.curinstance, mbainstance.outerRound)
	stat, _ := finalstatus.Get(mbainstance.curinstance)
	if stat >= int(STATUS_DECIDED) {
		//log.Printf("return due to final status STATUS_DECIDED or higher")
		return
	}
	majval := 0
	//log.Printf("bval 0 %v", bvalMap.GetCount(curinstance, r, 0))
	//log.Printf("bval 1 %v", bvalMap.GetCount(curinstance, r, 1))
	if bvalMap.GetCount(mbainstance.curinstance, r, 0)+bvalMap.GetCount(mbainstance.curinstance, r, 1) < quorum.QuorumSize() {
		//time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, SecondStage)
		log.Printf("[%v] bad timer in second stage", mbainstance.curinstance)
		return
	}

	for i := 0; i < 2; i++ {
		//log.Printf("count %v", bvalMap.GetCount(curinstance, r, i))
		if bvalMap.GetCount(mbainstance.curinstance, r, i) >= quorum.QuorumSize() {
			majval = i
			//log.Printf("defaultval %v", defaultval)
			break
		}
	}

	instancestatus.Insert(mbainstance.curinstance, int(STATUS_AUX))
	msg := message.ReplicaMessage{
		Mtype:    message.ABA_AUX,
		Instance: mbainstance.curinstance,
		Source:   id,
		Value:    majval,
		Round:    r,
	}

	if majval != -1 {
		sigs, err := bvalCert.Serialize(mbainstance.curinstance, r, majval)
		if err != nil {
			log.Printf("failed to serialize bval cert")
			return
		}
		msg.Payload = sigs
		//log.Printf("aux sig val %v, id %v", majval, id)
	} else {
		msg.Payload = nil
		//log.Printf("aux sig val bot, id %v", id)
		//log.Printf("bad timer")
	}

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize aux message message")
	}
	sender.MACBroadcast(msgbyte, message.ABA)                     // main-vote
	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond) // timer t2
	EndOfRound(mbainstance)
}

func HandleAUX(m message.ReplicaMessage) {
	//log.Printf("round %d, handling aux message from %d", r, m.Source)
	p := fmt.Sprintf("[%v] Handling aux message, round %v, vote %v from %v, length of message %v", m.Instance, m.Round, m.Value, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)

	/* be recorded when m.Round is not equal to r for robustness
	if m.Round != r {
		return
	}
	*/

	if m.Value != -1 {
		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h)
		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize bval certificate of aux message from %v in round %v", m.Source, m.Round)
			return
		}

		var i int
		for sourceid, tsig := range sigs {
			//p2 := fmt.Sprintf("bval cert verified for %v, %v, %v, %v", m.Instance, m.Round, m.Value, sourceid)
			//logging.PrintLog(verbose, logging.NormalLog, p2)
			if !cryptolib.VerifySig(sourceid, h2, tsig) {
				log.Printf("[%v] PC bval cert signature from %v not verified", m.Instance, sourceid)
				//log.Printf("bval cert verified fail for %v, %v, %v, %v", m.Instance, m.Round, m.Value, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in bval certificate of aux message from %v in round %v, only %v", m.Instance, m.Source, m.Round, i)
			return
		}
	}
	auxvals.InsertValue(m.Instance, m.Round, m.Value)
	auxnodes.Insert(m.Instance, m.Round, m.Source)
}

func EndOfRound(mbainstance *MBAInstance) {
	r, _ := round.Get(mbainstance.curinstance, mbainstance.outerRound)
	stat, _ := finalstatus.Get(mbainstance.curinstance)

	p := fmt.Sprintf("[%v] start get coin for round %v", mbainstance.curinstance, r)
	logging.PrintLog(verbose, logging.NormalLog, p)
	coinval := make(chan int)
	go GetCoin(mbainstance.curinstance, r, mbainstance.sessionId, coinval)
	c := <-coinval
	//log.Printf("original coin %v", c)
	c = (c%2 + 2) % 2 // make sure c is 0 or 1
	// NOTICE : get mod of a negative number will return a negative number, which is troublesome for binary coin
	//log.Printf("final coin %v", c)

	var estr int
	//log.Printf("auxnodes %v", auxnodes.GetLen(curinstance, r))
	if auxnodes.GetLen(mbainstance.curinstance, r) >= quorum.QuorumSize() {
		//set the first round coin to 1 to accelerate the expected steps under failure-free settings
		if r == 0 {
			c = 1
		}
		//log.Printf("coin %v", c)
		if stat == int(STATUS_DECIDED) {
			v, e := decidedvalue.Get(mbainstance.curinstance)
			if e && v == c {
				finalstatus.Insert(mbainstance.curinstance, int(STATUS_TERMINATE))
				//log.Printf("[%v] ******************************** terminate in round %v", curinstance, r)
				p := fmt.Sprintf("[%v] terminate in round %v", mbainstance.curinstance, r)
				logging.PrintLog(verbose, logging.NormalLog, p)
				return
			}
		}
		if stat == int(STATUS_TERMINATE) {
			//clock.Unlock()
			return
		}

		if stat < int(STATUS_DECIDED) {
			l, tv := auxvals.GetLenAndVal(mbainstance.curinstance, r)
			//log.Printf("instance %v, l %v tv %v, coin %v", curinstance, l, tv, c)
			p := fmt.Sprintf("[%v] l %v tv %v, coin %v", mbainstance.curinstance, l, tv, c)
			logging.PrintLog(verbose, logging.NormalLog, p)
			if l == 1 {
				estr = tv
				if estr == c {
					finalstatus.Insert(mbainstance.curinstance, int(STATUS_DECIDED))
					decidedround.Insert(mbainstance.curinstance, r)
					decidedvalue.Insert(mbainstance.curinstance, estr)
					p := fmt.Sprintf("[%v] decide %v in round %v****************************************", mbainstance.curinstance, estr, r)
					logging.PrintLog(verbose, logging.NormalLog, p)
					log.Printf(p)
					//logging.PrintLog(verbose, logging.NormalLog, p)
					_, tmpMBAexist := decidedMBAvalue.Get(mbainstance.curinstance)
					if (config.Consensus() == 25 || config.Consensus() == 35) && !tmpMBAexist { // Sonic-MBA
						if estr == 0 {
							p := fmt.Sprintf("[%v]**************************************** Sonic MBA decide 0!", mbainstance.curinstance)
							logging.PrintLog(verbose, logging.NormalLog, p)
							log.Printf(p)
							decidedMBAvalue.Insert(mbainstance.curinstance, 0)
							mbainstance.outerRound += 1
							repeatflag.Insert(mbainstance.curinstance, true)
						} else if estr == 1 {
							p := fmt.Sprintf("[%v]**************************************** Sonic MBA decide %v!", mbainstance.curinstance, mbainstance.curVal)
							logging.PrintLog(verbose, logging.NormalLog, p)
							log.Printf(p)
							decidedMBAvalue.Insert(mbainstance.curinstance, mbainstance.curVal)
						}
					}
				}
			} else {
				estr = c
			}
		} else {
			v, _ := decidedvalue.Get(mbainstance.curinstance)
			estr = v
		}
		round.Set(mbainstance.curinstance, mbainstance.outerRound, r+1)
		StartBA(mbainstance, mbainstance.curinstance, r+1, mbainstance.sessionId, estr, 0, nil)
		instancestatus.Insert(mbainstance.curinstance, int(STATUS_READY))
	} else {
		log.Printf("[%v] bad timer in end of round", mbainstance.curinstance)
		log.Printf("num of aux messages %v", auxnodes.GetLen(mbainstance.curinstance, r))
		decidedMBAvalue.Insert(mbainstance.curinstance, 0)
		//time.AfterFunc(time.Duration(sleepTimerValue)*time.Millisecond, EndOfRound)
	}
}

func GetRandomPermutation(mbainstance *MBAInstance, e int) []int {
	p := fmt.Sprintf("BA [%v] start to get permutation", e)
	logging.PrintLog(verbose, logging.NormalLog, p)

	coinval := make(chan int)
	go GetCoin(e, 0, mbainstance.sessionId, coinval)
	c := <-coinval
	mbainstance.shuffledids = mbainstance.allids
	rand.Seed(utils.IntToInt64(c))
	rand.Shuffle(len(mbainstance.shuffledids), func(i, j int) {
		mbainstance.shuffledids[i], mbainstance.shuffledids[j] = mbainstance.shuffledids[j], mbainstance.shuffledids[i]
	})

	return mbainstance.shuffledids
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
