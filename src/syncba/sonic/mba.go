package sonic

import (
	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"time"

	//"sync"
	"asynclib/src/communication/sender"
	"asynclib/src/cryptolib"
)

func HandleInit_MBA(m message.ReplicaMessage) {
	//NOTE: Find a suitable timer for test
	findTimerNum.Increment(m.Instance, m.Epoch)
	if findTimerNum.GetValue(m.Instance, m.Epoch) == n {
		findTimerFinish.Insert(m.Instance, m.Epoch, utils.MakeTimestamp())
		if findTimerFinish.GetValue(m.Instance, m.Epoch) >= findTimerStart.GetValue(m.Instance, m.Epoch) {
			p := fmt.Sprintf("[%v] Timer Measurement: %v", m.Instance, findTimerFinish.GetValue(m.Instance, m.Epoch)-findTimerStart.GetValue(m.Instance, m.Epoch))
			logging.PrintLog(verbose, logging.EvaluationLog, p)
		} else {
			p := fmt.Sprintf("[%v] Timer Measurement: Error!", m.Instance)
			logging.PrintLog(verbose, logging.EvaluationLog, p)
		}
	}

	if m.Round != 0 {
		return
	}
	p := fmt.Sprintf("[%v] Handling init message, vote %v from %v, length of message %v", m.Instance, m.Value, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)

	test := testInput.GetValue(m.Instance, m.Round)
	if m.Value != test && test != 0 {
		p := fmt.Sprintf("!!!notify: init value not match: received %v, expected %v, will not get into fast path", m.Value, test)
		logging.PrintLog(verbose, logging.NormalLog, p)
	}

	if len(m.Sig) > 0 {
		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Round, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply init signature from %v not verified", m.Source)
			//log.Printf("%v, %v, %v", m.Instance, m.Round, m.Value)
			return
		}
		initMap_MBA.Insert(m.Instance, m.Round, m.Source, m.Value)
		initValCount.Increment(m.Instance, m.Value)
		initCert.Add(m.Instance, m.Round, m.Value, m.Source, m.Sig)
	}
}

func FastPath(mbainstance *MBAInstance, fastPathEnoughVal []int) {
	log.Printf("Get into fast path")
	p := fmt.Sprintf("[%v]**************************************** Sonic MBA decide %v! (fast path 1)", mbainstance.curinstance, fastPathEnoughVal[0])
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)
	decidedMBAvalue.Insert(mbainstance.curinstance, fastPathEnoughVal[0])

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_TERMINATE_MBA,
		Instance: mbainstance.curinstance,
		Source:   id,
		Value:    fastPathEnoughVal[0],
	}
	h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
	sig := cryptolib.GenSig(msg.Source, h)
	msg.Sig = sig
	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize BA message")
	}
	sender.MACBroadcast(msgbyte, message.ABA)
	terminateflag.Set(true)
}

func HandleTerminate_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling terminate message, vote %v from %v, length of message %v", m.Instance, m.Value, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)

	if len(m.Sig) > 0 {
		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		if !cryptolib.VerifySig(m.Source, h, m.Sig) {
			log.Printf("PC Reply terminate signature from %v not verified", m.Source)
			return
		}
		sendTerminateNodes.Insert(m.Instance, m.Value, m.Source)
	}
}

func ElectAndDistribute_MBA(mbainstance *MBAInstance) {
	fastPathEnoughVal := initValCount.GetEnoughValue(mbainstance.curinstance, n)
	if len(fastPathEnoughVal) != 0 && len(fastPathEnoughVal) != 1 {
		log.Printf("error: length of fastPathEnoughVal should be 0 or 1")
		return
	}
	if len(fastPathEnoughVal) == 1 {
		go FastPath(mbainstance, fastPathEnoughVal)
	}

	var enoughVal []int
	sv_cert := []byte{}
	var err error
	enoughVal = initValCount.GetEnoughValue(mbainstance.curinstance, quorum.QuorumSize())
	if len(enoughVal) != 0 && len(enoughVal) != 1 {
		log.Printf("error: length of enoughVal should be 0 or 1")
		return
	}

	//if mbainstance.outerRound == 0 {
	//	mbainstance.permutation = GetRandomPermutation(mbainstance, mbainstance.InnerEpoch.Get()+10)
	//}
	//k := 0 // leader of MBA

	//for i := int64(0); i == int64(0) || GetDecidedValue(curinstance) == 0; i++ {
	//k = permutation[int(i)%len(permutation)] % n

	//k = mbainstance.permutation[mbainstance.outerRound%len(mbainstance.permutation)] % n
	//mbainstance.curLeader = utils.IntToInt64(k)

	//mbainstance.curVal = initMap_MBA.GetVal(mbainstance.curinstance, 0, mbainstance.curLeader)

	mbainstance.curVal = enoughVal[0]
	p := fmt.Sprintf("[%v] curVal %v", mbainstance.curinstance, mbainstance.curVal)
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)

	//kl, _ := utils.Int64ToInt(mbainstance.curLeader)

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_DIST_MBA,
		Instance: mbainstance.curinstance,
		Source:   id,
		Value:    mbainstance.curVal,
		Round:    mbainstance.outerRound,
		//Epoch:    kl, //k
		Payload: sv_cert,
	}

	if len(enoughVal) == 1 {
		//mbainstance.sv_flag.Insert(mbainstance.curinstance, true)
		sv_cert, err = initCert.Serialize(mbainstance.curinstance, 0, enoughVal[0])
		if err != nil {
			log.Printf("failed to serialize init cert")
			return
		}
		msg.Payload = sv_cert
		h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
		h1 := GenHashOfMessages(msg.Round, h)
		sig := cryptolib.GenSig(msg.Source, h1)
		msg.Sig = sig
	} else {
		log.Printf("[%v] (bot, bot) dist message", mbainstance.curinstance)
		msg.Sig = nil
		msg.Payload = nil
		//log.Printf("dist sig val bot, id %v", id)
	}

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize BA message")
	}
	sender.MACBroadcast(msgbyte, message.ABA)

	go monitorTermination(mbainstance)
	go callBA_MBA(mbainstance)
}

func monitorTermination(mbainstance *MBAInstance) {
	allTerminateNodes := sendTerminateNodes.GetEnoughValue(mbainstance.curinstance, n)
	if len(allTerminateNodes) != 0 {
		if len(allTerminateNodes) != 1 {
			log.Printf("error: length of allTerminateNodes should be 0 or 1")
			return
		}
		_, tmpMBAexist := decidedMBAvalue.Get(mbainstance.curinstance)
		if !tmpMBAexist {
			p := fmt.Sprintf("[%v]**************************************** Sonic MBA decide %v! (fast path 2)", mbainstance.curinstance, allTerminateNodes[0])
			logging.PrintLog(verbose, logging.NormalLog, p)
			log.Printf(p)
			decidedMBAvalue.Insert(mbainstance.curinstance, allTerminateNodes[0])
			finalstatus.Insert(mbainstance.curinstance, int(STATUS_TERMINATE))
			return
		}
	} else {
		quorumTerminateNodes := sendTerminateNodes.GetEnoughValue(mbainstance.curinstance, quorum.QuorumSize())
		if len(quorumTerminateNodes) != 0 {
			if len(quorumTerminateNodes) != 1 {
				log.Printf("error: length of quorumTerminateNodes should be 0 or 1")
				return
			}
			if !terminateflag.Get() {
				msg := message.ReplicaMessage{
					Mtype:    message.ABA_TERMINATE_MBA,
					Instance: mbainstance.curinstance,
					Source:   id,
					Value:    quorumTerminateNodes[0],
				}
				h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
				sig := cryptolib.GenSig(msg.Source, h)
				msg.Sig = sig
				msgbyte, err := msg.Serialize()
				if err != nil {
					log.Fatalf("failed to serialize BA message")
				}
				sender.MACBroadcast(msgbyte, message.ABA)
				terminateflag.Set(true)
			}
		}
	}
}

func HandleDist_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling dist message, round %v, vote %v from %v, length of message %v", m.Instance, m.Round, m.Value, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)

	h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
	h2 := GenHashOfMessages(m.Round, h)

	if len(m.Payload) != 0 {
		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize sv-init certificate of dist message from %v in round %v", m.Source, m.Round)
			return
		}

		var i int
		for sourceid, tsig := range sigs {
			if !cryptolib.VerifySig(sourceid, h2, tsig) {
				log.Printf("[%v] PC sv-init cert signature from %v not verified", m.Instance, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in sv-init certificate of dist message from %v in round %v, only %v", m.Instance, m.Source, m.Round, i)
			return
		}
	}

	if len(m.Sig) > 0 && m.Value != -1 {
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply dist signature from %v not verified", m.Source)
			return
		}
		if len(m.Payload) != 0 {
			sv_distCert.Insert(m.Instance, m.Payload)
		}
		distCert.Add(m.Instance, m.Round, m.Value, m.Source, m.Sig)
		distvals.InsertValue(m.Instance, m.Round, m.Value)
		distnodes.Insert(m.Instance, m.Round, m.Source)
		//p1 := fmt.Sprintf("init cert added for %v, %v, %v, %v", m.Instance, m.Round, m.Value, m.Source)
		//logging.PrintLog(verbose, logging.NormalLog, p1)
	}
}

func callBA_MBA(mbainstance *MBAInstance) {
	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	//log.Printf("inputVal %v, curVal %v", inputVal, curVal)
	var ba_cert []byte = nil
	var err error

	if distnodes.GetLen(mbainstance.curinstance, mbainstance.outerRound) >= quorum.QuorumSize() {
		l, tv := distvals.GetLenAndVal(mbainstance.curinstance, mbainstance.outerRound)
		if l == 1 {
			if sv_distCert.GetLen(mbainstance.curinstance) != 0 {
				var tmp_ba_cert [][]byte
				var bool_err bool
				tmp_ba_cert, bool_err = sv_distCert.Get(mbainstance.curinstance)
				if bool_err {
					ba_cert = tmp_ba_cert[0]
					mbainstance.inputVal = 1
				} else {
					log.Printf("failed to get sv-dist cert")
					return
				}
			} else if tv != -1 {
				if mbainstance.curVal != -1 {
					ba_cert, err = distCert.Serialize(mbainstance.curinstance, mbainstance.outerRound, mbainstance.curVal)
					if err != nil {
						log.Printf("failed to serialize dist cert")
						return
					}
					mbainstance.inputVal = 1
				} else {
					ba_cert = nil
					mbainstance.inputVal = 0
				}
			} else {
				mbainstance.inputVal = 0
			}
		} else {
			log.Printf("inconsistent leader value")
			mbainstance.inputVal = 0
		}
	} else {
		log.Printf("[%v] bad timer in callBA_MBA", mbainstance.curinstance)
		log.Printf("num of dist messages %v", distnodes.GetLen(mbainstance.curinstance, mbainstance.outerRound))
		mbainstance.inputVal = 0
	}

	StartBA(mbainstance, mbainstance.curinstance, mbainstance.outerRound, mbainstance.sessionId, mbainstance.inputVal, mbainstance.curVal, ba_cert)
}
