package synchotstuff

import (
	"asynclib/src/aba/coin"
	"asynclib/src/communication/sender"
	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"math/rand"
	"time"

	//"sync"

	"asynclib/src/cryptolib"
)

type ABAStatus int

const (
	STATUS_READY     ABAStatus = 0
	STATUS_AUX       ABAStatus = 1
	STATUS_DECIDED   ABAStatus = 2
	STATUS_TERMINATE ABAStatus = 3
)

func HandlePropose_MBA(m message.ReplicaMessage) {
	//NOTE: Find a suitable timer for test
	if !m.Flag {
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
	}
	certLen := 0
	for _, certSlice := range m.Cert_BFT {
		certLen += len(certSlice)
	}
	p := fmt.Sprintf("[%v] Handling propose message, epoch %v, vote %v, txnum %v, extend %v, current leader %v from %v, flag %v, length of cert %v, length of message %v", m.Instance, m.Epoch, m.Value, m.Round, m.AuxVal, m.TS, m.Source, m.Flag, certLen, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)
	//log.Printf("[%v] Handling propose message, epoch %v, vote %v, extend %v, current leader %v from %v", m.Instance, m.Epoch, m.Value, m.AuxVal, m.TS, m.Source)

	if len(m.Sig) > 0 {
		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Epoch, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply propose signature from %v not verified", m.Source)
			return
		}
		/*if m.Instance != 0 && (config.Consensus() == 38 || config.Consensus() == 39) {
			if len(m.AuxVal_BFT) > 0 && len(m.Cert_BFT) > 0 {
				for i, hash := range m.AuxVal_BFT {
					bftsigs, bfterr := quorum.Deserialize(m.Cert_BFT[i])
					if bfterr != nil {
						log.Printf("failed to deserialize bft certificate of propose message from %v in view %v", m.Source, m.Epoch)
						return
					}

					var i int
					for sourceid, bftsig := range bftsigs {
						if !cryptolib.VerifySig(sourceid, hash, bftsig) {
							log.Printf("[%v] PC bft cert from %v not verified", m.Instance, sourceid)
							return
						}
						i++
					}
					if i < quorum.QuorumSize() {
						log.Printf("[%v] not enough signatures in bft certificate of propose message from %v in view %v, only %v", m.Instance, m.Source, m.Epoch, i)
						return
					}
				}
			} else {
				log.Printf("empty bft cert in propose message from %v", m.Source)
			}
			if len(m.Payload) > 0 {
				if m.AuxVal == decidedMBAvalue.GetValue(prev.GetPrevInstance()) {
					//log.Printf("m.Payload %v", m.Payload)
					sigs, err := quorum.Deserialize(m.Payload)
					if err != nil {
						log.Printf("failed to deserialize propose certificate of propose message from %v in view %v", m.Source, m.Epoch)
						return
					}

					var i int
					h3 := GenHashOfMessages(prev.GetPrevInstance(), utils.IntToBytes(prev.GetPrevVal()))
					h4 := GenHashOfMessages(prev.GetPrevEpoch(), h3)
					//log.Printf("m.Instance %v, m.AuxVal %v, m.Epoch %v", m.Instance, m.AuxVal, m.Epoch)
					for sourceid, tsig := range sigs {
						//p2 := fmt.Sprintf("propose cert verified for %v, %v, %v, %v", m.Instance, m.Round, m.Value, sourceid)
						//logging.PrintLog(verbose, logging.NormalLog, p2)
						if !cryptolib.VerifySig(sourceid, h4, tsig) {
							log.Printf("[%v] PC propose cert from %v not verified", m.Instance, sourceid)
							return
						}
						i++
					}
					if i < quorum.QuorumSize() {
						log.Printf("[%v] not enough signatures in propose certificate of propose message from %v in view %v, only %v", m.Instance, m.Source, m.Epoch, i)
						return
					}
				} else {
					log.Printf("invalid value in propose message from %v, view %v, value %v, auxval %v, prev %v", m.Source, m.Epoch, m.Value, m.AuxVal, decidedMBAvalue.GetValue(prev.GetPrevInstance()))
					return
				}
			}
		}*/
		proposals.InsertValue(m.Instance, m.Epoch, m.Value)
		proposalCert.Add(m.Instance, m.Epoch, m.Value, m.Source, m.Sig)
		v := view.Get()
		l, _ := proposals.GetLenAndVal(m.Instance, v)
		if l > 1 {
			equivocating.Insert(v, true)
			p := fmt.Sprintf("[%v] find leader %v equivocates in view %v", m.Instance, m.TS, v)
			logging.PrintLog(verbose, logging.NormalLog, p)
			log.Printf(p)
		}

		if !equivocating.GetStatus(view.Get()) {
			//proposalCert.Add(mbainstance.curinstance, 0, tmpestr, tmpsource, tmpsig)
			//log.Printf("Proposal cert add with instance %v, epoch %v, value %v, source %v, sig %v", mbainstance.curinstance, tmpv, tmpestr, tmpsource, tmpsig)

			if forwarded.Contains(m.Instance, m.Epoch, txnumepoch.GetValue(m.Epoch)) {
				return
			}

			forwarded.InsertValue(m.Instance, m.Epoch, txnumepoch.GetValue(m.Epoch))

			msg := message.ReplicaMessage{
				Mtype:      message.ABA_PROPOSE_MBA,
				Instance:   m.Instance,
				Source:     id,
				Value:      m.Value,
				Epoch:      m.Epoch, //view
				TS:         m.TS,
				AuxVal:     m.AuxVal,
				Payload:    m.Payload,
				Round:      m.Round,
				Flag:       false,
				AuxVal_BFT: m.AuxVal_BFT,
				Cert_BFT:   m.Cert_BFT,
			}

			h1 := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
			h2 := GenHashOfMessages(msg.Epoch, h1)
			sig := cryptolib.GenSig(msg.Source, h2)
			msg.Sig = sig

			msgbyte, err := msg.Serialize()
			if err != nil {
				log.Fatalf("failed to serialize propose message message")
			}
			curVal.Insert(msg.Instance, msg.Epoch, msg.Value)

			sender.MACBroadcast(msgbyte, message.ABA) // vote message
			findTimerStart.Insert(msg.Instance, msg.Epoch, utils.MakeTimestamp())
		} else {
			log.Printf("no propose message to send due to equivocation or wrong leader")
		}
	}
}

func EndOfRound_MBA(mbainstance *MBAInstance) {
	v := view.Get()
	var estr int
	for {
		log.Printf("waiting for end of round message")
		estr = curVal.GetValue(mbainstance.curinstance, v)
		if estr != 0 {
			break
		}
		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
		if v != view.Get() {
			return
		}
	}

	time.Sleep(time.Duration(2*sleepTimerValue) * time.Millisecond)
	if !equivocating.GetStatus(view.Get()) {
		finalstatus.Insert(mbainstance.curinstance, int(STATUS_DECIDED))
		p := fmt.Sprintf("[%v] decide %v ****************************************", mbainstance.curinstance, estr)
		logging.PrintLog(verbose, logging.NormalLog, p)
		log.Printf(p)
		decidedMBAvalue.Insert(mbainstance.curinstance, estr)
		txnum := txnumepoch.GetValue(v)
		if txnum == -1 {
			txnum = 0
		}
		txnumepoch.Insert(v, txnum+1)
		prev.Set(estr, mbainstance.curinstance, v)
		//log.Printf("prev %v", prev.Get())
	}
}

func NewCertAndPropose(mbainstance *MBAInstance, value int, data []byte) {
	v := view.Get()
	for {
		log.Printf("waiting for cert of new view")
		if proposalCert.EnoughSig(mbainstance.curinstance, v, value) {
			break
		}
		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
		if v != view.Get() {
			return
		}
	}

	//go MonitorViewChange(mbainstance)

	input := mbaInput.GetValue(mbainstance.curinstance)

	p := fmt.Sprintf("[%v] Starting SyncHotStuff view %v with value %v, leader %v", mbainstance.curinstance, v, input, mbainstance.curLeader)
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)

	if id == mbainstance.curLeader {
		v := view.Get()
		log.Printf("I am the leader")
		//log.Printf("curinstance %v, prev %v, v %v", curinstance, prev.GetValue(curinstance), v)
		auxval, auxcert := AuxMap.GetAux(mbainstance.curinstance)
		certLen := 0
		for _, certSlice := range auxcert {
			certLen += len(certSlice)
		}
		log.Printf("getAux for instance %v, len of bftcert %v", mbainstance.curinstance, certLen)

		msg := message.ReplicaMessage{
			Mtype:      message.ABA_PROPOSE_MBA,
			Instance:   mbainstance.curinstance,
			Source:     id,
			Value:      input,
			Epoch:      v, //view
			Round:      1,
			TS:         mbainstance.curLeader,
			Flag:       true,
			AuxVal_BFT: auxval,
			Cert_BFT:   auxcert,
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
	//go MonitorQuitView(mbainstance, data, v)
	//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond) // timer t1
	EndOfRound_MBA(mbainstance)
}

func HandleBlame_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling blame message, epoch %v, current leader %v from %v, length of message %v", m.Instance, m.Epoch, m.TS, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)
	if m.Epoch < view.Get() {
		return
	}
	if len(m.Sig) > 0 {
		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Epoch))
		if !cryptolib.VerifySig(m.Source, h, m.Sig) {
			log.Printf("PC Reply blame signature from %v not verified", m.Source)
			return
		}

		blamenodes.Insert(m.Instance, m.Epoch, m.Source)
		blameCert.Add(m.Instance, m.Epoch, m.Epoch, m.Source, m.Sig)
	}
}

func viewchange(mbainstance *MBAInstance, data []byte) {
	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)

	v := view.Get()
	view.Increment()

	mbainstance.curLeader = int64(members[view.Get()%n])

	txnum := txnumepoch.GetValue(v)
	if txnum == -1 {
		txnum = 0
	}

	msg := message.ReplicaMessage{
		Mtype:    message.ABA_VC_MBA,
		Instance: mbainstance.curinstance,
		Source:   id,
		Epoch:    v, //view
		TS:       mbainstance.curLeader,
		Value:    prev.GetPrevVal(),
		Maj:      prev.GetPrevInstance(),
		AuxVal:   prev.GetPrevEpoch(),
		Round:    txnum,
	}

	h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
	h1 := GenHashOfMessages(msg.Epoch, h)
	sig := cryptolib.GenSig(msg.Source, h1)
	msg.Sig = sig
	var sigs []byte
	if mbainstance.curinstance == 0 {
		sigs = nil
	} else {
		var err error
		sigs, err = proposalCert.Serialize(prev.GetPrevInstance(), prev.GetPrevEpoch(), prev.GetPrevVal())
		log.Printf("prev instance %v, prev epoch %v, prev val %v", prev.GetPrevInstance(), prev.GetPrevEpoch(), prev.GetPrevVal())
		if err != nil {
			log.Printf("failed to serialize view change certificate of view change message")
			sigs = nil
		}
	}
	msg.Payload = sigs

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize vc message message")
	}

	sender.SendToNode(msgbyte, mbainstance.curLeader, message.ABA) // view-change

	p := fmt.Sprintf("[%v] View change to %v, new leader %v", mbainstance.curinstance, view.Get(), mbainstance.curLeader)
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)
	log.Printf("ending view change")

	time.Sleep(time.Duration(2*sleepTimerValue) * time.Millisecond) // timer t2
	if mbainstance.curLeader == id {
		newview(mbainstance)
	}
	//viewchangeflag.Set(false)
	go MonitorViewChange(mbainstance, data)
	go MonitorQuitView(mbainstance, data, view.Get())

	NewCertAndPropose(mbainstance, msg.Value, data)
}

func HandleVC_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling view change message, epoch %v, value %v, height %v, current leader %v from %v, prev instance %v, prev epoch %v, length of message %v", m.Instance, m.Epoch, m.Value, m.Round, m.TS, m.Source, m.Maj, m.AuxVal, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)
	v := view.Get()
	if m.Epoch != v-1 && m.Epoch != v {
		log.Printf("view change message with wrong epoch: m.Epoch %v, v %v", m.Epoch, v)
		return
	}
	if len(m.Sig) > 0 && len(m.Payload) > 0 {
		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Epoch, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply view change signature from %v not verified", m.Source)
			return
		}

		h3 := GenHashOfMessages(m.Maj, utils.IntToBytes(m.Value))
		h4 := GenHashOfMessages(m.AuxVal, h3)
		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize view change certificate of view change message from %v in round %v", m.Source, m.Epoch)
			return
		}

		var i int
		for sourceid, tsig := range sigs {
			//p2 := fmt.Sprintf("bval cert verified for %v, %v, %v, %v", m.Instance, m.Epoch, m.Value, sourceid)
			//logging.PrintLog(verbose, logging.NormalLog, p2)
			if !cryptolib.VerifySig(sourceid, h4, tsig) {
				log.Printf("[%v] PC view change cert signature from %v not verified", m.Instance, sourceid)
				log.Printf("view change cert verified fail for %v, %v, %v, %v", m.Instance, m.Epoch, m.Value, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in view change certificate of view change message from %v in view %v, only %v", m.Instance, m.Source, m.Epoch, i)
			return
		}
		txnum := txnumepoch.GetValue(m.Epoch)
		if txnum == -1 {
			txnum = 0
		}
		if m.Round > txnum {
			txnumepoch.Insert(m.Epoch, m.Round)
			prev.Set(m.Value, m.Maj, m.Epoch)
			//prev_cert.Insert(curinstance, m.Payload)
		}
	}
}

func newview(mbainstance *MBAInstance) {
	v := view.Get()
	txnum := txnumepoch.GetValue(v)
	if txnum == -1 {
		txnum = 0
	}
	msg := message.ReplicaMessage{
		Mtype:    message.ABA_NEW_MBA,
		Instance: mbainstance.curinstance,
		Source:   id,
		Epoch:    v, //view
		TS:       mbainstance.curLeader,
		Value:    prev.GetPrevVal(),
		Maj:      prev.GetPrevInstance(),
		AuxVal:   prev.GetPrevEpoch(),
		Round:    txnum,
	}

	h := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
	h1 := GenHashOfMessages(msg.Epoch, h)
	sig := cryptolib.GenSig(msg.Source, h1)
	msg.Sig = sig
	var sigs []byte
	if mbainstance.curinstance == 0 {
		sigs = nil
	} else {
		var err error
		sigs, err = proposalCert.Serialize(prev.GetPrevInstance(), prev.GetPrevEpoch(), prev.GetPrevVal())
		log.Printf("prev instance %v, prev epoch %v, prev val %v", prev.GetPrevInstance(), prev.GetPrevEpoch(), prev.GetPrevVal())
		if err != nil {
			log.Printf("failed to serialize view change certificate of view change message")
			sigs = nil
		}
	}
	msg.Payload = sigs

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize new view message")
	}
	sender.MACBroadcast(msgbyte, message.ABA) // new view message
}

func HandleNew_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling new view message, epoch %v, value %v, height %v, current leader %v from %v, prev instance %v, prev epoch %v, length of message %v", m.Instance, m.Epoch, m.Value, m.Round, m.TS, m.Source, m.Maj, m.AuxVal, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)
	txnum := txnumepoch.GetValue(m.Epoch)
	if txnum == -1 {
		txnum = 0
	}
	h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
	h2 := GenHashOfMessages(m.Epoch, h1)
	if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
		log.Printf("PC Reply view change signature from %v not verified", m.Source)
		return
	}

	h3 := GenHashOfMessages(m.Maj, utils.IntToBytes(m.Value))
	h4 := GenHashOfMessages(m.AuxVal, h3)
	if m.Instance != 0 {
		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize new view certificate of new view message from %v in round %v", m.Source, m.Epoch)
			return
		}
		var i int
		for sourceid, tsig := range sigs {
			//p2 := fmt.Sprintf("bval cert verified for %v, %v, %v, %v", m.Instance, m.Epoch, m.Value, sourceid)
			//logging.PrintLog(verbose, logging.NormalLog, p2)
			if !cryptolib.VerifySig(sourceid, h4, tsig) {
				log.Printf("[%v] PC new view cert from %v not verified", m.Instance, sourceid)
				log.Printf("new view cert verified fail for %v, %v, %v, %v", m.Instance, m.Epoch-1, m.Value, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in new view certificate of new view message from %v in view %v, only %v", m.Instance, m.Source, m.Epoch, i)
			return
		}
	}

	auxval, auxcert := AuxMap.GetAux(m.Instance)
	certLen := 0
	for _, certSlice := range auxcert {
		certLen += len(certSlice)
	}
	log.Printf("getAux for instance %v, len of bftcert %v", m.Instance, certLen)

	msg := message.ReplicaMessage{
		Mtype:      message.ABA_NEWCERT_MBA,
		Instance:   m.Instance,
		Source:     id,
		Value:      m.Value,
		Epoch:      m.Epoch, //view
		TS:         m.TS,
		Round:      0,
		Flag:       true,
		AuxVal_BFT: auxval,
		Cert_BFT:   auxcert,
	}

	h5 := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
	h6 := GenHashOfMessages(m.Epoch, h5) // CHECK
	sig := cryptolib.GenSig(msg.Source, h6)
	msg.Sig = sig

	msgbyte, err := msg.Serialize()
	if err != nil {
		log.Fatalf("failed to serialize propose message")
	}
	sender.MACBroadcast(msgbyte, message.ABA) // first vote message
}

func HandleQuitView_MBA(m message.ReplicaMessage) {
	p := fmt.Sprintf("[%v] Handling quit view message, epoch %v, current leader %v from %v, length of message %v", m.Instance, m.Epoch, m.TS, m.Source, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)
	if m.Epoch != view.Get() {
		return
	}

	if len(m.Sig) > 0 && len(m.Payload) > 0 {
		h := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Epoch))
		if !cryptolib.VerifySig(m.Source, h, m.Sig) {
			log.Printf("PC Reply quitview signature from %v not verified", m.Source)
			return
		}

		sigs, err := quorum.Deserialize(m.Payload)
		if err != nil {
			log.Printf("failed to deserialize quitview certificate of quitview message from %v in round %v", m.Source, m.Epoch)
			return
		}

		var i int
		for sourceid, tsig := range sigs {
			//p2 := fmt.Sprintf("bval cert verified for %v, %v, %v, %v", m.Instance, m.Epoch, m.Value, sourceid)
			//logging.PrintLog(verbose, logging.NormalLog, p2)
			if !cryptolib.VerifySig(sourceid, h, tsig) {
				log.Printf("[%v] PC quitview signature from %v not verified", m.Instance, sourceid)
				//log.Printf("bval cert verified fail for %v, %v, %v, %v", m.Instance, m.Epoch, m.Value, sourceid)
				return
			}
			i++
		}
		if i < quorum.QuorumSize() {
			log.Printf("[%v] not enough signatures in quitview certificate of quitview message from %v in view %v, only %v", m.Instance, m.Source, m.Epoch, i)
			return
		}
		if m.Epoch == view.Get() {
			if !viewchangeflag.GetStatus(m.Epoch) {
				viewchangeflag.Insert(m.Epoch, true)
				ss := fmt.Sprintf("After receiving a quitview msg, start view change")
				logging.PrintLog(true, logging.NormalLog, ss)
				viewchangetransferflag.Insert(m.Epoch, true)
			}
		}
	}
}

func MonitorQuitView(mbainstance *MBAInstance, data []byte, curview int) {
	ss := fmt.Sprintf("MonitorQuitView for view %d start", curview)
	logging.PrintLog(true, logging.NormalLog, ss)

	for {
		if curview == view.Get() && viewchangetransferflag.GetStatus(curview) {
			viewchangetransferflag.Insert(curview, false)
			viewchange(mbainstance, data)
			return
		}
		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
		if QueryStatus(mbainstance.curinstance) || curview < view.Get() {
			ss = fmt.Sprintf("[MonitorQuitView] function for instance: %d and curview: %d return, "+
				"as QueryStatus(%d) = %v || curview < view.Get():%d", mbainstance.curinstance, curview,
				mbainstance.curinstance, QueryStatus(mbainstance.curinstance), view.Get())
			logging.PrintLog(true, logging.NormalLog, ss)
			return
		}
	}
}

func HandleNewCert_MBA(m message.ReplicaMessage) {
	if m.Value == 0 {
		log.Fatalf("[Error] replica %d: Newcert msg: %v value = 0", id, m)
	}

	certLen := 0
	for _, certSlice := range m.Cert_BFT {
		certLen += len(certSlice)
	}
	p := fmt.Sprintf("[%v] Handling newcert message, epoch %v, vote %v, txnum %v, current leader %v from %v, length of cert %v, length of message %v", m.Instance, m.Epoch, m.Value, m.Round, m.TS, m.Source, certLen, message.ReplicaMessageSize(m))
	logging.PrintLog(verbose, logging.NormalLog, p)

	if len(m.Sig) > 0 {
		h1 := GenHashOfMessages(m.Instance, utils.IntToBytes(m.Value))
		h2 := GenHashOfMessages(m.Epoch, h1)
		if !cryptolib.VerifySig(m.Source, h2, m.Sig) {
			log.Printf("PC Reply newcert signature from %v not verified", m.Source)
			return
		}
		proposals.InsertValue(m.Instance, m.Epoch, m.Value)
		proposalCert.Add(m.Instance, m.Epoch, m.Value, m.Source, m.Sig)
		v := view.Get()
		l, _ := proposals.GetLenAndVal(m.Instance, v)
		if l > 1 && m.Source == int64(members[m.Epoch%n]) {
			equivocating.Insert(v, true)
			p := fmt.Sprintf("[%v] find leader %v equivocates in view %v", m.Instance, m.TS, v)
			logging.PrintLog(verbose, logging.NormalLog, p)
			log.Printf(p)
		}

		if !equivocating.GetStatus(view.Get()) {
			//proposalCert.Add(mbainstance.curinstance, 0, tmpestr, tmpsource, tmpsig)
			//log.Printf("Proposal cert add with instance %v, epoch %v, value %v, source %v, sig %v", mbainstance.curinstance, tmpv, tmpestr, tmpsource, tmpsig)

			if forwardedNewCert.Contains(m.Instance, m.Epoch, txnumepoch.GetValue(m.Epoch)) {
				return
			}

			forwardedNewCert.InsertValue(m.Instance, m.Epoch, txnumepoch.GetValue(m.Epoch))

			msg := message.ReplicaMessage{
				Mtype:      message.ABA_NEWCERT_MBA,
				Instance:   m.Instance,
				Source:     id,
				Value:      m.Value,
				Epoch:      m.Epoch, //view
				Round:      m.Round,
				AuxVal_BFT: m.AuxVal_BFT,
				Cert_BFT:   m.Cert_BFT,
			}

			h1 := GenHashOfMessages(msg.Instance, utils.IntToBytes(msg.Value))
			h2 := GenHashOfMessages(msg.Epoch, h1)
			sig := cryptolib.GenSig(msg.Source, h2)
			msg.Sig = sig

			msgbyte, err := msg.Serialize()
			if err != nil {
				log.Fatalf("failed to serialize propose message message")
			}
			sender.MACBroadcast(msgbyte, message.ABA) // vote message
		} else {
			log.Printf("no propose message to send due to equivocation or wrong leader")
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
