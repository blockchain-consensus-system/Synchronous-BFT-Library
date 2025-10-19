package consensus

import (
	"asynclib/src/communication/sender"
	"asynclib/src/config"
	"asynclib/src/cryptolib"
	"asynclib/src/logging"
	"asynclib/src/message"
	"asynclib/src/syncba/sonic"
	"asynclib/src/syncba/synchotstuff"
	"asynclib/src/utils"
	"fmt"
	"log"
	"time"
)

//每个节点都需要维护n个hash分别对应不同的节点，在每个epoch中收到不同节点propose_i就把就hash_i<-hash(append(hash_i,propose_i))
//每个epoch选个节点i作为leader，然后所有节点就向mba输入hash_i，如果mba deliver了hash_i,则所有节点给hash_i初始化为nil
//计算每个hash_i对应的交易数，在初始化时用于计算tps

//bft流程
//1. 每个节点pi propose mi，把（propose,mi)发给全部节点
//2. leader election 选择某个pk
//3. 如果节点pk收到过来自pk的(propose, mk)，mba-propose h(mk)，如果没收到，mba-propose \bot
//4. mba output non-\bot值m, deliver m，否则deliver \bot

func HandleSimpleMsg(inputMsg []byte) {
	p := fmt.Sprintf("Handle Simple message")
	logging.PrintLog(verbose, logging.NormalLog, p)
}

func HandleBFTMsg(inputMsg []byte) {
	//1. 验证签名
	tmp := message.DeserializeMessageWithSignature(inputMsg)
	input := tmp.Msg
	content := message.DeserializeReplicaMessage(input)
	mtype := content.Mtype
	if len(content.Sig) > 0 {
		h := cryptolib.GenHash(content.Payload)
		if !cryptolib.VerifySig(content.Source, h, content.Sig) {
			log.Printf("PC Reply BFT message signature from %v not verified", content.Source)
			return
		}
	}

	if !cryptolib.VerifyMAC(content.Source, tmp.Msg, tmp.Sig) {
		p := fmt.Sprintf("[Authentication Error] The signature of bft message has not been verified.")
		logging.PrintLog(verbose, logging.ErrorLog, p)
		return
	}

	//2. 存储到缓存
	switch mtype {
	case message.BFT_MBA_PROPOSE:
		p := fmt.Sprintf("[%v] Handling BFT message, from %v with epoch %v, length of message %v", content.Epoch, content.Source, content.Epoch, message.ReplicaMessageSize(content))
		logging.PrintLog(verbose, logging.NormalLog, p)

		source, _ := utils.Int64ToInt(content.Source)

		rops := message.DeserializeRawOPS(content.Payload)
		//curTxCount, _ := proposeTxCount.Get(source, broadcastNum)
		//proposeTxCount.Set(source, broadcastNum, len(rops.OPS)+curTxCount)
		bftMap.Insert(source, content.Epoch, content.Hash, len(rops.OPS))
		//p1 := fmt.Sprintf("insert proposeTxCount: %v, %v, %d", id, content.Epoch, len(rops.OPS))
		//logging.PrintLog(verbose, logging.NormalLog, p1)
		bftCert.Add(0, 0, utils.BytesToInt(content.Hash), content.Source, content.Sig)
		bftCertNum.Increment(utils.BytesToInt(content.Hash))
		echoMap.Increment(content.Epoch)
	}
}

func BFTPropose(data []byte, i int) {
	msg := message.ReplicaMessage{
		Mtype:   message.BFT_MBA_PROPOSE,
		Payload: data,
		Source:  id,
		Epoch:   i,
		Hash:    cryptolib.GenHash(data),
	}
	h := cryptolib.GenHash(msg.Payload)
	sig := cryptolib.GenSig(msg.Source, h)
	msg.Sig = sig
	msgBytes, _ := msg.Serialize()
	sender.MACBroadcast(msgBytes, message.BFT_MBA)
}

func StartBFT_MBA_SV_Sonic(mbainstance *sonic.MBAInstance, data []byte) {
	epoch := mbainstance.InnerEpoch.Get()
	if config.ParallelMode() {
		start.Insert(epoch, utils.MakeTimestamp())
	}
	permutation := sonic.GetRandomPermutation(mbainstance, -1*epoch-10)
	curLeader.Insert(epoch, permutation[0]%n)

	// round robin fashion
	//curLeader.Insert(epoch, epoch%n)

	p := fmt.Sprintf("selected node: %d", curLeader.GetValue(epoch))
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)

	//NOTE: fix datahash for testing
	//TODO: append hashchain for sonic message
	datahash, _, _ := bftMap.GetHashChain(curLeader.GetValue(epoch), epoch)

	txCount, _ := bftMap.SumCounts(curLeader.GetValue(epoch), epoch)
	bftMap.UpdatePreviousChosenEpoch(curLeader.GetValue(epoch), epoch+1)
	proposeTxCount.Insert(int(id), epoch, txCount)
	//p1 := fmt.Sprintf("get proposeTxCount: %v, %v, %d", id, epoch, txCount)
	//logging.PrintLog(verbose, logging.NormalLog, p1)

	//log.Printf("datahash: %v", datahash)

	//NOTE: fix datahash for testing
	s := "BFT-test"
	datahash = []byte(s)

	//监听mba-output，并根据output更新bftstatus

	if !config.ParallelMode() {
		MonitorBFTPropose_Sonic(mbainstance, datahash)
		MonitorMBAOuput_Sonic(mbainstance)
	} else {
		go MonitorBFTPropose_Sonic(mbainstance, datahash)
		go MonitorMBAOuput_Sonic(mbainstance)
	}
}

func MonitorBFTPropose_Sonic(mbainstance *sonic.MBAInstance, datahash []byte) {
	epoch := mbainstance.InnerEpoch.Get()
	//ticker := time.NewTicker(time.Duration(config.FetchBroadcastTimer()))
	//for {
	//	select {
	//	case <-ticker.C:
	//		log.Printf("propose received : %t", proposeReceived.GetStatus(epoch))
	//		if !proposeReceived.GetStatus(epoch) {
	//			StartSonic_MBA(mbainstance, 0)
	//			return
	//		}
	//	default:
	log.Printf("propose epoch: %d", epoch)
	if len(datahash) != 0 {
		//mba-propose h(mk)
		StartSonic_MBA(mbainstance, utils.BytesToInt(datahash))
		proposeReceived.Insert(epoch, true)
		//			ticker.Stop()
		return
	}
	//	}
	//	log.Printf("No propose received, waiting for new propose...")
	//	time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	//}
}

func MonitorMBAOuput_Sonic(mbainstance *sonic.MBAInstance) {
	epoch := mbainstance.InnerEpoch.Get()
	for {
		decidevalue := sonic.GetDecidedValue(epoch)
		if decidevalue == -1 {
			time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
			continue
		} else if decidevalue == 0 {
			UpdateBFTStatus_Sonic(mbainstance, curLeader.GetValue(epoch), nil)
			return
		} else {
			go UpdateBFTStatus_Sonic(mbainstance, curLeader.GetValue(epoch), utils.IntToBytes(decidevalue))
			return
		}
	}
}

func StartBFT_SyncHotStuff_Original(mbainstance *synchotstuff.MBAInstance, data []byte) {
	epoch := mbainstance.InnerEpoch.Get()

	if epoch == 0 {
		curLeader.Insert(epoch, 0)
	} else {
		curLeader.Insert(epoch, int(mbainstance.CurLeaderGet()))
	}
	// NOTE: count tx for test
	bftMap.Insert(curLeader.GetValue(epoch), epoch, cryptolib.GenHash(data), batchSize)

	p := fmt.Sprintf("selected node: %d", curLeader.GetValue(epoch))
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)

	txCount, _ := bftMap.SumCounts(curLeader.GetValue(epoch), epoch)
	bftMap.UpdatePreviousChosenEpoch(curLeader.GetValue(epoch), epoch+1)
	proposeTxCount.Insert(int(id), epoch, txCount)
	//log.Printf("datahash: %v", datahash)

	//NOTE: fix datahash for testing
	s := "BFT-test"
	datahash := []byte(s)

	go MonitorBFTPropose_SyncHotStuff_Original(mbainstance, datahash, data)

	//监听mba-output，并根据output更新bftstatus
	MonitorMBAOuput_SyncHotStuff(mbainstance, epoch)
}

func MonitorBFTPropose_SyncHotStuff_Original(mbainstance *synchotstuff.MBAInstance, datahash []byte, data []byte) {
	epoch := mbainstance.InnerEpoch.Get()
	//ticker := time.NewTicker(time.Duration(config.FetchBroadcastTimer()))
	//for {
	//	select {
	//	case <-ticker.C:
	//		log.Printf("propose received : %t", proposeReceived.GetStatus(epoch))
	//		if !proposeReceived.GetStatus(epoch) {
	//			StartSyncHotStuff_Original(mbainstance, 0, nil)
	//			return
	//		}
	//	default:
	log.Printf("propose epoch: %d", epoch)
	if len(datahash) != 0 {
		//mba-propose h(mk)
		StartSyncHotStuff_Original(mbainstance, utils.BytesToInt(datahash), data)
		proposeReceived.Insert(epoch, true)
		//			ticker.Stop()
		return
	}
	//	}
	//	time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	//}
}

/*
func StartBFT_SyncHotStuff(mbainstance *synchotstuff.MBAInstance, data []byte) {
	epoch := mbainstance.InnerEpoch.Get()
	if config.ParallelMode() {
		start.Insert(epoch, utils.MakeTimestamp())
	}

	// round robin fashion
	curLeader.Insert(epoch, epoch%n)

	p := fmt.Sprintf("selected node: %d", curLeader.GetValue(epoch))
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)

	datahash, hashchain, _ := bftMap.GetHashChain(curLeader.GetValue(epoch), epoch)

	var bftcert [][]byte
	if epoch == 0 {
		bftcert = nil
	} else {
		for _, h := range hashchain {
			for {
				if bftCertNum.GetValue(utils.BytesToInt(h)) >= quorum.QuorumSize() {
					break
				}
				time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
			}
			tmpbftcert, _ := bftCert.Serialize(0, 0, utils.BytesToInt(h))
			bftcert = append(bftcert, tmpbftcert)
		}
	}

	txCount, _ := bftMap.SumCounts(curLeader.GetValue(epoch), epoch)
	bftMap.UpdatePreviousChosenEpoch(curLeader.GetValue(epoch), epoch+1)
	proposeTxCount.Insert(int(id), epoch, txCount)
	//log.Printf("datahash: %v", datahash)

	//NOTE: fix datahash for testing
	s := "BFT-test"
	datahash = []byte(s)

	go MonitorBFTPropose_SyncHotStuff(mbainstance, datahash, hashchain, bftcert)
	//go MonitorBFTPropose_SyncHotStuff(mbainstance, datahash)

	//监听mba-output，并根据output更新bftstatus
	MonitorMBAOuput_SyncHotStuff(mbainstance, epoch)
}

// func MonitorBFTPropose_SyncHotStuff(mbainstance *synchotstuff.MBAInstance, datahash []byte) {
func MonitorBFTPropose_SyncHotStuff(mbainstance *synchotstuff.MBAInstance, datahash []byte, hashchain [][]byte, bftcert [][]byte) {
	epoch := mbainstance.InnerEpoch.Get()
	//ticker := time.NewTicker(time.Duration(config.FetchBroadcastTimer()))
	//for {
	//	select {
	//	case <-ticker.C:
	//		log.Printf("propose received : %t", proposeReceived.GetStatus(epoch))
	//		if !proposeReceived.GetStatus(epoch) {
	//			StartSyncHotStuff(mbainstance, 0, hashchain, bftcert)
	//StartSyncHotStuff(mbainstance, 0)
	//			return
	//		}
	//	default:
	log.Printf("propose epoch: %d", epoch)
	if len(datahash) != 0 {
		//mba-propose h(mk)
		StartSyncHotStuff(mbainstance, utils.BytesToInt(datahash), hashchain, bftcert)
		//StartSyncHotStuff(mbainstance, utils.BytesToInt(datahash))
		proposeReceived.Insert(epoch, true)
		//			ticker.Stop()
		return
		//		}
	}
	//	time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	//}
}
*/

func MonitorMBAOuput_SyncHotStuff(mbainstance *synchotstuff.MBAInstance, e int) {
	epoch := mbainstance.InnerEpoch.Get()
	for {
		decidevalue := synchotstuff.GetDecidedValue(epoch)
		if decidevalue == -1 {
			time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
			continue
		} else if decidevalue == 0 {
			UpdateBFTStatus_SyncHotStuff(mbainstance, curLeader.GetValue(epoch), nil)
			return
		} else {
			go UpdateBFTStatus_SyncHotStuff(mbainstance, curLeader.GetValue(epoch), utils.IntToBytes(decidevalue))
			return
		}
	}
}

/*
func StartBFT_MBA_SV_ADDNR(data []byte) {
	epoch := outerEpoch.Get()
	start.Insert(epoch, utils.MakeTimestamp())
	BFTPropose(data)
	time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	//curLeader = 0
	permutation := addnr.GetRandomPermutation(-1*epoch - 10)
	curLeader.Insert(epoch, permutation[0]%n)
	log.Printf("selected leader: %d", curLeader.GetValue(epoch))
	datahash, _ := proposeHash.Get(curLeader.GetValue(epoch))
	//log.Printf("datahash: %v", datahash)
	MonitorBFTPropose_ADDNR(datahash)

	//监听mba-output，并根据output更新bftstatus
	MonitorMBAOuput_ADDNR(epoch)
}

func MonitorBFTPropose_ADDNR(datahash []byte) {
	epoch := outerEpoch.Get()
	ticker := time.NewTicker(time.Duration(config.FetchBroadcastTimer()))
	pEpoch, _ := proposeEpoch.Get(curLeader.GetValue(epoch))
	for {
		select {
		case <-ticker.C:
			log.Printf("propose received : %t", proposeReceived.GetStatus(epoch))
			if !proposeReceived.GetStatus(epoch) {
				StartADDNR_MBA(0)
			}
		default:
			log.Printf("propose epoch: %d, epoch: %d", pEpoch, epoch)
			if pEpoch == epoch {
				//mba-propose h(mk)
				StartADDNR_MBA(utils.BytesToInt(datahash))
				proposeReceived.Insert(epoch, true)
				ticker.Stop()
				return
			}
		}
		time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	}
}

func MonitorMBAOuput_ADDNR(e int) {
	epoch := outerEpoch.Get()
	ticker := time.NewTicker(time.Duration(config.FetchBroadcastTimer()))
	for {
		select {
		case <-ticker.C:
			if epoch == e {
				UpdateBFTStatus(curLeader.GetValue(epoch), nil)
			}
		default:
			//监听mba-output，并根据output更新bftstatus
			decidevalue := addnr.GetDecidedValue(e)
			if decidevalue == 0 {
				continue
			} else if decidevalue == -1 {
				UpdateBFTStatus(curLeader.GetValue(epoch), nil)
				ticker.Stop()
				return
			} else {
				UpdateBFTStatus(curLeader.GetValue(epoch), utils.IntToBytes(decidevalue))
				ticker.Stop()
				return
			}
		}
		time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	}
	//<-ticker.C
}
*/
