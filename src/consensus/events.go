package consensus

import (
	//"encoding/json"

	"asynclib/src/config"
	"asynclib/src/logging"
	"asynclib/src/message"

	//"asynclib/src/proto/proto/communication"
	"asynclib/src/quorum"
	"asynclib/src/utils"
	"fmt"
	"log"
	"time"

	"github.com/vmihailenco/msgpack"
)

var verbose bool //verbose level
var id int64     //id of server
var iid int      //id in type int, start a RBC using it to instanceid
var errs error

var queue Queue // cached client requests
var queueMap QueueMap
var queueHead QueueHead // hash of the request that is in the fist place of the queue
var sleepTimerValue int // sleeptimer for the while loop that continues to monitor the queue or the request status
var consensus ConsensusType
var rbcType RbcType
var n int
var members []int
var t1 int64

var batchSize int
var requestSize int

var broadcastNum int
var consensusNum int
var finishConsensusNum int

var echoMap utils.IntIntMap

var globalstart int64
var globalfinish int64

var dataForConsensus utils.IntByteMap

func ExitEpoch() {
	t2 := utils.MakeTimestamp()
	if (t2 - t1) == 0 {
		log.Printf("Latancy is zero!")
		return
	}
	if outputSize.Get() == 0 {
		log.Printf("Finish zero instacne!")
		return
	}
	log.Printf("*****epoch %v ends with %v, output size %v, latency %v ms, throughput %d, tps %d", outerEpoch.Get(), output.Len(), outputSize.Get(), t2-t1, int64(outputSize.Get()*batchSize*1000)/(t2-t1), int64(quorum.QuorumSize()*batchSize*1000)/(t2-t1))
	p := fmt.Sprintf("%v %v %v %v %v %v %v", quorum.FSize(), batchSize, int64(outputSize.Get()*batchSize*1000)/(t2-t1), int64(quorum.QuorumSize()*batchSize*1000)/(t2-t1), t2-t1, requestSize, outputSize.Get())
	logging.PrintLog(true, logging.EvaluationLog, p)

}

func CaptureRBCLat() {
	t3 := utils.MakeTimestamp()
	if (t3 - t1) == 0 {
		log.Printf("Latancy is zero!")
		return
	}
	log.Printf("*****RBC phase ends with %v ms", t3-t1)

}

func CaptureLastRBCLat() {
	t3 := utils.MakeTimestamp()
	if (t3 - t1) == 0 {
		log.Printf("Latancy is zero!")
		return
	}
	log.Printf("*****Final RBC phase ends with %v ms", t3-t1)

}

func MaliciousBehavior() {
	if config.MaliciousNode() && config.MaliciousMode() == 1 && config.MaliciousNID(id) {
		for {
			time.Sleep(1000000000 * time.Millisecond)
		}
	}
}

func SyncStart() {
	syncFlag := !config.SyncStartMode()
	for !syncFlag {
		if !queue.IsEmpty() {
			// synchronizing server
			syncStartTime := time.Now().Unix()
			syncFinishTime := syncStartTime + 60 - syncStartTime%60 + 60
			log.Printf("Server synchronization starts at %v, ends at %v", syncStartTime, syncFinishTime)
			for {
				nowTime := time.Now().Unix()
				if nowTime >= syncFinishTime {
					log.Printf("Server synchronization finished...")
					syncFlag = true
					break
				}
				//log.Printf("now time %v", nowTime)
				time.Sleep(time.Second)
			}
		} else {
			time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
		}
	}
}

func StartBroadcast() {
	for {
		if !queue.IsEmpty() {
			//p := fmt.Sprintf("BroadcastNum %v", broadcastNum)
			//logging.PrintLog(verbose, logging.NormalLog, p)
			//log.Printf(p)

			//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
			oldbroadcastNum := broadcastNum
			//for {
			//	if broadcastNum > finishConsensusNum+5 {
			//		time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
			//	} else {
			//		break
			//	}
			//}
			broadcastNum += 1
			batch := queue.GrabWithMaxLenAndClear()
			queueMap.AddQueue(oldbroadcastNum, batch)
			batchSize = len(batch)
			log.Printf("Handling batch requests with len %v\n", batchSize)
			rops := message.RawOPS{
				OPS: batch,
			}
			data, err := rops.Serialize()
			if err != nil {
				continue
			}
			BFTPropose(data, oldbroadcastNum)
			log.Printf("Proposal sent")
		}
		time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
	}
}

func StartMeasurement() {
	for epoch := 0; epoch < 1000000000; {
		time.Sleep(time.Duration(10*sleepTimerValue) * time.Millisecond)
		globalfinish = utils.MakeTimestamp()
		tmp_proposeTxCount := proposeTxCount.DeepCopy()
		txCount := 0
		for ; epoch < outerEpoch.Get(); epoch++ {
			txCount += tmp_proposeTxCount.GetValue(int(id), epoch)
		}
		p := fmt.Sprintf("*****throughput measurement: tx count %v, latency %v ms, tps %f", txCount, globalfinish-globalstart, float64(txCount)/(float64(globalfinish-globalstart)/1000))
		log.Printf(p)
		logging.PrintLog(true, logging.EvaluationLog, p)
		globalstart = globalfinish
	}
}

func RequestMonitorParallel() {
	p := fmt.Sprintf("Parallel mode")
	logging.PrintLog(verbose, logging.NormalLog, p)
	logging.PrintLog(true, logging.EvaluationLog, p)
	log.Printf(p)
	MaliciousBehavior()
	SyncStart()
	globalstart = utils.MakeTimestamp()
	if consensus == BFT_MBA_SV_Sonic && config.ParallelMode() {
		go StartMeasurement()
	}
	if consensus == BFT_MBA_SV_Sonic {
		go StartBroadcast()
	}
	if consensus == BFT_MBA_SV_Sonic {
		for {
			//status, _ := curStatus.GetStatus(outerEpoch.Get())
			//if status == READY && !queue.IsEmpty() {
			for {
				if echoMap.GetValue(consensusNum) >= quorum.QuorumSize() {
					break
				}
				time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
			}
			if !queueMap.IsEmpty(consensusNum) {
				curStatus.SetStatus(outerEpoch.Get(), PROCESSING)
				//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
				oldconsensusNum := consensusNum
				consensusNum += 1
				batch := queueMap.GrabWithMaxLenAndClear(oldconsensusNum)
				batchSize = len(batch)
				rops := message.RawOPS{
					OPS: batch,
				}
				data, err := rops.Serialize()
				if err != nil {
					log.Printf("Error in serializing request: %v", err)
					continue
				}
				StartProcessing(data)
			}
			time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
		}
	} else {
		for {
			if !queue.IsEmpty() {
				start.Insert(consensusNum, utils.MakeTimestamp())
				curStatus.SetStatus(outerEpoch.Get(), PROCESSING)
				batch := queue.GrabWithMaxLenAndClear()
				batchSize = len(batch)
				rops := message.RawOPS{
					OPS: batch,
				}
				data, err := rops.Serialize()
				if err != nil {
					log.Printf("Error in serializing request: %v", err)
					continue
				}
				consensusNum += 1
				StartProcessing(data)
			}
			time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
		}
	}
}

func BroadcastRound() {
	//log.Printf("consensusNum %v", consensusNum)
	start.Insert(consensusNum, utils.MakeTimestamp())
	//log.Printf("start %v", utils.MakeTimestamp())
	//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	batch := queue.GrabWithMaxLenAndClear()
	batchSize = len(batch)
	log.Printf("Handling batch requests with len %v\n", batchSize)
	rops := message.RawOPS{
		OPS: batch,
	}
	data, err := rops.Serialize()
	if err != nil {
		return
	}
	BFTPropose(data, consensusNum)
	log.Printf("Proposal sent")
	//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
	for {
		if echoMap.GetValue(consensusNum) >= quorum.QuorumSize() {
			break
		}
		time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
	}
	dataForConsensus.Insert(consensusNum, data)
	//log.Printf("end %v", utils.MakeTimestamp())
}

func RequestMonitorPipeline() {
	p := fmt.Sprintf("Pipeline mode")
	logging.PrintLog(verbose, logging.NormalLog, p)
	logging.PrintLog(true, logging.EvaluationLog, p)
	log.Printf(p)
	dataForConsensus.Init()
	MaliciousBehavior()
	SyncStart()
	if consensus == BFT_MBA_SV_Sonic {
		for {
			if !queue.IsEmpty() {
				BroadcastRound()
				break
			}
			time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
		}
	}
	for {
		if !queue.IsEmpty() {
			if consensus == BFT_MBA_SV_Sonic {
				//status, _ := curStatus.GetStatus(outerEpoch.Get())
				//if status == READY && !queue.IsEmpty() {
				curStatus.SetStatus(outerEpoch.Get(), PROCESSING)
				consensusNum += 1
				startPipeline.Insert(consensusNum-1, utils.MakeTimestamp())
				go BroadcastRound()
				StartProcessing(dataForConsensus.GetValue(consensusNum))
				for {
					_, exist := dataForConsensus.Get(consensusNum)
					if exist {
						break
					}
					time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
				}
				finishPipeline.Insert(consensusNum-1, utils.MakeTimestamp())
			} else {
				start.Insert(consensusNum, utils.MakeTimestamp())
				curStatus.SetStatus(outerEpoch.Get(), PROCESSING)
				batch := queue.GrabWithMaxLenAndClear()
				batchSize = len(batch)
				rops := message.RawOPS{
					OPS: batch,
				}
				data, err := rops.Serialize()
				if err != nil {
					log.Printf("Error in serializing request: %v", err)
					continue
				}
				consensusNum += 1
				StartProcessing(data)
			}
		} else {
			time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
		}
	}
}

func RequestMonitor() {
	p := fmt.Sprintf("Sequencial mode")
	logging.PrintLog(verbose, logging.NormalLog, p)
	logging.PrintLog(true, logging.EvaluationLog, p)
	log.Printf(p)
	MaliciousBehavior()
	SyncStart()
	for {
		if !queue.IsEmpty() {
			if consensus == BFT_MBA_SV_Sonic {
				start.Insert(consensusNum, utils.MakeTimestamp())
				//time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)
				batch := queue.GrabWithMaxLenAndClear()
				batchSize = len(batch)
				log.Printf("Handling batch requests with len %v\n", batchSize)
				rops := message.RawOPS{
					OPS: batch,
				}
				data, err := rops.Serialize()
				if err != nil {
					continue
				}
				BFTPropose(data, consensusNum)
				log.Printf("Proposal sent")
				time.Sleep(time.Duration(sleepTimerValue) * time.Millisecond)

				//status, _ := curStatus.GetStatus(outerEpoch.Get())
				//if status == READY && !queue.IsEmpty() {
				for {
					if echoMap.GetValue(consensusNum) >= quorum.QuorumSize() {
						break
					}
					time.Sleep(time.Duration(sleepTimerValue/10) * time.Millisecond)
				}
				curStatus.SetStatus(outerEpoch.Get(), PROCESSING)
				consensusNum += 1
				StartProcessing(data)
			} else {
				start.Insert(consensusNum, utils.MakeTimestamp())
				curStatus.SetStatus(outerEpoch.Get(), PROCESSING)
				batch := queue.GrabWithMaxLenAndClear()
				batchSize = len(batch)
				rops := message.RawOPS{
					OPS: batch,
				}
				data, err := rops.Serialize()
				if err != nil {
					log.Printf("Error in serializing request: %v", err)
					continue
				}
				consensusNum += 1
				StartProcessing(data)
			}
		} else {
			time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
		}
	}
}

func HandleRequest(request []byte, hash string) {
	//log.Printf("Handling request")
	//rawMessage := message.DeserializeMessageWithSignature(request)
	//m := message.DeserializeClientRequest(rawMessage.Msg)

	/*if !cryptolib.VerifySig(m.ID, rawMessage.Msg, rawMessage.Sig) {
		log.Printf("[Authentication Error] The signature of client request has not been verified.")
		return
	}*/
	//log.Printf("Receive len %v op %v\n",len(request),m.OP)
	batchSize = 1
	requestSize = len(request)
	//queue.Append(request)
	queue.Append(request)
}

func HandleBatchRequest(requests []byte) {
	requestArr := DeserializeRequests(requests)
	//var hashes []string
	Len := len(requestArr)
	//log.Printf("Handling batch requests with len %v\n",Len)
	//for i:=0;i<Len;i++{
	//	hashes = append(hashes,string(cryptolib.GenHash(requestArr[i])))
	//}
	//for i:=0;i<Len;i++{
	//	HandleRequest(requestArr[i],hashes[i])
	//}
	/*for i:=0;i<Len;i++{
		rawMessage := message.DeserializeMessageWithSignature(requestArr[i])
		m := message.DeserializeClientRequest(rawMessage.Msg)

		if !cryptolib.VerifySig(m.ID, rawMessage.Msg, rawMessage.Sig) {
			log.Printf("[Authentication Error] The signature of client logout request has not been verified.")
			return
		}
	}*/
	batchSize = Len
	requestSize = len(requestArr[0])
	//queue.AppendBatch(requestArr)
	queue.AppendBatch(requestArr)
}

func DeserializeRequests(input []byte) [][]byte {
	var requestArr [][]byte
	msgpack.Unmarshal(input, &requestArr)
	return requestArr
}
