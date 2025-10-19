package consensus

import (
	"asynclib/src/config"
	"asynclib/src/logging"
	"asynclib/src/quorum"
	"asynclib/src/syncba/sonic"
	"asynclib/src/syncba/synchotstuff"
	"asynclib/src/utils"
	"fmt"
	"log"
	"time"
)

var outerEpoch utils.IntValue //epoch number
var curStatus CurStatusMap
var output utils.ByteSet //output set

var outputCount utils.IntValue //number of decide 0 or 1
var outputSize utils.IntValue  //number of decide 1

var bftMap SourceInfoMap
var bftCert quorum.ThresholdSig
var bftCertNum utils.IntIntMap

var proposeTxCount utils.IntIntIntMap
var proposeReceived utils.IntBoolMap //记录是否收到leader发送的propose情况
var mbaDecided utils.IntBoolMap      //记录mba是否decided

var curLeader utils.IntIntMap //当前leader
var start utils.IntInt64Map
var finish utils.IntInt64Map
var startPipeline utils.IntInt64Map
var finishPipeline utils.IntInt64Map

func InitStatus(n int) {
	output = *utils.NewByteSet()
	outputCount.Init()
	outputSize.Init()
	//epoch.Increment()
	log.Printf("Starting epoch %v", outerEpoch.Get())
	p := fmt.Sprintf("*************Starting epoch %v************", outerEpoch.Get())
	logging.PrintLog(verbose, logging.NormalLog, p)
}

func InitBFTStatus() {
	outerEpoch.Init()
	proposeTxCount.Init()
	proposeReceived.Init()
	mbaDecided.Init()
	curLeader.Init()
	start.Init()
	finish.Init()
	startPipeline.Init()
	finishPipeline.Init()
	bftMap.Init()
	bftCert.Init()
	bftCertNum.Init()
	//epoch.Increment()
	log.Printf("*************Starting epoch %v************", outerEpoch.Get())
	p := fmt.Sprintf("*************Starting epoch %v************", outerEpoch.Get())
	logging.PrintLog(verbose, logging.NormalLog, p)
}

func UpdateBFTStatus_Sonic(mbainstance *sonic.MBAInstance, leader int, hash []byte) {
	epoch := mbainstance.InnerEpoch.Get()
	finish.Insert(epoch, utils.MakeTimestamp())
	log.Printf("selected node %v, hash : %v", leader, utils.BytesToInt(hash))
	if hash == nil {
		log.Printf("nil hash")
		p := fmt.Sprintf("*****epoch %v ends with %v, tx count %v, latency %v ms, tps %d", epoch, leader, 0, finish.GetValue(epoch)-start.GetValue(epoch), 0)
		log.Printf(p)
		logging.PrintLog(true, logging.EvaluationLog, p)
	} else {
		txCount, _ := proposeTxCount.Get(int(id), epoch)
		var p string
		if config.PipelineMode() {
			for {
				_, exist := finishPipeline.Get(epoch)
				if exist {
					break
				}
				time.Sleep(time.Duration(sleepTimerValue/100) * time.Millisecond)
			}
			p = fmt.Sprintf("*****epoch %v ends with %v, tx count %v, latency %v ms, tps %f (consensus time %v ms)", epoch, leader, txCount, finish.GetValue(epoch)-start.GetValue(epoch), float64(txCount)/(float64(finishPipeline.GetValue(epoch)-startPipeline.GetValue(epoch))/1000), finishPipeline.GetValue(epoch)-startPipeline.GetValue(epoch))
		} else {
			p = fmt.Sprintf("*****epoch %v ends with %v, tx count %v, latency %v ms, tps %f", epoch, leader, txCount, finish.GetValue(epoch)-start.GetValue(epoch), float64(txCount)/(float64(finish.GetValue(epoch)-start.GetValue(epoch))/1000))
		}

		log.Printf(p)
		//log.Printf("start time %v, finish time %v", start.GetValue(epoch), finish.GetValue(epoch))
		logging.PrintLog(true, logging.EvaluationLog, p)
	}
	finishConsensusNum++
	//proposeReceived.Insert(epoch, false)
	//mbaDecided.Insert(epoch, false)
}

func UpdateBFTStatus_SyncHotStuff(mbainstance *synchotstuff.MBAInstance, leader int, hash []byte) {
	epoch := mbainstance.InnerEpoch.Get()
	finish.Insert(epoch, utils.MakeTimestamp())
	log.Printf("selected node %v, hash : %v", leader, utils.BytesToInt(hash))
	if hash == nil {
		log.Printf("nil hash")
		p := fmt.Sprintf("*****epoch %v ends with %v, tx count %v, latency %v ms, tps %d", epoch, leader, 0, finish.GetValue(epoch)-start.GetValue(epoch), 0)
		log.Printf(p)
		logging.PrintLog(true, logging.EvaluationLog, p)
	} else {
		txCount, _ := proposeTxCount.Get(int(id), epoch)
		p := fmt.Sprintf("*****epoch %v ends with %v, tx count %v, latency %v ms, tps %f", epoch, leader, txCount, finish.GetValue(epoch)-start.GetValue(epoch), float64(txCount)/(float64(finish.GetValue(epoch)-start.GetValue(epoch))/1000))
		log.Printf(p)
		//log.Printf("start time %v, finish time %v", start.GetValue(epoch), finish.GetValue(epoch))
		logging.PrintLog(true, logging.EvaluationLog, p)
	}
	finishConsensusNum++
	//proposeReceived.Insert(epoch, false)
	//mbaDecided.Insert(epoch, false)
}

func EnterNextEpoch() {
	newepoch := outerEpoch.Increment()
	//start.Insert(newepoch, utils.MakeTimestamp())
	p := fmt.Sprintf("*************Starting epoch %v************", newepoch)
	logging.PrintLog(verbose, logging.NormalLog, p)
	log.Printf(p)
	curStatus.SetStatus(newepoch, READY)
}
