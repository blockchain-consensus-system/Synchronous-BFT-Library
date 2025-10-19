package consensus

import (
	"asynclib/src/communication/sender"
	"asynclib/src/config"
	"asynclib/src/cryptolib"
	"asynclib/src/message"
	"asynclib/src/syncba/addnr"
	sba "asynclib/src/syncba/sonic"
	"asynclib/src/syncba/synchotstuff"
	"asynclib/src/utils"
	"log"
	"sync"
)

type ConsensusType int

const (
	Sonic                        ConsensusType = 15
	ADDNR                        ConsensusType = 16
	Sonic_MBA                    ConsensusType = 25
	ADDNR_MBA                    ConsensusType = 26
	SyncHotStuff_MBA             ConsensusType = 27
	BFT_MBA_SV_Sonic             ConsensusType = 35
	SyncHotStuff_Original        ConsensusType = 36
	SyncHotStuff_Original_Rotate ConsensusType = 37
	//BFT_MBA_SyncHotStuff          ConsensusType = 38
	//BFT_MBA_SyncHotStuff_Election ConsensusType = 39
)

type RbcType int

const (
	RBC   RbcType = 0
	ECRBC RbcType = 1
)

func StartProcessing(data []byte) {
	switch consensus {
	case Sonic:
		var mbainstance sba.MBAInstance
		sba.InitParametersForMBAInstance(&mbainstance)
		sba.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartSonic(&mbainstance)
	case ADDNR:
		addnr.InitParametersForEpoch(outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartADDNR()
	case Sonic_MBA:
		var mbainstance sba.MBAInstance
		sba.InitParametersForMBAInstance(&mbainstance)
		sba.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartSonic_MBA(&mbainstance, -100)
	case ADDNR_MBA:
		addnr.InitParametersForEpoch(outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartADDNR_MBA(-100)
	case SyncHotStuff_MBA:
		var mbainstance synchotstuff.MBAInstance
		synchotstuff.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		//StartSyncHotStuff(&mbainstance, -100, nil, nil)
		StartSyncHotStuff_Original(&mbainstance, -100, nil)
	case BFT_MBA_SV_Sonic:
		var mbainstance sba.MBAInstance
		sba.InitParametersForMBAInstance(&mbainstance)
		sba.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartBFT_MBA_SV_Sonic(&mbainstance, data)
		//case BFT_MBA_SV_ADDNR:
		//	addnr.InitParametersForEpoch(outerEpoch.Get(), GetInstanceIDsOfEpoch())
		//	StartBFT_MBA_SV_ADDNR(data)
	case SyncHotStuff_Original:
		var mbainstance synchotstuff.MBAInstance
		synchotstuff.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartBFT_SyncHotStuff_Original(&mbainstance, data)
	case SyncHotStuff_Original_Rotate:
		var mbainstance synchotstuff.MBAInstance
		synchotstuff.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
		StartBFT_SyncHotStuff_Original(&mbainstance, data)
		/*case BFT_MBA_SyncHotStuff:
			var mbainstance synchotstuff.MBAInstance
			synchotstuff.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
			StartBFT_SyncHotStuff(&mbainstance, data)
		case BFT_MBA_SyncHotStuff_Election:
			var mbainstance synchotstuff.MBAInstance
			synchotstuff.InitParametersForEpoch(&mbainstance, outerEpoch.Get(), GetInstanceIDsOfEpoch())
			StartBFT_SyncHotStuff(&mbainstance, data)*/
	}
	EnterNextEpoch()
}

func GetInstanceID(input int) int {
	return input + n*outerEpoch.Get()
}

func GetIndexFromInstanceID(input int, e int) int {
	return input - n*e
}

func GetInstanceIDsOfEpoch() []int {
	var output []int
	for i := 0; i < len(members); i++ {
		output = append(output, GetInstanceID(members[i]))
	}
	return output
}

func StartHandler(rid string) {
	id, errs = utils.StringToInt64(rid)

	if errs != nil {
		log.Printf("[Error] Replica id %v is not valid. Double check the configuration file", id)
		return
	}
	iid, _ = utils.StringToInt(rid)

	config.LoadConfig()
	cryptolib.StartCrypto(id, config.CryptoOption())
	consensus = ConsensusType(config.Consensus())
	rbcType = RbcType(config.RBCType())

	n = config.FetchNumReplicas()
	curStatus.Init()
	outerEpoch.Init()
	queue.Init()
	queueMap.Init()
	verbose = config.FetchVerbose()
	sleepTimerValue = config.FetchSleepTimer()
	echoMap.Init()

	nodes := config.FetchNodes()
	for i := 0; i < len(nodes); i++ {
		nid, _ := utils.StringToInt(nodes[i])
		members = append(members, nid)
	}

	log.Printf("sleeptimer value %v", sleepTimerValue)
	switch consensus {
	case Sonic:
		log.Printf("running Sonic-BA")
		sba.InitBA(id, n, verbose, members, sleepTimerValue)
	case ADDNR:
		log.Printf("running ADDNR")
		addnr.InitMBA(id, n, verbose, members, sleepTimerValue)
	case Sonic_MBA:
		log.Printf("running Sonic-MBA")
		sba.InitMBA(id, n, verbose, members, sleepTimerValue)
	case ADDNR_MBA:
		log.Printf("running ADDNR-MBA")
		addnr.InitMBA(id, n, verbose, members, sleepTimerValue)
	case SyncHotStuff_MBA:
		log.Printf("running SyncHotStuff-MBA")
		synchotstuff.InitMBA(id, n, verbose, members, sleepTimerValue)
	case BFT_MBA_SV_Sonic:
		log.Printf("running BFT-MBA-SV with Sonic-MBA")
		InitBFTStatus()
		sba.InitMBA(id, n, verbose, members, sleepTimerValue)
		//case BFT_MBA_SV_ADDNR:
		//	log.Printf("running BFT-MBA-SV with ADDNR-MBA")
		//	InitBFTStatus()
		//	addnr.InitMBA(id, n, verbose, members, sleepTimerValue)
	case SyncHotStuff_Original:
		log.Printf("running SyncHotStuff-Original")
		InitBFTStatus()
		synchotstuff.InitMBA(id, n, verbose, members, sleepTimerValue)
	case SyncHotStuff_Original_Rotate:
		log.Printf("running SyncHotStuff-Original-Rotate")
		InitBFTStatus()
		synchotstuff.InitMBA(id, n, verbose, members, sleepTimerValue)
	/*case BFT_MBA_SyncHotStuff:
		log.Printf("running BFT-MBA-SV with SyncHotStuff")
		InitBFTStatus()
		synchotstuff.InitMBA(id, n, verbose, members, sleepTimerValue)
	case BFT_MBA_SyncHotStuff_Election:
		log.Printf("running BFT-MBA-SV with SyncHotStuff-Election")
		InitBFTStatus()
		synchotstuff.InitMBA(id, n, verbose, members, sleepTimerValue)*/
	default:
		log.Fatalf("Consensus type not supported")
	}

	sender.StartSender(rid)

	sender.MACBroadcast([]byte{0}, message.SYNC)

	if config.ParallelMode() {
		go RequestMonitorParallel()
	} else if config.PipelineMode() {
		go RequestMonitorPipeline()
	} else {
		go RequestMonitor()
	}
}

type QueueHead struct {
	Head string
	sync.RWMutex
}

func (c *QueueHead) Set(head string) {
	c.Lock()
	defer c.Unlock()
	c.Head = head
}

func (c *QueueHead) Get() string {
	c.RLock()
	defer c.RUnlock()
	return c.Head
}

type CurStatus struct {
	enum Status
	sync.RWMutex
}

type Status int

const (
	READY      Status = 0
	PROCESSING Status = 1
)

func (c *CurStatus) Set(status Status) {
	c.Lock()
	defer c.Unlock()
	c.enum = status
}

func (c *CurStatus) Init() {
	c.Lock()
	defer c.Unlock()
	c.enum = READY
}

func (c *CurStatus) Get() Status {
	c.RLock()
	defer c.RUnlock()
	return c.enum
}

type CurStatusMap struct {
	data map[int]*CurStatus
	sync.RWMutex
}

// 初始化 CurStatusMap
func (m *CurStatusMap) Init() {
	m.Lock()
	defer m.Unlock()
	m.data = make(map[int]*CurStatus)
}

// 添加或更新一个 CurStatus
func (m *CurStatusMap) SetStatus(key int, status Status) {
	m.Lock()
	defer m.Unlock()
	curStatus, exist := m.data[key]
	if !exist {
		curStatus = &CurStatus{}
		curStatus.Init()
		m.data[key] = curStatus
	}
	curStatus.Set(status)
}

// 获取一个 CurStatus
func (m *CurStatusMap) GetStatus(key int) (Status, bool) {
	m.RLock()
	defer m.RUnlock()
	curStatus, exist := m.data[key]
	if !exist {
		return READY, false
	}
	return curStatus.Get(), true
}

// 删除一个 CurStatus
func (m *CurStatusMap) DeleteStatus(key int) {
	m.Lock()
	defer m.Unlock()
	delete(m.data, key)
}

// 检查是否包含某个键
func (m *CurStatusMap) Contains(key int) bool {
	m.RLock()
	defer m.RUnlock()
	_, exist := m.data[key]
	return exist
}

type HashInfo struct {
	hash  []byte
	count int
}

type SourceInfo struct {
	previousChosenEpoch int
	epochToHashMap      map[int]HashInfo
	sync.RWMutex
}

func (si *SourceInfo) Init() {
	si.Lock()
	defer si.Unlock()
	si.previousChosenEpoch = 0
	si.epochToHashMap = make(map[int]HashInfo)
}

type SourceInfoMap struct {
	data map[int]*SourceInfo
	sync.RWMutex
}

func (sim *SourceInfoMap) Init() {
	sim.Lock()
	defer sim.Unlock()
	sim.data = make(map[int]*SourceInfo)
}

func (sim *SourceInfoMap) Insert(source int, epoch int, hash []byte, count int) {
	sim.Lock()
	defer sim.Unlock()
	sourceInfo, exist := sim.data[source]
	if !exist {
		sourceInfo = &SourceInfo{}
		sourceInfo.Init()
		sim.data[source] = sourceInfo
	}
	sourceInfo.Lock()
	defer sourceInfo.Unlock()
	sourceInfo.epochToHashMap[epoch] = HashInfo{hash, count}
}

func (sim *SourceInfoMap) UpdatePreviousChosenEpoch(source int, epoch int) {
	sim.Lock()
	defer sim.Unlock()
	sourceInfo, exist := sim.data[source]
	if !exist {
		sourceInfo = &SourceInfo{}
		sourceInfo.Init()
		sim.data[source] = sourceInfo
	}
	sourceInfo.Lock()
	defer sourceInfo.Unlock()
	sourceInfo.previousChosenEpoch = epoch
}

func (sim *SourceInfoMap) GetHash(source int, epoch int) ([]byte, bool) {
	sim.RLock()
	defer sim.RUnlock()
	sourceInfo, exist := sim.data[source]
	if !exist {
		return nil, false
	}
	sourceInfo.RLock()
	defer sourceInfo.RUnlock()
	hashInfo, exist := sourceInfo.epochToHashMap[epoch]
	if !exist {
		return nil, false
	}
	return hashInfo.hash, true
}

func (sim *SourceInfoMap) GetPreviousChosenEpoch(source int) (int, bool) {
	sim.RLock()
	defer sim.RUnlock()
	sourceInfo, exist := sim.data[source]
	if !exist {
		return 0, false
	}
	sourceInfo.RLock()
	defer sourceInfo.RUnlock()
	return sourceInfo.previousChosenEpoch, true
}

func (sim *SourceInfoMap) GetHashChain(source int, epochNow int) ([]byte, [][]byte, bool) {
	sim.RLock()
	defer sim.RUnlock()
	sourceInfo, exist := sim.data[source]
	if !exist {
		return nil, nil, false
	}
	sourceInfo.RLock()
	defer sourceInfo.RUnlock()
	startEpoch := sourceInfo.previousChosenEpoch

	if startEpoch > epochNow {
		return []byte{}, nil, false
	}

	var currentHash []byte
	var hashes [][]byte
	exist = false

	for epoch := startEpoch; epoch <= epochNow; epoch++ {
		hashInfo, hashExist := sourceInfo.epochToHashMap[epoch]
		if !hashExist {
			continue
		}
		if currentHash == nil {
			currentHash = hashInfo.hash
		} else {
			currentHash = append(currentHash, hashInfo.hash...)
			currentHash = cryptolib.GenHash(currentHash)
		}
		hashes = append(hashes, hashInfo.hash)
		exist = true
	}

	return currentHash, hashes, exist
}

func (sim *SourceInfoMap) SumCounts(source int, epochNow int) (int, bool) {
	sim.RLock()
	defer sim.RUnlock()
	sourceInfo, exist := sim.data[source]
	if !exist {
		return 0, false
	}
	sourceInfo.RLock()
	defer sourceInfo.RUnlock()
	startEpoch := sourceInfo.previousChosenEpoch

	if startEpoch > epochNow {
		return 0, false
	}

	totalCount := 0

	for epoch := startEpoch; epoch <= epochNow; epoch++ {
		hashInfo, hashExist := sourceInfo.epochToHashMap[epoch]
		if hashExist {
			totalCount += hashInfo.count
		}
	}

	return totalCount, true
}

type HashSigsMap struct {
	data map[int]map[string][]struct {
		source int
		sig    []byte
	}
	sync.RWMutex
}

func (hsm *HashSigsMap) Init() {
	hsm.Lock()
	defer hsm.Unlock()
	hsm.data = make(map[int]map[string][]struct {
		source int
		sig    []byte
	})
}

func (hsm *HashSigsMap) Insert(epoch int, hash []byte, source int, sig []byte) {
	hsm.Lock()
	defer hsm.Unlock()
	hashStr := string(hash)
	if _, exists := hsm.data[epoch]; !exists {
		hsm.data[epoch] = make(map[string][]struct {
			source int
			sig    []byte
		})
	}
	hsm.data[epoch][hashStr] = append(hsm.data[epoch][hashStr], struct {
		source int
		sig    []byte
	}{source, sig})
}

func (hsm *HashSigsMap) Get(epoch int, hash []byte) ([]int, [][]byte, bool) {
	hsm.RLock()
	defer hsm.RUnlock()
	hashStr := string(hash)
	if epochMap, exists := hsm.data[epoch]; exists {
		if infoList, exists := epochMap[hashStr]; exists {
			sources := make([]int, len(infoList))
			sigs := make([][]byte, len(infoList))
			for i, info := range infoList {
				sources[i] = info.source
				sigs[i] = info.sig
			}
			return sources, sigs, true
		}
	}
	return nil, nil, false
}
