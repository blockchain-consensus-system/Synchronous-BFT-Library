/*
Verify whether a replica/client has received matching messages from sufficient number of replicas
*/
package quorum

import (
	"encoding/json"
	"errors"
	"log"
	"sync"
)

// Used for normal operation
var buffer BUFFER   //prepare certificate. Client uses it as reply checker.
var bufferc BUFFER  //commit certificate. Client API uses it as reply checker.
var bufferd BUFFER  //forward certificate.
var cer CERTIFICATE //used for vcbc only. Store the set of signatures
var cer2 CERTIFICATE

var n int
var f int
var quorum int
var squorum int
var half int

type Step int32

const (
	PP Step = 0
	CM Step = 1
	FW Step = 2
)

/*
Clear in-memory data for view changes.
*/
func ClearCer() {
	bufferd.Init()
	bufferc.Init()
	buffer.Init()
	cer.Init()
	cer2.Init()
}

func Add(id int64, hash string, msg []byte, step Step) {
	switch step {
	case PP:
		buffer.InsertValue(hash, id, msg, step)
	case CM:
		bufferc.InsertValue2(hash, id, msg, step)
	case FW:
		bufferd.InsertValue(hash, id, msg, step)
	}
}

func GetBuffercList(key string) []int64 {
	_, exist := bufferc.Buffer[key]
	if exist {
		s := bufferc.Buffer[key]
		return s.SetList()
	} else {
		return []int64{}
	}
}

func CheckQuorum(input string, step Step) bool {
	switch step {
	case PP:
		return buffer.GetLen(input) >= quorum
	case CM:
		return bufferc.GetLen(input) >= quorum
	case FW:
		return bufferd.GetLen(input) >= quorum
	}

	return false
}

func CheckCurNum(input string, step Step) int {
	switch step {
	case PP:
		return buffer.GetLen(input)
	case CM:
		return bufferc.GetLen(input)
	case FW:
		return bufferd.GetLen(input)
	}
	return 0
}

func CheckEqualQuorum(input string, step Step) bool {
	switch step {
	case PP:
		return buffer.GetLen(input) == quorum
	case CM:
		return bufferc.GetLen(input) == quorum
	case FW:
		return bufferd.GetLen(input) == quorum
	}

	return false
}

func CheckSmallQuorum(input string, step Step) bool {
	switch step {
	case PP:
		return buffer.GetLen(input) >= squorum
	case CM:
		return bufferc.GetLen(input) >= squorum
	case FW:
		return bufferd.GetLen(input) >= squorum
	}

	return false
}

func CheckOverSmallQuorum(input string) bool {
	return bufferc.GetLen(input) >= squorum
}

func CheckEqualSmallQuorum(input string) bool {
	return bufferc.GetLen(input) == squorum
}

func ClearBuffer(input string, step Step) {
	switch step {
	case PP:
		buffer.Clear(input)
	case CM:
		bufferc.Clear(input)
	case FW:
		bufferd.Clear(input)
	}
}

func ClearBufferPC(input string) {
	buffer.Clear(input)
	bufferc.Clear(input)
	bufferd.Clear(input)
	cer.Clear(input)
	cer2.Clear(input)
}

func QuorumSize() int {
	return quorum
}

func HalfSize() int {
	return half
}

func SQuorumSize() int {
	return squorum
}

func FSize() int {
	return f
}

func NSize() int {
	return n
}

func SetQuorumSizes(num int) {
	n = num
	f = (n - 1) / 3
	quorum = (n + f + 1) / 2
	if (n+f+1)%2 > 0 {
		quorum += 1
	}
	squorum = f + 1
}

func CheckOverHalf(input string) bool {
	return bufferc.GetLen(input) >= half
}

func CheckHalf(input string) bool {
	return bufferc.GetLen(input) == half
}

func StartQuorum(num int) {

	n = num

	f = (n - 1) / 3
	quorum = (n + f + 1) / 2
	if (n+f+1)%2 > 0 {
		quorum += 1
	}
	squorum = f + 1

	bufferd.Init()
	bufferc.Init()
	buffer.Init()
	cer.Init()
	cer2.Init()
}

func StartMajQuorum(num int) {

	n = num

	f = (n - 1) / 2
	quorum = n - f
	squorum = f + 1
	half = n/2 + 1

	bufferd.Init()
	bufferc.Init()
	buffer.Init()
	cer.Init()
	cer2.Init()
}

type ThresholdSig struct {
	data map[int]map[int]map[int]map[int64][]byte
	sync.RWMutex
	initialized bool
	num         int
}

func (s *ThresholdSig) Init() {
	s.Lock()
	defer s.Unlock()
	if !s.initialized {
		s.data = make(map[int]map[int]map[int]map[int64][]byte)
		s.initialized = true
	}
}

func (s *ThresholdSig) Add(key1, key2, key3 int, key4 int64, value []byte) {
	s.Lock()
	defer s.Unlock()
	if !s.initialized {
		s.Init()
	}
	if _, ok := s.data[key1]; !ok {
		s.data[key1] = make(map[int]map[int]map[int64][]byte)
	}
	if _, ok := s.data[key1][key2]; !ok {
		s.data[key1][key2] = make(map[int]map[int64][]byte)
	}
	if _, ok := s.data[key1][key2][key3]; !ok {
		s.data[key1][key2][key3] = make(map[int64][]byte)
	}
	s.data[key1][key2][key3][key4] = value
}

func (s *ThresholdSig) Serialize(key1, key2, key3 int) ([]byte, error) {
	s.RLock()
	defer s.RUnlock()
	if !s.initialized {
		s.Init()
	}

	if m, ok := s.data[key1][key2][key3]; ok {
		se, err := json.Marshal(m)
		if err != nil {
			log.Printf("ThresholdSig serialization error")
			return nil, err
		}
		return se, nil
	} else {
		log.Printf("not found matching threshold sig")
		var err = errors.New("not found matching threshold sig")
		return nil, err
	}
}

func Deserialize(data []byte) (map[int64][]byte, error) {
	var result map[int64][]byte
	err := json.Unmarshal(data, &result)
	if err != nil {
		log.Printf("ThresholdSig deserialization error")
		return nil, err
	}
	return result, nil
}

func (s *ThresholdSig) EnoughSig(key1, key2, key3 int) bool {
	if len(s.data[key1][key2][key3]) >= QuorumSize() {
		return true
	} else {
		return false
	}
}

/*
type ThresholdSig struct {
	data map[int]map[int]map[int]map[int64][][]byte
	sync.RWMutex
	initialized bool
}

func (s *ThresholdSig) Init() {
	s.Lock()
	defer s.Unlock()
	if !s.initialized {
		s.data = make(map[int]map[int]map[int]map[int64][][]byte)
		s.initialized = true
	}
}

func (s *ThresholdSig) Add(key1 int, key2 int, key3 int, key4 int64, value []byte) {
	s.Lock()
	defer s.Unlock()
	if !s.initialized {
		s.Init()
	}
	if _, ok := s.data[key1]; !ok {
		s.data[key1] = make(map[int]map[int]map[int64][][]byte)
	}
	if _, ok := s.data[key1][key2]; !ok {
		s.data[key1][key2] = make(map[int]map[int64][][]byte)
	}
	if _, ok := s.data[key1][key2][key3]; !ok {
		s.data[key1][key2][key3] = make(map[int64][][]byte)
	}
	if _, ok := s.data[key1][key2][key3][key4]; !ok {
		s.data[key1][key2][key3][key4] = make([][]byte, 0)
	}
	s.data[key1][key2][key3][key4] = append(s.data[key1][key2][key3][key4], value)
}

func (s *ThresholdSig) Serialize() ([]byte, error) {
	s.Lock()
	defer s.Unlock()
	if !s.initialized {
		s.Init()
	}

	for _, m1 := range s.data {
		for _, m2 := range m1 {
			for _, m3 := range m2 {
				if len(m3) >= QuorumSize() {
					se, err := json.Marshal(m3)
					if err != nil {
						log.Printf("ThresholdSig serialization error")
						return nil, err
					} else {
						return se, nil
					}
				}
			}
		}
	}
	log.Printf("not enough matching threshold sig")
	return nil, nil
}

func Deserialize(data []byte) (map[int64][][]byte, error) {
	var result map[int64][][]byte
	err := json.Unmarshal(data, &result)
	if err != nil {
		log.Printf("ThresholdSig deserialization error")
		return nil, err
	}
	return result, nil
}

func (s *ThresholdSig) SerializeAll() []byte {
	s.Lock()
	defer s.Unlock()
	if !s.initialized {
		s.Init()
	}
	se, err := json.Marshal(s.data)
	if err != nil {
		log.Printf("ThresholdSig serialization error")
		return nil
	} else {
		return se
	}
}

func DeserializeAll(data []byte) (*ThresholdSig, error) {
	var s ThresholdSig
	err := json.Unmarshal(data, &s.data)
	if err != nil {
		log.Printf("ThresholdSig deserialization error")
		return nil, err
	} else {
		s.initialized = true
		return &s, nil
	}
}

func (s *ThresholdSig) Clear() {
	s.Lock()
	defer s.Unlock()
	for key, _ := range s.data {
		delete(s.data, key)
	}
}
*/
