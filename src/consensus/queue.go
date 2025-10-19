/*
This file implements the buffer of messages and client requests (as queue).
*/

package consensus

import (
	"asynclib/src/config"
	"asynclib/src/cryptolib"
	pb "asynclib/src/proto/proto/communication"
	"asynclib/src/utils"
	"bytes"
	"log"
	"sync"
)

type Queue struct {
	Q []pb.RawMessage
	R []int64
	sync.RWMutex
}

func (q *Queue) Init() {
	q.Q = []pb.RawMessage{}
}

func (q *Queue) Length() int {
	return len(q.Q)
}

func (q *Queue) Append(item []byte) {
	q.Lock()
	defer q.Unlock()
	q.Q = append(q.Q, pb.RawMessage{Msg: item})
}

func (q *Queue) AppendBatch(items [][]byte) {
	q.Lock()
	defer q.Unlock()
	for i := 0; i < len(items); i++ {
		q.Q = append(q.Q, pb.RawMessage{Msg: items[i]})
	}
}

func (q *Queue) Grab() []pb.RawMessage {
	q.Lock()
	defer q.Unlock()
	return q.Q
}

func (q *Queue) GrabWithMaxLen() []pb.RawMessage {
	q.Lock()
	defer q.Unlock()
	if len(q.Q) > config.MaxBatchSize() {
		return q.Q[:config.MaxBatchSize()]
	}
	return q.Q
}

func (q *Queue) GrabWithMaxLenAndClear() []pb.RawMessage {
	q.Lock()
	defer q.Unlock()
	if len(q.Q) > config.MaxBatchSize() {
		ret := q.Q[:config.MaxBatchSize()]
		q.Q = q.Q[config.MaxBatchSize():]
		return ret
	}
	ret := q.Q
	q.Q = []pb.RawMessage{}
	return ret
}

func (q *Queue) GrabQLen() int {
	q.Lock()
	defer q.Unlock()
	return len(q.Q)
}

func (q *Queue) GrabFirst() (pb.RawMessage, bool) {
	q.Lock()
	defer q.Unlock()
	if len(q.Q) == 0 {
		var empty pb.RawMessage
		return empty, false
	}
	return q.Q[0], true
}

func (q *Queue) FetchFirst() (string, bool) {
	q.Lock()
	defer q.Unlock()
	if (len(q.Q)) == 0 {
		return "", false
	}
	return utils.BytesToString(cryptolib.GenHash(q.Q[0].GetMsg())), true
}

func (q *Queue) Contains(item pb.RawMessage) (int, bool) {
	q.RLock()
	defer q.RUnlock()
	if len(q.Q) == 0 {
		return 0, false
	}
	for i := 0; i < len(q.Q); i++ {
		if bytes.Compare(item.GetMsg(), q.Q[i].GetMsg()) == 0 {
			return i, true
		}
	}
	return 0, false
}

func (q *Queue) RemoveFirst() {
	q.Lock()
	defer q.Unlock()
	if len(q.Q) == 0 {
		return
	}
	q.Q = q.Q[1:]
}

func (q *Queue) Remove(hash string, msgs []pb.RawMessage) {
	q.Lock()
	defer q.Unlock()

	if len(q.Q) == 0 {
		return
	}

	var tmp []pb.RawMessage
	for i := 0; i < len(q.Q); i++ {
		exist := false
		for j := 0; j < len(msgs); j++ {
			item := msgs[j]
			if bytes.Compare(item.GetMsg(), q.Q[i].GetMsg()) == 0 {
				exist = true
			}
		}
		if !exist {
			tmp = append(tmp, q.Q[i])
		}
	}
	q.Q = tmp
}

func (q *Queue) RemoveItem(hash []byte) {
	q.Lock()
	defer q.Unlock()

	if len(q.Q) == 0 {
		return
	}

	var tmp []pb.RawMessage
	for i := 0; i < len(q.Q); i++ {
		exist := false
		if bytes.Compare(hash, cryptolib.GenHash(q.Q[i].GetMsg())) == 0 {
			exist = true
		}
		if !exist {
			tmp = append(tmp, q.Q[i])
		}
	}
	q.Q = tmp
}

func (q *Queue) IsEmpty() bool {
	return len(q.Q) == 0
}

func (q *Queue) Clear() {
	q.Lock()
	defer q.Unlock()
	q.Q = []pb.RawMessage{}
}

func (q *Queue) ClearFraction(size int) {
	q.Lock()
	defer q.Unlock()
	if len(q.Q) > size {
		q.Q = q.Q[size:]
	} else {
		q.Q = []pb.RawMessage{}
	}
}

func (q *Queue) PrintQueue() {
	for i := 0; i < len(q.Q); i++ {
		log.Println("Number %d: %s", i, q.Q[i].GetMsg())
	}
}

type QueueMap struct {
	queues map[int]*Queue
	sync.RWMutex
}

func (qm *QueueMap) Init() {
	qm.Lock()
	defer qm.Unlock()
	qm.queues = make(map[int]*Queue)
}

func (qm *QueueMap) getQueue(key int) *Queue {
	qm.RLock()
	queue, exists := qm.queues[key]
	qm.RUnlock()
	if !exists {
		qm.Lock()
		queue = &Queue{}
		queue.Init()
		qm.queues[key] = queue
		qm.Unlock()
	}
	return queue
}

func (qm *QueueMap) Length(key int) int {
	return qm.getQueue(key).Length()
}

func (qm *QueueMap) Append(key int, item []byte) {
	qm.getQueue(key).Append(item)
}

func (qm *QueueMap) AppendBatch(key int, items [][]byte) {
	qm.getQueue(key).AppendBatch(items)
}

func (qm *QueueMap) AddQueue(key int, messages []pb.RawMessage) {
	qm.Lock()
	defer qm.Unlock()
	queue := &Queue{Q: messages}
	qm.queues[key] = queue
}

func (qm *QueueMap) Grab(key int) []pb.RawMessage {
	return qm.getQueue(key).Grab()
}

func (qm *QueueMap) GrabWithMaxLen(key int) []pb.RawMessage {
	return qm.getQueue(key).GrabWithMaxLen()
}

func (qm *QueueMap) GrabWithMaxLenAndClear(key int) []pb.RawMessage {
	return qm.getQueue(key).GrabWithMaxLenAndClear()
}

func (qm *QueueMap) GrabQLen(key int) int {
	return qm.getQueue(key).GrabQLen()
}

func (qm *QueueMap) GrabFirst(key int) (pb.RawMessage, bool) {
	return qm.getQueue(key).GrabFirst()
}

func (qm *QueueMap) FetchFirst(key int) (string, bool) {
	return qm.getQueue(key).FetchFirst()
}

func (qm *QueueMap) Contains(key int, item pb.RawMessage) (int, bool) {
	return qm.getQueue(key).Contains(item)
}

func (qm *QueueMap) RemoveFirst(key int) {
	qm.getQueue(key).RemoveFirst()
}

func (qm *QueueMap) Remove(key int, hash string, msgs []pb.RawMessage) {
	qm.getQueue(key).Remove(hash, msgs)
}

func (qm *QueueMap) RemoveItem(key int, hash []byte) {
	qm.getQueue(key).RemoveItem(hash)
}

func (qm *QueueMap) IsEmpty(key int) bool {
	return qm.getQueue(key).IsEmpty()
}

func (qm *QueueMap) Clear(key int) {
	qm.getQueue(key).Clear()
}

func (qm *QueueMap) ClearFraction(key int, size int) {
	qm.getQueue(key).ClearFraction(size)
}

func (qm *QueueMap) PrintQueue(key int) {
	qm.getQueue(key).PrintQueue()
}

type BFTProposeMessageQueue struct {
	elements [][]byte
	sync.RWMutex
}

// 初始化队列
func (q *BFTProposeMessageQueue) Init() {
	q.Lock()
	defer q.Unlock()
	q.elements = [][]byte{}
}

// 入队列
func (q *BFTProposeMessageQueue) Enqueue(data []byte) {
	q.Lock()
	defer q.Unlock()
	q.elements = append(q.elements, data)
}

// 出队列并获取第一个元素
func (q *BFTProposeMessageQueue) Dequeue() ([]byte, bool) {
	q.Lock()
	defer q.Unlock()
	if len(q.elements) == 0 {
		return nil, false
	}
	data := q.elements[0]
	q.elements = q.elements[1:]
	return data, true
}

// 检查队列是否为空
func (q *BFTProposeMessageQueue) IsEmpty() bool {
	q.RLock()
	defer q.RUnlock()
	return len(q.elements) == 0
}

type BFTProposeMessageQueueMap struct {
	data map[int]*BFTProposeMessageQueue
	sync.RWMutex
}

// 初始化 QueueMap
func (qm *BFTProposeMessageQueueMap) Init() {
	qm.Lock()
	defer qm.Unlock()
	qm.data = make(map[int]*BFTProposeMessageQueue)
}

// 插入键和值到指定队列
func (qm *BFTProposeMessageQueueMap) Insert(queueKey int, data []byte) {
	qm.Lock()
	defer qm.Unlock()
	queue, exist := qm.data[queueKey]
	if !exist {
		queue = &BFTProposeMessageQueue{}
		queue.Init()
		qm.data[queueKey] = queue
	}
	queue.Enqueue(data)
}

// 获取并移除指定队列中的第一个元素的值
func (qm *BFTProposeMessageQueueMap) GetVal(queueKey int) ([]byte, bool) {
	qm.RLock()
	defer qm.RUnlock()
	queue, exist := qm.data[queueKey]
	if !exist || queue.IsEmpty() {
		return nil, false
	}
	data, ok := queue.Dequeue()
	if !ok {
		return nil, false
	}
	return data, true
}
