package utils

import (
	"bytes"
	"log"
	"sync"
)

type IntVec struct {
	m map[int][]int
	sync.RWMutex
}

func (s *IntVec) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int][]int)
}

func (s *IntVec) Insert(key int, value []int) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *IntVec) Get(key int) []int {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key]
	}
	return nil
}

type StringBoolMap struct {
	m map[string]bool
	sync.RWMutex
}

func (s *StringBoolMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[string]bool)
}

func (s *StringBoolMap) Delete(key string) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.m[key]
	if exist {
		delete(s.m, key)
	}
}

func (s *StringBoolMap) Get(key string) (bool, bool) {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key], true
	}
	return false, false
}

func (s *StringBoolMap) Insert(key string, value bool) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *StringBoolMap) GetAll() map[string]bool {
	return s.m
}

func (s *StringBoolMap) StringBoolMapList() []string {
	s.Lock()
	defer s.Unlock()
	list := []string{}
	for item := range s.m {
		list = append(list, item)
	}
	return list
}

func (s *StringBoolMap) SetValue(tagSet []string) {
	for _, v := range tagSet {
		s.Insert(v, true)
	}
}

func (s *StringBoolMap) IsTrue(item string) bool {
	s.RLock()
	defer s.RUnlock()
	if s.m[item] == true {
		return true
	}
	return false
}

func (s *StringBoolMap) GetAllAndInit() map[string]bool {
	s.Lock()
	defer s.Unlock()
	defer func() {
		s.m = make(map[string]bool)
	}()
	return s.m
}

type StringIntMap struct {
	m map[string]int
	sync.RWMutex
}

func (s *StringIntMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[string]int)
}

func (s *StringIntMap) Get(key string) (int, bool) {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key], true
	}
	return 0, false
}

func (s *StringIntMap) GetAll() map[string]int {
	return s.m
}

func (s *StringIntMap) Insert(key string, value int) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *StringIntMap) Delete(key string) {
	_, exist := s.Get(key)
	if exist {
		s.Lock()
		defer s.Unlock()
		delete(s.m, key)
	}

}

type IntSetMap struct {
	m map[int]IntSet
	sync.RWMutex
}

func (s *IntSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]IntSet)
}

func (s *IntSetMap) Insert(key int, value int) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.m[key]
	if !exist {
		ns := *NewIntSet()
		ns.AddItem(value)
		s.m[key] = ns
	}
	if es.Len() == 0 {
		es = *NewIntSet()
	}
	es.AddItem(value)
	s.m[key] = es
}

func (s *IntSetMap) Contains(key int, value int) bool {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return false
	}
	return es.IsTrue(value)
}

func (s *IntSetMap) Get(key int) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		var empty []int
		return empty
	}
	return es.IntSetList()
}

func (s *IntSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntSetMap) GetLen(key int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return 0
	}
	return es.Len()
}

func (s *IntSetMap) GetLenAndVal(key int) (int, int) {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return 0, 0
	}
	return es.Len(), es.IntSetList()[0]
}

func (s *IntSetMap) GetCount(key int, value int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return 0
	}
	return es.GetCount(value)
}

type IntSetMap_N struct {
	m map[int]IntSet_N
}

func (s *IntSetMap_N) Init() {
	s.m = make(map[int]IntSet_N)
}

func (s *IntSetMap_N) Insert(key int, value int) {
	es, exist := s.m[key]
	if !exist {
		ns := *NewIntSet_N()
		ns.AddItem(value)
		s.m[key] = ns
		return
	}
	if es.Len() == 0 {
		es = *NewIntSet_N()
	}
	es.AddItem(value)
	s.m[key] = es
}

func (s *IntSetMap_N) Contains(key int, value int) bool {
	es, exist := s.m[key]
	if !exist {
		return false
	}
	return es.IsTrue(value)
}

func (s *IntSetMap_N) Get(key int) []int {
	es, exist := s.m[key]
	if !exist {
		var empty []int
		return empty
	}
	return es.IntSetList()
}

func (s *IntSetMap_N) Delete(key int) {
	delete(s.m, key)
}

func (s *IntSetMap_N) GetLen(key int) int {
	es, exist := s.m[key]
	if !exist {
		return 0
	}
	return es.Len()
}

func (s *IntSetMap_N) GetLenAndVal(key int) (int, int) {
	es, exist := s.m[key]
	if !exist {
		return 0, 0
	}
	return es.Len(), es.IntSetList()[0]
}

func (s *IntSetMap_N) GetCount(key int, value int) int {
	es, exist := s.m[key]
	if !exist {
		return 0
	}
	return es.GetCount(value)
}

type IntDoubleSetMap struct {
	m map[int]Set
	q map[int]Set
	sync.RWMutex
}

func (s *IntDoubleSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]Set)
	s.q = make(map[int]Set)
}

func (s *IntDoubleSetMap) Insert(key int, input int, value int64) {
	s.Lock()
	defer s.Unlock()
	switch input {
	case 0:
		es, exist := s.m[key]
		if !exist {
			ns := *NewSet()
			ns.AddItem(value)
			s.m[key] = ns
		}
		if es.Len() == 0 {
			es = *NewSet()
		}
		es.AddItem(value)
		s.m[key] = es
	case 1:
		es, exist := s.q[key]
		if !exist {
			ns := *NewSet()
			ns.AddItem(value)
			s.q[key] = ns
		}
		if es.Len() == 0 {
			es = *NewSet()
		}
		es.AddItem(value)
		s.q[key] = es
	}
}

func (s *IntDoubleSetMap) GetCount(key int, input int) int {
	s.RLock()
	defer s.RUnlock()
	switch input {
	case 0:
		es, exist := s.m[key]
		if !exist {
			return 0
		}
		return es.Len()
	case 1:
		es, exist := s.q[key]
		if !exist {
			return 0
		}
		return es.Len()
	}
	return 0
}

func (s *IntDoubleSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
	delete(s.q, key)
}

type IntIntDoubleSetMap struct {
	m map[int]IntDoubleSetMap
	sync.RWMutex
}

func (s *IntIntDoubleSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]IntDoubleSetMap)
}

func (s *IntIntDoubleSetMap) Insert(index int, rindex int, input int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exi := s.m[index]
	if !exi {
		var newtmp IntDoubleSetMap
		newtmp.Init()
		newtmp.Insert(rindex, input, value)
		s.m[index] = newtmp
		return
	}
	es.Insert(rindex, input, value)
	s.m[index] = es
}

func (s *IntIntDoubleSetMap) GetCount(index int, rindex int, input int) int {
	s.RLock()
	defer s.RUnlock()
	es, exi := s.m[index]
	if !exi {
		return 0
	}
	return es.GetCount(rindex, input)
}

func (s *IntIntDoubleSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

type IntInt64SetMap struct {
	m map[int]Set
	sync.RWMutex
}

func (s *IntInt64SetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]Set)
}

func (s *IntInt64SetMap) Insert(key int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.m[key]
	if !exist {
		ns := *NewSet()
		ns.AddItem(value)
		s.m[key] = ns
	}
	if es.Len() == 0 {
		es = *NewSet()
	}
	es.AddItem(value)
	s.m[key] = es
}

func (s *IntInt64SetMap) Contains(key int, value int64) bool {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return false
	}
	return es.HasItem(value)
}

func (s *IntInt64SetMap) Get(key int) []int64 {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		var empty []int64
		return empty
	}
	return es.SetList()
}

func (s *IntInt64SetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntInt64SetMap) GetLen(key int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return 0
	}
	return es.Len()
}

type IntInt64SetMap_N struct {
	m map[int]Set_N
	sync.RWMutex
}

func (s *IntInt64SetMap_N) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]Set_N)
}

func (s *IntInt64SetMap_N) Insert(key int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.m[key]
	if !exist {
		ns := *NewSet_N()
		ns.AddItem(value)
		s.m[key] = ns
	}
	if es.Len() == 0 {
		es = *NewSet_N()
	}
	es.AddItem(value)
	s.m[key] = es
}

func (s *IntInt64SetMap_N) Contains(key int, value int64) bool {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return false
	}
	return es.HasItem(value)
}

func (s *IntInt64SetMap_N) Get(key int) []int64 {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		var empty []int64
		return empty
	}
	return es.SetList()
}

func (s *IntInt64SetMap_N) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntInt64SetMap_N) GetLen(key int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[key]
	if !exist {
		return 0
	}
	return es.Len()
}

type IntBoolMap struct {
	m     map[int]bool
	count IntSet
	sync.RWMutex
}

func (s *IntBoolMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]bool)
	s.count = *NewIntSet()
}

func (s *IntBoolMap) Get(key int) (bool, bool) {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key], true
	}
	return false, false
}

func (s *IntBoolMap) GetStatus(key int) bool {
	s.RLock()
	defer s.RUnlock()
	v, exist := s.m[key]
	if exist {
		return v
	}
	return false
}

func (s *IntBoolMap) GetAll() map[int]bool {
	s.RLock()
	defer s.RUnlock()
	item := make(map[int]bool)
	for key, val := range s.m {
		item[key] = val
	}
	return item
}

func (s *IntBoolMap) Insert(key int, value bool) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
	s.count.AddItem(key)
}

func (s *IntBoolMap) GetCount() int {
	s.RLock()
	defer s.RUnlock()
	return s.count.Len()
}

func (s *IntBoolMap) GetLen() int {
	s.RLock()
	defer s.RUnlock()
	return len(s.m)
}

func (s *IntBoolMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.m[key]
	if exist {
		delete(s.m, key)
		s.count.RemoveItem(key)
	}
}

type IntIntMap struct {
	m map[int]int
	sync.RWMutex
}

func (s *IntIntMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]int)
}

func (s *IntIntMap) Get(key int) (int, bool) {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key], true
	}
	return 0, false
}

func (s *IntIntMap) GetValue(key int) int {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key]
	}
	return 0
}

func (s *IntIntMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntIntMap) GetAll() map[int]int {
	return s.m
}

func (s *IntIntMap) Insert(key int, value int) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *IntIntMap) Increment(key int) int {
	s.Lock()
	defer s.Unlock()
	v, exist := s.m[key]
	if !exist {
		s.m[key] = 1
		return 1
	}
	v = v + 1
	s.m[key] = v
	return v
}

func (s *IntIntMap) Set(key int, v int) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = v
}

func (s *IntIntMap) IsExist(key int, v int) bool {
	s.RLock()
	defer s.RUnlock()
	tmp, exi := s.m[key]
	if !exi {
		return false
	}
	return tmp == v
}

type IntIntIntMap struct {
	m map[int]*IntIntMap
	sync.RWMutex
}

func (s *IntIntIntMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]*IntIntMap)
}

func (s *IntIntIntMap) Get(outerKey int, innerKey int) (int, bool) {
	s.RLock()
	defer s.RUnlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		return 0, false
	}
	return innerMap.Get(innerKey)
}

func (s *IntIntIntMap) GetValue(outerKey int, innerKey int) int {
	s.RLock()
	defer s.RUnlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		return 0
	}
	return innerMap.GetValue(innerKey)
}

func (s *IntIntIntMap) GetEnoughValue(outerKey int, num int) []int {
	s.RLock()
	defer s.RUnlock()

	innerMap, exist := s.m[outerKey]
	if !exist {
		return nil
	}

	innerMap.RLock()
	defer innerMap.RUnlock()

	var result []int
	for key, value := range innerMap.m {
		if value >= num {
			result = append(result, key)
		}
	}
	return result
}

func (s *IntIntIntMap) Delete(outerKey int, innerKey int) {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if exist {
		innerMap.Delete(innerKey)
	}
}

func (s *IntIntIntMap) Insert(outerKey int, innerKey int, value int) {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		innerMap = &IntIntMap{}
		innerMap.Init()
		s.m[outerKey] = innerMap
	}
	innerMap.Insert(innerKey, value)
}

func (s *IntIntIntMap) Increment(outerKey int, innerKey int) int {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		innerMap = &IntIntMap{}
		innerMap.Init()
		s.m[outerKey] = innerMap
	}
	return innerMap.Increment(innerKey)
}

func (s *IntIntIntMap) Set(outerKey int, innerKey int, value int) {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		innerMap = &IntIntMap{}
		innerMap.Init()
		s.m[outerKey] = innerMap
	}
	innerMap.Set(innerKey, value)
}

func (s *IntIntIntMap) IsExist(outerKey int, innerKey int, value int) bool {
	s.RLock()
	defer s.RUnlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		return false
	}
	return innerMap.IsExist(innerKey, value)
}

func (s *IntIntIntMap) GetAll() map[int]*IntIntMap {
	s.RLock()
	defer s.RUnlock()
	return s.m
}

func (s *IntIntIntMap) DeepCopy() *IntIntIntMap {
	s.RLock()
	defer s.RUnlock()

	// 创建一个新的 IntIntIntMap
	newMap := &IntIntIntMap{}
	newMap.Init()

	// 对外层 map 进行深拷贝
	for outerKey, innerMap := range s.m {
		// 创建新的 IntIntMap
		newInnerMap := &IntIntMap{}
		innerMap.RLock()
		newInnerMap.m = make(map[int]int, len(innerMap.m))
		for key, value := range innerMap.m {
			newInnerMap.m[key] = value
		}
		innerMap.RUnlock()

		// 将深拷贝的 IntIntMap 放入新的 IntIntIntMap
		newMap.m[outerKey] = newInnerMap
	}

	return newMap
}

type IntIntInt64Map struct {
	m map[int]*IntInt64Map
	sync.RWMutex
}

func (s *IntIntInt64Map) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]*IntInt64Map)
}

func (s *IntIntInt64Map) Get(outerKey int, innerKey int) (int64, bool) {
	s.RLock()
	defer s.RUnlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		return 0, false
	}
	return innerMap.Get(innerKey)
}

func (s *IntIntInt64Map) GetValue(outerKey int, innerKey int) int64 {
	s.RLock()
	defer s.RUnlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		return 0
	}
	return innerMap.GetValue(innerKey)
}

func (s *IntIntInt64Map) Delete(outerKey int, innerKey int) {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if exist {
		innerMap.Delete(innerKey)
	}
}

func (s *IntIntInt64Map) Insert(outerKey int, innerKey int, value int64) {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		innerMap = &IntInt64Map{}
		innerMap.Init()
		s.m[outerKey] = innerMap
	}
	innerMap.Insert(innerKey, value)
}

func (s *IntIntInt64Map) Increment(outerKey int, innerKey int) int64 {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		innerMap = &IntInt64Map{}
		innerMap.Init()
		s.m[outerKey] = innerMap
	}
	return innerMap.Increment(innerKey)
}

func (s *IntIntInt64Map) Set(outerKey int, innerKey int, value int64) {
	s.Lock()
	defer s.Unlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		innerMap = &IntInt64Map{}
		innerMap.Init()
		s.m[outerKey] = innerMap
	}
	innerMap.Set(innerKey, value)
}

func (s *IntIntInt64Map) IsExist(outerKey int, innerKey int, value int64) bool {
	s.RLock()
	defer s.RUnlock()
	innerMap, exist := s.m[outerKey]
	if !exist {
		return false
	}
	return innerMap.IsExist(innerKey, value)
}

func (s *IntIntInt64Map) GetAll() map[int]*IntInt64Map {
	s.RLock()
	defer s.RUnlock()
	return s.m
}

type IntInt64Map struct {
	m map[int]int64
	sync.RWMutex
}

func (s *IntInt64Map) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]int64)
}

func (s *IntInt64Map) Get(key int) (int64, bool) {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key], true
	}
	return 0, false
}

func (s *IntInt64Map) GetValue(key int) int64 {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key]
	}
	return 0
}

func (s *IntInt64Map) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntInt64Map) GetAll() map[int]int64 {
	return s.m
}

func (s *IntInt64Map) Insert(key int, value int64) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *IntInt64Map) Increment(key int) int64 {
	s.Lock()
	defer s.Unlock()
	v, exist := s.m[key]
	if !exist {
		s.m[key] = 1
		return 1
	}
	v = v + 1
	s.m[key] = v
	return v
}

func (s *IntInt64Map) Set(key int, v int64) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = v
}

func (s *IntInt64Map) IsExist(key int, v int64) bool {
	s.RLock()
	defer s.RUnlock()
	tmp, exi := s.m[key]
	if !exi {
		return false
	}
	return tmp == v
}

type IntBytesMapArr struct {
	msg []IntBytesMap
	sync.RWMutex
}

func (s *IntBytesMapArr) Init(n int) {
	s.Lock()
	defer s.Unlock()
	for i := 0; i < n; i++ {
		var tmp IntBytesMap
		tmp.Init()
		s.msg = append(s.msg, tmp)
	}
}

func (s *IntBytesMapArr) Get(index int) *IntBytesMap {
	s.RLock()
	defer s.RUnlock()
	if index >= len(s.msg) {
		var tmp IntBytesMap
		return &tmp
	}
	return &s.msg[index]
}

func (s *IntBytesMapArr) Insert(index int, input *IntBytesMap) {
	s.Lock()
	defer s.Unlock()
	if index >= len(s.msg) {
		return
	}
	s.msg[index] = *input
}

func (s *IntBytesMapArr) InsertValue(index int, rindex int, msg []byte) {
	s.Lock()
	defer s.Unlock()
	if index >= len(s.msg) {
		return
	}
	tmp := s.msg[index]
	tmp.Insert(rindex, msg)
	s.msg[index] = tmp
}

func (s *IntBytesMapArr) GetAndClear(index int, rindex int) [][]byte {
	s.Lock()
	defer s.Unlock()
	if index >= len(s.msg) {
		var tmpresult [][]byte
		return tmpresult
	}
	tmp := s.msg[index]
	msgs, _ := tmp.GetAndClear(rindex)
	s.msg[index] = tmp
	return msgs
}

type IntIntBytesMapArr struct {
	msg map[int]IntBytesMap
	sync.RWMutex
}

func (s *IntIntBytesMapArr) Init(n int) {
	s.Lock()
	defer s.Unlock()
	s.msg = make(map[int]IntBytesMap)
}

func (s *IntIntBytesMapArr) Get(index int) *IntBytesMap {
	s.RLock()
	defer s.RUnlock()
	data, exi := s.msg[index]
	if !exi {
		var tmp IntBytesMap
		return &tmp
	}
	return &data
}

func (s *IntIntBytesMapArr) Insert(index int, input *IntBytesMap) {
	s.Lock()
	defer s.Unlock()
	s.msg[index] = *input
}

func (s *IntIntBytesMapArr) InsertValue(index int, rindex int, msg []byte) {
	s.Lock()
	defer s.Unlock()

	tmp, exi := s.msg[index]
	if !exi {
		var newtmp IntBytesMap
		newtmp.Init()
		newtmp.Insert(rindex, msg)
		s.msg[index] = newtmp
		return
	}
	tmp.Insert(rindex, msg)
	s.msg[index] = tmp
}

func (s *IntIntBytesMapArr) GetAndClear(index int, rindex int) [][]byte {
	s.Lock()
	defer s.Unlock()

	tmp, exi := s.msg[index]
	if !exi {
		var tmpresult [][]byte
		return tmpresult
	}
	msgs, _ := tmp.GetAndClear(rindex)
	s.msg[index] = tmp
	return msgs
}

func (s *IntIntBytesMapArr) InsertValueAndInt(index int, rindex int, value []byte, intval int64) {
	s.Lock()
	defer s.Unlock()

	tmp, exi := s.msg[index]
	if !exi {
		var newtmp IntBytesMap
		newtmp.Init()
		newtmp.InsertValueAndInt(rindex, value, intval)
		s.msg[index] = newtmp
		return
	}
	tmp.InsertValueAndInt(rindex, value, intval)
	s.msg[index] = tmp
}

func (s *IntIntBytesMapArr) GetAllValue(index int, rindex int) ([]int64, [][]byte) {
	s.RLock()
	defer s.RUnlock()

	tmp, exi := s.msg[index]
	if !exi {
		var tmpresult1 []int64
		var tmpresult2 [][]byte
		return tmpresult1, tmpresult2
	}
	return tmp.GetAllValue(rindex)
}

type IntIntMapArr struct {
	msg map[int]IntIntMap
	sync.RWMutex
}

func (s *IntIntMapArr) Init() {
	s.Lock()
	defer s.Unlock()
	s.msg = make(map[int]IntIntMap)
}

func (s *IntIntMapArr) Get(index int) *IntIntMap {
	s.RLock()
	defer s.RUnlock()
	data, exi := s.msg[index]
	if !exi {
		var tmp IntIntMap
		return &tmp
	}
	return &data
}

func (s *IntIntMapArr) Insert(index int, input *IntIntMap) {
	s.Lock()
	defer s.Unlock()
	s.msg[index] = *input
}

func (s *IntIntMapArr) InsertValue(index int, rindex int, msg int) {
	s.Lock()
	defer s.Unlock()

	tmp, exi := s.msg[index]
	if !exi {
		var newtmp IntIntMap
		newtmp.Init()
		newtmp.Insert(rindex, msg)
		s.msg[index] = newtmp
		return
	}
	tmp.Insert(rindex, msg)
	s.msg[index] = tmp
}

func (s *IntIntMapArr) GetValue(index int, rindex int) int {
	s.RLock()
	defer s.RUnlock()

	tmp, exi := s.msg[index]
	if !exi {
		return -1
	}
	v, e := tmp.Get(rindex)
	if !e {
		return -1
	}
	return v
}

func (s *IntIntMapArr) Contains(key int, key1 int, value int) bool {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.msg[key]
	if !exist {
		return false
	}

	return es.IsExist(key1, value)
}

type IntBytesMap struct {
	m map[int][][]byte
	v map[int][]int64
	c map[int]int
	sync.RWMutex
}

func (s *IntBytesMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int][][]byte)
	s.v = make(map[int][]int64)
	s.c = make(map[int]int)
}

func (s *IntBytesMap) InitKey(initkey int, maxkey int, size int) {
	s.Lock()
	defer s.Unlock()
	tmp := make([][]byte, size)
	for i := 0; i < size; i++ {
		tmp[i] = make([]byte, size)
	}
	for i := initkey; i < maxkey; i++ {
		s.m[i] = tmp
	}
}

func (s *IntBytesMap) Get(key int) ([][]byte, bool) {
	s.RLock()
	defer s.RUnlock()
	v, exist := s.m[key]
	if exist {
		return v, true
	}
	var emptybytes [][]byte
	return emptybytes, false
}

func (s *IntBytesMap) GetByIndex(key int, idx int) []byte {
	s.RLock()
	defer s.RUnlock()
	v, exist := s.m[key]
	if !exist || len(v) < idx {
		return nil
	}
	return v[idx]
}

func (s *IntBytesMap) SetValue(key int, value [][]byte) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *IntBytesMap) GetLen(key int) int {
	s.RLock()
	defer s.RUnlock()
	v, exist := s.m[key]
	if exist {
		return 0
	}
	return len(v)
}

func (s *IntBytesMap) GetAndClear(key int) ([][]byte, bool) {
	s.Lock()
	defer s.Unlock()
	var emptybytes [][]byte
	v, exist := s.m[key]
	if exist {
		delete(s.m, key)
		return v, true
	}
	return emptybytes, false
}

func (s *IntBytesMap) Remove(key int, value []byte) {
	s.Lock()
	defer s.Unlock()
	val, exist := s.m[key]
	if !exist {
		return
	}
	newval := val
	for i := 0; i < len(val); i++ {
		if bytes.Compare(val[i], value) != 0 {
			newval = append(newval, val[i])
		}
	}
	s.m[key] = newval
}

func (s *IntBytesMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.m[key]
	if exist {
		delete(s.m, key)
	}
	_, exist = s.v[key]
	if exist {
		delete(s.v, key)
	}
}

func (s *IntBytesMap) Insert(key int, value []byte) {
	s.Lock()
	defer s.Unlock()
	val, exist := s.m[key]
	if !exist {
		var v [][]byte
		v = append(v, value)
		s.m[key] = v
		return
	}
	val = append(val, value)
	s.m[key] = val
}

func (s *IntBytesMap) InsertValue(key int, idx int, value []byte) {
	s.Lock()
	defer s.Unlock()
	val, exist := s.m[key]
	if !exist {
		log.Printf("lenval %v %v", len(val), idx)
		if len(val) <= idx {

			for i := 0; i < idx-len(val)+1; i++ {
				val = append(val, nil)
			}
			log.Printf("lenval %v", len(val))
			val[idx] = value
		} else {
			val[idx] = value
		}

		s.m[key] = val
		s.c[key] = 1
		return
	}
	if len(val) < idx {
		return
	}
	if value != nil {
		s.c[key] += 1
	}
	val[idx] = value
	s.m[key] = val
}

func (s *IntBytesMap) GetCount(key int) int {
	s.RLock()
	defer s.RUnlock()
	val, _ := s.c[key]
	return val
}

func (s *IntBytesMap) GetAllValue(key int) ([]int64, [][]byte) {
	s.RLock()
	defer s.RUnlock()
	var output1 []int64
	var output2 [][]byte

	v, exist := s.m[key]
	intv, exist1 := s.v[key]
	if exist {
		output2 = v
	}
	if exist1 {
		output1 = intv
	}

	return output1, output2
}

func (s *IntBytesMap) InsertValueAndInt(key int, value []byte, intval int64) {
	s.Lock()
	defer s.Unlock()
	val, exist := s.m[key]
	intv, exist2 := s.v[key]
	if !exist {
		var val [][]byte
		val = append(val, value)
		s.m[key] = val
	} else {
		val = append(val, value)
		s.m[key] = val
	}

	if !exist2 {
		var val []int64
		val = append(val, intval)
		s.v[key] = val
	} else {
		intv = append(intv, intval)
		s.v[key] = intv
	}
}

type IntIntBytesMap struct {
	m map[int]*IntBytesMap
	sync.RWMutex
}

func (s *IntIntBytesMap) Init() {
	s.m = make(map[int]*IntBytesMap)
}

func (s *IntIntBytesMap) InitKey(key int) {
	s.Lock()
	defer s.Unlock()
	if _, exists := s.m[key]; !exists {
		ibm := &IntBytesMap{}
		ibm.Init()
		s.m[key] = ibm
	}
}

func (s *IntIntBytesMap) InitSubKey(outerKey int, innerKey int, size int) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		tmp := make([][]byte, size)
		for i := 0; i < size; i++ {
			tmp[i] = make([]byte, size)
		}
		ibm.m[innerKey] = tmp
	}
}

func (s *IntIntBytesMap) Get(outerKey int, innerKey int) ([][]byte, bool) {
	s.RLock()
	defer s.RUnlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		v, exist := ibm.m[innerKey]
		return v, exist
	}
	return nil, false
}

func (s *IntIntBytesMap) GetByIndex(outerKey int, innerKey int, idx int) []byte {
	s.RLock()
	defer s.RUnlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		v, exist := ibm.m[innerKey]
		if exist && len(v) > idx {
			return v[idx]
		}
	}
	return nil
}

func (s *IntIntBytesMap) SetValue(outerKey int, innerKey int, value [][]byte) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		ibm.m[innerKey] = value
	}
}

func (s *IntIntBytesMap) GetLen(outerKey int, innerKey int) int {
	s.RLock()
	defer s.RUnlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		if v, exist := ibm.m[innerKey]; exist {
			return len(v)
		}
	}
	return 0
}

func (s *IntIntBytesMap) GetAndClear(outerKey int, innerKey int) ([][]byte, bool) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		if v, exist := ibm.m[innerKey]; exist {
			delete(ibm.m, innerKey)
			return v, true
		}
	}
	return nil, false
}

func (s *IntIntBytesMap) Remove(outerKey int, innerKey int, value []byte) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		if val, exist := ibm.m[innerKey]; exist {
			newval := [][]byte{}
			for i := 0; i < len(val); i++ {
				if bytes.Compare(val[i], value) != 0 {
					newval = append(newval, val[i])
				}
			}
			ibm.m[innerKey] = newval
		}
	}
}

func (s *IntIntBytesMap) Delete(outerKey int, innerKey int) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		delete(ibm.m, innerKey)
	}
}

func (s *IntIntBytesMap) Insert(outerKey int, innerKey int, value []byte) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		if val, exist := ibm.m[innerKey]; exist {
			ibm.m[innerKey] = append(val, value)
		} else {
			ibm.m[innerKey] = [][]byte{value}
		}
	}
}

func (s *IntIntBytesMap) InsertValue(outerKey int, innerKey int, idx int, value []byte) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		if val, exist := ibm.m[innerKey]; exist {
			if len(val) <= idx {
				for i := len(val); i <= idx; i++ {
					val = append(val, nil)
				}
			}
			val[idx] = value
			ibm.m[innerKey] = val
			ibm.c[innerKey]++
		} else {
			newval := make([][]byte, idx+1)
			newval[idx] = value
			ibm.m[innerKey] = newval
			ibm.c[innerKey] = 1
		}
	}
}

func (s *IntIntBytesMap) GetCount(outerKey int, innerKey int) int {
	s.RLock()
	defer s.RUnlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		return ibm.c[innerKey]
	}
	return 0
}

func (s *IntIntBytesMap) GetAllValue(outerKey int, innerKey int) ([]int64, [][]byte) {
	s.RLock()
	defer s.RUnlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		return ibm.v[innerKey], ibm.m[innerKey]
	}
	return nil, nil
}

func (s *IntIntBytesMap) InsertValueAndInt(outerKey int, innerKey int, value []byte, intval int64) {
	s.Lock()
	defer s.Unlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		if val, exist := ibm.m[innerKey]; exist {
			ibm.m[innerKey] = append(val, value)
		} else {
			ibm.m[innerKey] = [][]byte{value}
		}
		if intv, exist := ibm.v[innerKey]; exist {
			ibm.v[innerKey] = append(intv, intval)
		} else {
			ibm.v[innerKey] = []int64{intval}
		}
	}
}

func (s *IntIntBytesMap) GetMapCount(outerKey int) int {
	s.RLock()
	defer s.RUnlock()
	if ibm, exists := s.m[outerKey]; exists {
		ibm.Lock()
		defer ibm.Unlock()
		return len(ibm.m)
	}
	return 0
}

type IntByteMap struct {
	m map[int][]byte
	sync.RWMutex
}

func (s *IntByteMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int][]byte)
}

func (s *IntByteMap) Get(key int) ([]byte, bool) {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key], true
	}
	return []byte(""), false
}

func (s *IntByteMap) GetValue(key int) []byte {
	s.RLock()
	defer s.RUnlock()
	_, exist := s.m[key]
	if exist {
		return s.m[key]
	}
	return nil
}

func (s *IntByteMap) GetAll() map[int][]byte {
	return s.m
}

func (s *IntByteMap) Insert(key int, value []byte) {
	s.Lock()
	defer s.Unlock()
	s.m[key] = value
}

func (s *IntByteMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.m[key]
	if exist {
		delete(s.m, key)
	}
}

type IntIntByteMap struct {
	m map[int]*IntByteMap
	sync.RWMutex
}

func (s *IntIntByteMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]*IntByteMap)
}

func (s *IntIntByteMap) GetMap(key int) (*IntByteMap, bool) {
	s.RLock()
	defer s.RUnlock()
	value, exist := s.m[key]
	return value, exist
}

func (s *IntIntByteMap) InsertMap(key int) {
	s.Lock()
	defer s.Unlock()
	if _, exist := s.m[key]; !exist {
		s.m[key] = &IntByteMap{}
		s.m[key].Init()
	}
}

func (s *IntIntByteMap) DeleteMap(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntIntByteMap) Insert(key1, key2 int, value []byte) {
	s.Lock()
	defer s.Unlock()
	if _, exist := s.m[key1]; !exist {
		s.m[key1] = &IntByteMap{}
		s.m[key1].Init()
	}
	s.m[key1].Insert(key2, value)
}

func (s *IntIntByteMap) Get(key1, key2 int) ([]byte, bool) {
	s.RLock()
	defer s.RUnlock()
	if m, exist := s.m[key1]; exist {
		return m.Get(key2)
	}
	return nil, false
}

func (s *IntIntByteMap) Delete(key1, key2 int) {
	s.Lock()
	defer s.Unlock()
	if m, exist := s.m[key1]; exist {
		m.Delete(key2)
	}
}

type IntIntSetMap struct {
	m map[int]IntSetMap_N
	sync.RWMutex
}

func (s *IntIntSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]IntSetMap_N)
}

func (s *IntIntSetMap) Get(index int) *IntSetMap_N {
	s.RLock()
	defer s.RUnlock()
	data, exi := s.m[index]
	if !exi {
		var tmp IntSetMap_N
		return &tmp
	}
	return &data
}

func (s *IntIntSetMap) GetValue(index int, rindex int) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		var empty []int
		return empty
	}
	return es.Get(rindex)
}

func (s *IntIntSetMap) Insert(index int, input *IntSetMap_N) {
	s.Lock()
	defer s.Unlock()
	s.m[index] = *input
}

func (s *IntIntSetMap) InsertValue(index int, rindex int, msg int) {
	s.Lock()
	defer s.Unlock()

	tmp, exi := s.m[index]
	if !exi {
		var newtmp IntSetMap_N
		newtmp.Init()
		newtmp.Insert(rindex, msg)
		s.m[index] = newtmp
		return
	}
	tmp.Insert(rindex, msg)
	s.m[index] = tmp
}

func (s *IntIntSetMap) Contains(index int, rindex int, value int) bool {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		return false
	}

	return es.Contains(rindex, value)
}

func (s *IntIntSetMap) GetLen(index int, rindex int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		return 0
	}
	return es.GetLen(rindex)
}

func (s *IntIntSetMap) GetCount(index int, rindex int, value int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		return 0
	}
	return es.GetCount(rindex, value)
}

func (s *IntIntSetMap) GetLenAndVal(index int, rindex int) (int, int) {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		return 0, 0
	}
	return es.GetLenAndVal(rindex)
}

func (s *IntIntSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.m[key]
	if exist {
		delete(s.m, key)
	}
}

type IntIntInt64SetMap struct {
	m map[int]IntInt64SetMap_N
	sync.RWMutex
}

func (s *IntIntInt64SetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.m = make(map[int]IntInt64SetMap_N)
}

func (s *IntIntInt64SetMap) Insert(index int, rindex int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.m[index]
	if !exist {
		var newtmp IntInt64SetMap_N
		newtmp.Init()
		newtmp.Insert(rindex, value)
		s.m[index] = newtmp
		return
	}
	es.Insert(rindex, value)
	s.m[index] = es
}

func (s *IntIntInt64SetMap) Contains(index int, rindex int, value int64) bool {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		return false
	}
	return es.Contains(rindex, value)
}

func (s *IntIntInt64SetMap) Get(index int, rindex int) []int64 {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		var empty []int64
		return empty
	}
	return es.Get(rindex)
}

func (s *IntIntInt64SetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	delete(s.m, key)
}

func (s *IntIntInt64SetMap) GetLen(index int, rindex int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.m[index]
	if !exist {
		return 0
	}
	return es.GetLen(rindex)
}

func (s *IntIntInt64SetMap) GetEnoughValue(index int, num int) []int {
	s.RLock()
	defer s.RUnlock()

	innerMap, exist := s.m[index]
	if !exist {
		return nil
	}

	innerMap.RLock()
	defer innerMap.RUnlock()

	var result []int
	for key, set := range innerMap.m {
		if len(set.m) >= num {
			result = append(result, key)
		}
	}

	return result
}

type IntIntSeveralSetMap struct {
	M_IntSeveralSetMap map[int]IntSeveralSetMap
	sync.RWMutex
}

func (s *IntIntSeveralSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.M_IntSeveralSetMap = make(map[int]IntSeveralSetMap)
}

func (s *IntIntSeveralSetMap) Insert(key int, index int, input int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.M_IntSeveralSetMap[key]
	if !exist {
		var ns IntSeveralSetMap
		ns.Init()
		ns.Insert(index, input, value)
		s.M_IntSeveralSetMap[key] = ns
		return
	}
	es.Insert(index, input, value)
	s.M_IntSeveralSetMap[key] = es
}

func (s *IntIntSeveralSetMap) GetCount(key int, index int, input int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_IntSeveralSetMap[key]
	if !exist {
		return 0
	}
	return es.GetCount(index, input)
}

func (s *IntIntSeveralSetMap) FindValues(key int, index int) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_IntSeveralSetMap[key]
	if !exist {
		return nil
	}
	return es.FindValues(index)
}

func (s *IntIntSeveralSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.M_IntSeveralSetMap[key]
	if exist {
		delete(s.M_IntSeveralSetMap, key)
	}
}

type IntSeveralSetMap struct {
	M_IntSetMap_M map[int]IntSetMap_M
	sync.RWMutex
}

func (s *IntSeveralSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.M_IntSetMap_M = make(map[int]IntSetMap_M)
}

func (s *IntSeveralSetMap) Insert(key int, input int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.M_IntSetMap_M[key]
	if !exist {
		var ns IntSetMap_M
		ns.Init()
		ns.Insert(input, value)
		s.M_IntSetMap_M[key] = ns
		return
	}
	es.Insert(input, value)
	s.M_IntSetMap_M[key] = es
}

func (s *IntSeveralSetMap) GetCount(key int, input int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_IntSetMap_M[key]
	if !exist {
		return 0
	}
	return es.GetCount(input)
}

func (s *IntSeveralSetMap) FindValues(key int) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_IntSetMap_M[key]
	if !exist {
		return nil
	}
	return es.FindValues()
}

func (s *IntSeveralSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.M_IntSetMap_M[key]
	if exist {
		delete(s.M_IntSetMap_M, key)
	}
}

type IntSetMap_M struct {
	M_Set map[int]Set
	sync.RWMutex
}

func (s *IntSetMap_M) Init() {
	s.Lock()
	defer s.Unlock()
	s.M_Set = make(map[int]Set)
}

func (s *IntSetMap_M) Insert(key int, value int64) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.M_Set[key]
	if !exist {
		ns := *NewSet()
		ns.AddItem(value)
		s.M_Set[key] = ns
		return
	}
	es.AddItem(value)
	s.M_Set[key] = es
}

func (s *IntSetMap_M) GetCount(key int) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Set[key]
	if !exist {
		return 0
	}
	return es.Len()
}

func (s *IntSetMap_M) FindValues() []int {
	s.RLock()
	defer s.RUnlock()
	valueslist := []int{}
	for es, _ := range s.M_Set {
		valueslist = append(valueslist, es)
	}
	return valueslist
}

func (s *IntSetMap_M) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.M_Set[key]
	if exist {
		delete(s.M_Set, key)
	}
}

type IntInt64IntSetMap struct {
	M_Int64IntSetMap map[int]Int64IntSetMap
	sync.RWMutex
}

func (s *IntInt64IntSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.M_Int64IntSetMap = make(map[int]Int64IntSetMap)
}

func (s *IntInt64IntSetMap) Insert(key int, index int, input int64, value int) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.M_Int64IntSetMap[key]
	if !exist {
		var ns Int64IntSetMap
		ns.Init()
		ns.Insert(index, input, value)
		s.M_Int64IntSetMap[key] = ns
		return
	}
	es.Insert(index, input, value)
	s.M_Int64IntSetMap[key] = es
}

func (s *IntInt64IntSetMap) GetVal(key int, index int, input int64) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Int64IntSetMap[key]
	if !exist {
		log.Printf("GetVal not exist")
		return -1
	}
	return es.GetVal(index, input)
}

func (s *IntInt64IntSetMap) GetList(key int, index int, input int64) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Int64IntSetMap[key]
	if !exist {
		return []int{}
	}
	return es.GetList(index, input)
}

func (s *IntInt64IntSetMap) GetCount(key int, index int, input int64) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Int64IntSetMap[key]
	if !exist {
		return 0
	}
	return es.GetCount(index, input)
}

func (s *IntInt64IntSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.M_Int64IntSetMap[key]
	if exist {
		delete(s.M_Int64IntSetMap, key)
	}
}

type Int64IntSetMap struct {
	M_Int64SetMap_M map[int]Int64SetMap_M
	sync.RWMutex
}

func (s *Int64IntSetMap) Init() {
	s.Lock()
	defer s.Unlock()
	s.M_Int64SetMap_M = make(map[int]Int64SetMap_M)
}

func (s *Int64IntSetMap) Insert(key int, input int64, value int) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.M_Int64SetMap_M[key]
	if !exist {
		var ns Int64SetMap_M
		ns.Init()
		ns.Insert(input, value)
		s.M_Int64SetMap_M[key] = ns
		return
	}
	es.Insert(input, value)
	s.M_Int64SetMap_M[key] = es
}

func (s *Int64IntSetMap) GetVal(key int, input int64) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Int64SetMap_M[key]
	if !exist {
		return -1
	}
	return es.GetVal(input)
}

func (s *Int64IntSetMap) GetList(key int, input int64) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Int64SetMap_M[key]
	if !exist {
		return []int{}
	}
	return es.GetList(input)
}

func (s *Int64IntSetMap) GetCount(key int, input int64) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_Int64SetMap_M[key]
	if !exist {
		return 0
	}
	return es.GetCount(input)
}

func (s *Int64IntSetMap) Delete(key int) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.M_Int64SetMap_M[key]
	if exist {
		delete(s.M_Int64SetMap_M, key)
	}
}

type Int64SetMap_M struct {
	M_SetI map[int64]SetI
	sync.RWMutex
}

func (s *Int64SetMap_M) Init() {
	s.Lock()
	defer s.Unlock()
	s.M_SetI = make(map[int64]SetI)
}

func (s *Int64SetMap_M) Insert(key int64, value int) {
	s.Lock()
	defer s.Unlock()
	es, exist := s.M_SetI[key]
	if !exist {
		ns := *NewSetI()
		ns.AddItem(value)
		s.M_SetI[key] = ns
		return
	}
	es.AddItem(value)
	s.M_SetI[key] = es
}

func (s *Int64SetMap_M) GetVal(key int64) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_SetI[key]
	if !exist {
		return -1
	}
	ls := es.SetList()
	if len(ls) != 1 {
		return -1
	}
	return ls[0]
}

func (s *Int64SetMap_M) GetList(key int64) []int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_SetI[key]
	if !exist {
		return []int{}
	}
	ls := es.SetList()
	return ls
}

func (s *Int64SetMap_M) GetCount(key int64) int {
	s.RLock()
	defer s.RUnlock()
	es, exist := s.M_SetI[key]
	if !exist {
		return 0
	}
	return es.Len()
}

func (s *Int64SetMap_M) Delete(key int64) {
	s.Lock()
	defer s.Unlock()
	_, exist := s.M_SetI[key]
	if exist {
		delete(s.M_SetI, key)
	}
}

// 定义 Property 结构体
type Property struct {
	IntAttr1   int
	IntAttr2   int
	Int64Attr  int64
	ByteAttr1  []byte
	ByteAttr2  []byte
	BytesAttr1 [][]byte
	BytesAttr2 [][]byte
}

// 定义 IntIntInt64PropertyMap 结构体
type IntIntInt64PropertyMap struct {
	Key1     int
	Key2     int
	Key3     int64
	Property Property
}

// 定义 IntIntInt64PropertyMapQueue 结构体
type IntIntInt64PropertyMapQueue struct {
	elements []IntIntInt64PropertyMap
	sync.RWMutex
}

// 初始化队列
func (q *IntIntInt64PropertyMapQueue) Init() {
	q.Lock()
	defer q.Unlock()
	q.elements = []IntIntInt64PropertyMap{}
}

// 入队列
func (q *IntIntInt64PropertyMapQueue) Enqueue(element IntIntInt64PropertyMap) {
	q.Lock()
	defer q.Unlock()
	q.elements = append(q.elements, element)
}

// 出队列并获取第一个元素
func (q *IntIntInt64PropertyMapQueue) Dequeue() (IntIntInt64PropertyMap, bool) {
	q.Lock()
	defer q.Unlock()
	if len(q.elements) == 0 {
		return IntIntInt64PropertyMap{}, false
	}
	element := q.elements[0]
	q.elements = q.elements[1:]
	return element, true
}

// 检查队列是否为空
func (q *IntIntInt64PropertyMapQueue) IsEmpty() bool {
	q.RLock()
	defer q.RUnlock()
	return len(q.elements) == 0
}

// 定义 IntIntInt64PropertyMapQueueMap 结构体
type IntIntInt64PropertyMapQueueMap struct {
	data map[int]*IntIntInt64PropertyMapQueue
	sync.RWMutex
}

// 初始化 QueueMap
func (qm *IntIntInt64PropertyMapQueueMap) Init() {
	qm.Lock()
	defer qm.Unlock()
	qm.data = make(map[int]*IntIntInt64PropertyMapQueue)
}

// 插入键和属性到指定队列
func (qm *IntIntInt64PropertyMapQueueMap) Insert(queueKey int, key1 int, key2 int, key3 int64, intAttr1 int, intAttr2 int, int64Attr int64, byteAttr1 []byte, byteAttr2 []byte, bytesAttr1 [][]byte, bytesAttr2 [][]byte) {
	qm.Lock()
	defer qm.Unlock()
	queue, exist := qm.data[queueKey]
	if !exist {
		queue = &IntIntInt64PropertyMapQueue{}
		queue.Init()
		qm.data[queueKey] = queue
	}

	element := IntIntInt64PropertyMap{
		Key1: key1,
		Key2: key2,
		Key3: key3,
		Property: Property{
			IntAttr1:   intAttr1,
			IntAttr2:   intAttr2,
			Int64Attr:  int64Attr,
			ByteAttr1:  byteAttr1,
			ByteAttr2:  byteAttr2,
			BytesAttr1: bytesAttr1,
			BytesAttr2: bytesAttr2,
		},
	}
	queue.Enqueue(element)
}

// 获取并移除指定队列中的第一个元素的属性值
func (qm *IntIntInt64PropertyMapQueueMap) GetVal(queueKey int) (int, int, int64, int, int, int64, []byte, []byte, [][]byte, [][]byte, bool) {
	qm.RLock()
	defer qm.RUnlock()
	queue, exist := qm.data[queueKey]
	if !exist || queue.IsEmpty() {
		//log.Printf("IntIntInt64PropertyMapQueueMap GetVal not exist or queue is empty")
		return 0, 0, 0, 0, 0, 0, nil, nil, nil, nil, false
	}

	element, ok := queue.Dequeue()
	if !ok {
		//log.Printf("IntIntInt64PropertyMapQueueMap GetVal failed to dequeue element")
		return 0, 0, 0, 0, 0, 0, nil, nil, nil, nil, false
	}

	return element.Key1, element.Key2, element.Key3, element.Property.IntAttr1, element.Property.IntAttr2, element.Property.Int64Attr, element.Property.ByteAttr1, element.Property.ByteAttr2, element.Property.BytesAttr1, element.Property.BytesAttr2, true
}
