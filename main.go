package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Errors
var (
	ErrNotLeader            = errors.New("node is not the leader")
	ErrLeadershipTransition = errors.New("leadership transition in progress")
)

// KVStore represents the state store (FSM)
type KVStore struct {
	mu      sync.RWMutex
	kv      map[string]string
	index   uint64
	watches map[string][]chan struct{}
}

func NewKVStore() *KVStore {
	return &KVStore{
		kv:      make(map[string]string),
		watches: make(map[string][]chan struct{}),
	}
}

func (s *KVStore) Get(key string) (string, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.kv[key], s.index
}

func (s *KVStore) Put(key, val string, index uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index > s.index {
		s.index = index
	}
	s.kv[key] = val
	// Trigger watches
	if chans, ok := s.watches[key]; ok {
		for _, ch := range chans {
			close(ch)
		}
		delete(s.watches, key)
	}
}

func (s *KVStore) Watch(key string) chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan struct{})
	s.watches[key] = append(s.watches[key], ch)
	return ch
}

// Raft represents the mock Raft layer
type Raft struct {
	mu             sync.RWMutex
	commitIndex    uint64
	appliedIndex   uint64
	isLeader       bool
	barrierApplied bool
}

// Node represents a cluster node
type Node struct {
	id    string
	store *KVStore
	raft  *Raft
}

func NewNode(id string) *Node {
	return &Node{
		id:    id,
		store: NewKVStore(),
		raft:  &Raft{},
	}
}

// Cluster represents the 3-node cluster
type Cluster struct {
	mu    sync.RWMutex
	nodes map[string]*Node
}

func NewCluster() *Cluster {
	return &Cluster{
		nodes: make(map[string]*Node),
	}
}

func (c *Cluster) AddNode(n *Node) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes[n.id] = n
}

func (c *Cluster) GetLeader() *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, n := range c.nodes {
		n.raft.mu.RLock()
		isLeader := n.raft.isLeader
		n.raft.RUnlock()
		if isLeader {
			return n
		}
	}
	return nil
}

// Write writes a key-value pair to the cluster
func (c *Cluster) Write(key, val string) (uint64, error) {
	leader := c.GetLeader()
	if leader == nil {
		return 0, ErrNotLeader
	}

	leader.raft.mu.Lock()
	if !leader.raft.isLeader {
		leader.raft.mu.Unlock()
		return 0, ErrNotLeader
	}
	if !leader.raft.barrierApplied {
		leader.raft.mu.Unlock()
		return 0, ErrLeadershipTransition
	}
	leader.raft.commitIndex++
	newIndex := leader.raft.commitIndex
	leader.raft.mu.Unlock()

	// Apply to leader FSM
	leader.store.Put(key, val, newIndex)
	leader.raft.mu.Lock()
	leader.raft.appliedIndex = newIndex
	leader.raft.mu.Unlock()

	// Replicate to followers
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, n := range c.nodes {
		if n.id == leader.id {
			continue
		}
		n.raft.mu.Lock()
		n.raft.commitIndex = newIndex
		n.raft.mu.Unlock()

		// Simulate asynchronous replication
		go func(node *Node, idx uint64) {
			// Simulate slight delay
			time.Sleep(5 * time.Millisecond)
			node.store.Put(key, val, idx)
			node.raft.mu.Lock()
			node.raft.appliedIndex = idx
			node.raft.mu.Unlock()
		}(n, newIndex)
	}

	return newIndex, nil
}

// StepDown forces the current leader to step down
func (c *Cluster) StepDown() {
	leader := c.GetLeader()
	if leader != nil {
		leader.raft.mu.Lock()
		leader.raft.isLeader = false
		leader.raft.barrierApplied = false
		leader.raft.mu.Unlock()
		// Trigger all watches on the old leader to simulate connection reset / watch abort
		leader.store.mu.Lock()
		for key, chans := range leader.store.watches {
			for _, ch := range chans {
				close(ch)
			}
			delete(leader.store.watches, key)
		}
		leader.store.mu.Unlock()
	}
}

// Elect elects a new leader
func (c *Cluster) Elect(id string) {
	c.StepDown()

	c.mu.RLock()
	node := c.nodes[id]
	c.mu.RUnlock()

	if node != nil {
		node.raft.mu.Lock()
		node.raft.isLeader = true
		node.raft.barrierApplied = false
		node.raft.mu.Unlock()

		// Simulate barrier application
		go func() {
			time.Sleep(50 * time.Millisecond)
			node.raft.mu.Lock()
			// Barrier index is the current commit index
			barrierIndex := node.raft.commitIndex
			node.raft.barrierApplied = true
			node.raft.mu.Unlock()

			// Ensure FSM catches up to barrier index
			for {
				node.store.mu.RLock()
				fsmIdx := node.store.index
				node.store.mu.RUnlock()
				if fsmIdx >= barrierIndex {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
}

// BlockingGet performs a blocking KV query on a node
func (n *Node) BlockingGet(key string, minIndex uint64, wait time.Duration) (string, uint64, error) {
	// 1. Check leadership and barrier
	n.raft.mu.RLock()
	isLeader := n.raft.isLeader
	barrierApplied := n.raft.barrierApplied
	commitIndex := n.raft.commitIndex
	n.raft.RUnlock()

	if !isLeader {
		return "", 0, ErrNotLeader
	}

	// Barrier Verification & Stale Read Prevention:
	// If the leader has not applied its barrier, or the FSM is behind the commit index,
	// we must wait or fail with a retryable error.
	if !barrierApplied {
		return "", 0, ErrLeadershipTransition
	}

	n.store.mu.RLock()
	fsmIndex := n.store.index
	n.store.mu.RUnlock()

	if fsmIndex < commitIndex {
		return "", 0, ErrLeadershipTransition
	}

	// 2. Evaluate query
	val, index := n.store.Get(key)
	if index > minIndex {
		return val, index, nil
	}

	// 3. Block if index <= minIndex
	watchCh := n.store.Watch(key)

	select {
	case <-watchCh:
		// Woken up. Re-evaluate leadership and state.
		n.raft.mu.RLock()
		isLeader = n.raft.isLeader
		barrierApplied = n.raft.barrierApplied
		commitIndex = n.raft.commitIndex
		n.raft.RUnlock()

		if !isLeader {
			return "", 0, ErrNotLeader
		}
		if !barrierApplied {
			return "", 0, ErrLeadershipTransition
		}

		n.store.mu.RLock()
		fsmIndex = n.store.index
		n.store.mu.RUnlock()

		if fsmIndex < commitIndex {
			return "", 0, ErrLeadershipTransition
		}

		val, index = n.store.Get(key)
		// Monotonic Index Guarantee:
		// Under no circumstances should we return an index lower than the state that triggered the wake-up.
		if index <= minIndex {
			return "", 0, ErrLeadershipTransition
		}
		return val, index, nil

	case <-time.After(wait):
		// Timeout. Return current state.
		return val, index, nil
	}
}

func main() {
	fmt.Println("Running integration tests...")

	cluster := NewCluster()
	n1 := NewNode("node1")
	n2 := NewNode("node2")
	n3 := NewNode("node3")

	cluster.AddNode(n1)
	cluster.AddNode(n2)
	cluster.AddNode(n3)

	// Elect node1 as leader
	cluster.Elect("node1")
	// Wait for barrier to apply
	time.Sleep(100 * time.Millisecond)

	// Write initial key
	idx, err := cluster.Write("watch-key", "val1")
	if err != nil {
		panic(err)
	}
	fmt.Printf("Initial write index: %d\n", idx)

	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var testFailed int32

	// Spawn multiple goroutines performing blocking queries
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var lastIndex uint64 = 0

			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				// Find current leader
				leader := cluster.GetLeader()
				if leader == nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}

				val, index, err := leader.BlockingGet("watch-key", lastIndex, 1*time.Second)
				if err != nil {
					// Retryable errors are expected during election
					if err == ErrNotLeader || err == ErrLeadershipTransition {
						time.Sleep(10 * time.Millisecond)
						continue
					}
					fmt.Printf("[Client %d] Unexpected error: %v\n", id, err)
					atomic.StoreInt32(&testFailed, 1)
					return
				}

				if index < lastIndex {
					fmt.Printf("[Client %d] ERROR: Monotonicity violated! Got index %d, previous was %d\n", id, index, lastIndex)
					atomic.StoreInt32(&testFailed, 1)
					return
				}

				if index > lastIndex {
					fmt.Printf("[Client %d] Observed update: %s at index %d\n", id, val, index)
					lastIndex = index
				}
			}
		}(i)
	}

	// Concurrently write updates and trigger leader election
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		count := 2

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				val := fmt.Sprintf("val%d", count)
				_, err := cluster.Write("watch-key", val)
				if err == nil {
					count++
				}
			}
		}
	}()

	// Force leader election after 200ms
	time.Sleep(200 * time.Millisecond)
	fmt.Println("Forcing leader election: node1 -> node2")
	cluster.Elect("node2")

	// Force another leader election after 500ms
	time.Sleep(500 * time.Millisecond)
	fmt.Println("Forcing leader election: node2 -> node3")
	cluster.Elect("node3")

	// Wait for test completion
	<-ctx.Done()
	wg.Wait()

	if atomic.LoadInt32(&testFailed) == 1 {
		fmt.Println("Test FAILED")
		panic("Integration test failed")
	} else {
		fmt.Println("Test PASSED successfully!")
	}
}