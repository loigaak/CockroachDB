package main

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Replica struct {
	ID            int
	mu            sync.RWMutex
	ClosedTS      int64
	LeaseSequence int64
	IsLeaseholder bool
	Data          map[string]map[int64]string // key -> timestamp -> value
}

type Cluster struct {
	mu                sync.RWMutex
	replicas          map[int]*Replica
	activeLeaseholder int
	leaseSeq          int64
}

func NewCluster(nodeIDs []int) *Cluster {
	replicas := make(map[int]*Replica)
	for _, id := range nodeIDs {
		replicas[id] = &Replica{
			ID:   id,
			Data: make(map[string]map[int64]string),
		}
	}
	initialLH := nodeIDs[0]
	replicas[initialLH].IsLeaseholder = true
	replicas[initialLH].LeaseSequence = 1

	return &Cluster{
		replicas:          replicas,
		activeLeaseholder: initialLH,
		leaseSeq:          1,
	}
}

func (c *Cluster) Write(key string, value string, ts int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	lhID := c.activeLeaseholder
	lh := c.replicas[lhID]

	lh.mu.Lock()
	if !lh.IsLeaseholder {
		lh.mu.Unlock()
		return fmt.Errorf("not leaseholder")
	}

	if ts <= lh.ClosedTS {
		lh.mu.Unlock()
		return fmt.Errorf("write timestamp %d is less than or equal to closed timestamp %d", ts, lh.ClosedTS)
	}

	if lh.Data[key] == nil {
		lh.Data[key] = make(map[int64]string)
	}
	lh.Data[key][ts] = value
	lh.mu.Unlock()

	for id, rep := range c.replicas {
		if id != lhID {
			go func(r *Replica, k string, v string, t int64) {
				time.Sleep(time.Duration(rand.Intn(5)+1) * time.Millisecond)
				r.mu.Lock()
				if r.Data[k] == nil {
					r.Data[k] = make(map[int64]string)
				}
				r.Data[k][t] = v
				r.mu.Unlock()
			}(rep, key, value, ts)
		}
	}

	return nil
}

func (c *Cluster) AdvanceClosedTimestamp(ts int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	lhID := c.activeLeaseholder
	lh := c.replicas[lhID]

	lh.mu.Lock()
	if !lh.IsLeaseholder {
		lh.mu.Unlock()
		return
	}
	if ts > lh.ClosedTS {
		lh.ClosedTS = ts
		seq := lh.LeaseSequence
		lh.mu.Unlock()

		for id, rep := range c.replicas {
			if id != lhID {
				go func(r *Replica, t int64, s int64) {
					time.Sleep(time.Duration(rand.Intn(3)+1) * time.Millisecond)
					r.mu.Lock()
					if r.LeaseSequence == s {
						if t > r.ClosedTS {
							r.ClosedTS = t
						}
					}
					r.mu.Unlock()
				}(rep, ts, seq)
			}
		}
	} else {
		lh.mu.Unlock()
	}
}

func (c *Cluster) TransferLease(toID int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	fromID := c.activeLeaseholder
	if fromID == toID {
		return nil
	}

	from := c.replicas[fromID]
	to := c.replicas[toID]

	if from.ID < to.ID {
		from.mu.Lock()
		to.mu.Lock()
	} else {
		to.mu.Lock()
		from.mu.Lock()
	}
	defer from.mu.Unlock()
	defer to.mu.Unlock()

	from.IsLeaseholder = false

	inheritedClosedTS := from.ClosedTS
	if inheritedClosedTS > to.ClosedTS {
		to.ClosedTS = inheritedClosedTS
	}

	for k, writes := range from.Data {
		if to.Data[k] == nil {
			to.Data[k] = make(map[int64]string)
		}
		for ts, val := range writes {
			to.Data[k][ts] = val
		}
	}

	c.leaseSeq++
	to.LeaseSequence = c.leaseSeq
	to.IsLeaseholder = true
	c.activeLeaseholder = toID

	for id, rep := range c.replicas {
		if id != toID && id != fromID {
			rep.mu.Lock()
			rep.LeaseSequence = c.leaseSeq
			if inheritedClosedTS > rep.ClosedTS {
				rep.ClosedTS = inheritedClosedTS
			}
			rep.mu.Unlock()
		}
	}

	return nil
}

func (c *Cluster) FollowerRead(replicaID int, key string, ts int64) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	rep := c.replicas[replicaID]
	lh := c.replicas[c.activeLeaseholder]

	rep.mu.RLock()
	defer rep.mu.RUnlock()

	if ts > rep.ClosedTS {
		return "", fmt.Errorf("read timestamp %d is greater than closed timestamp %d", ts, rep.ClosedTS)
	}

	if rep.LeaseSequence != c.leaseSeq {
		return "", fmt.Errorf("lease sequence mismatch: follower has %d, active is %d", rep.LeaseSequence, c.leaseSeq)
	}

	lh.mu.RLock()
	defer lh.mu.RUnlock()

	var latestLHVal string
	var latestLHTs int64 = -1
	for wTs, val := range lh.Data[key] {
		if wTs <= ts && wTs > latestLHTs {
			latestLHTs = wTs
			latestLHVal = val
		}
	}

	var latestFolVal string
	var latestFolTs int64 = -1
	for wTs, val := range rep.Data[key] {
		if wTs <= ts && wTs > latestFolTs {
			latestFolTs = wTs
			latestFolVal = val
		}
	}

	if latestLHTs > latestFolTs {
		return "", fmt.Errorf("follower not caught up: leaseholder has write at %d, follower only has up to %d", latestLHTs, latestFolTs)
	}

	return latestFolVal, nil
}

func main() {
	rand.Seed(time.Now().UnixNano())
	nodeIDs := []int{1, 2, 3}
	cluster := NewCluster(nodeIDs)

	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	var writeTS int64 = 10
	var maxObservedWriteTS int64 = 0

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				ts := atomic.AddInt64(&writeTS, 10)
				val := fmt.Sprintf("val-%d", ts)
				_ = cluster.Write("foo", val, ts)
				time.Sleep(time.Duration(rand.Intn(3)+1) * time.Millisecond)
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				currentTS := atomic.LoadInt64(&writeTS)
				if currentTS > 20 {
					cluster.AdvanceClosedTimestamp(currentTS - 15)
				}
				time.Sleep(time.Duration(rand.Intn(2)+1) * time.Millisecond)
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				currentTS := atomic.LoadInt64(&writeTS)
				if currentTS > 20 {
					readTS := currentTS - 20
					repID := nodeIDs[rand.Intn(len(nodeIDs))]
					val, err := cluster.FollowerRead(repID, "foo", readTS)
					if err == nil && val != "" {
						var wTS int64
						_, err := fmt.Sscanf(val, "val-%d", &wTS)
						if err == nil {
							prevMax := atomic.LoadInt64(&maxObservedWriteTS)
							if wTS < prevMax {
								panic(fmt.Sprintf("STALE READ DETECTED: read at %d returned %s (write ts %d), but previously observed write ts %d", readTS, val, wTS, prevMax))
							}
							if wTS > prevMax {
								atomic.StoreInt64(&maxObservedWriteTS, wTS)
							}
						}
					}
				}
				time.Sleep(time.Duration(rand.Intn(2)+1) * time.Millisecond)
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				toID := nodeIDs[rand.Intn(len(nodeIDs))]
				_ = cluster.TransferLease(toID)
				time.Sleep(time.Duration(rand.Intn(5)+5) * time.Millisecond)
			}
		}
	}()

	time.Sleep(3 * time.Second)
	close(stopChan)
	wg.Wait()

	fmt.Println("Simulation completed successfully. No stale reads detected!")
}
