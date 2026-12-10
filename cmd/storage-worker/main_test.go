package main

import (
	"sync"
	"testing"
	"time"
)

func TestWorkerHealthRequiresFreshSuccessfulPoll(t *testing.T) {
	reference := time.Now()
	health := &workerHealth{staleAfter: 10 * time.Second}
	if health.readyAt(reference) {
		t.Fatal("worker was ready before its first successful poll")
	}
	health.markSuccessfulPollAt(reference)
	if !health.readyAt(reference.Add(10 * time.Second)) {
		t.Fatal("worker became stale at the configured boundary")
	}
	if health.readyAt(reference.Add(10*time.Second + time.Nanosecond)) {
		t.Fatal("worker remained ready after the configured boundary")
	}
	if health.readyAt(reference.Add(-time.Nanosecond)) {
		t.Fatal("future heartbeat was treated as healthy")
	}
}

func TestWorkerHealthConcurrentPollAndRead(t *testing.T) {
	health := &workerHealth{staleAfter: time.Minute}
	reference := time.Now()
	var group sync.WaitGroup
	for index := 0; index < 64; index++ {
		group.Add(2)
		go func(offset time.Duration) {
			defer group.Done()
			health.markSuccessfulPollAt(reference.Add(offset))
		}(time.Duration(index) * time.Nanosecond)
		go func() {
			defer group.Done()
			_ = health.readyAt(reference)
		}()
	}
	group.Wait()
}
