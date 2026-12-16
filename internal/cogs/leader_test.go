package cogs

import (
	"context"
	"log/slog"
	"testing"
	"time"
)

func TestLocalLeadershipDeadline(t *testing.T) {
	var leader Leader
	if leader.IsLeader() {
		t.Fatal("no lock acquired")
	}
	future := time.Now().Add(time.Hour)
	leader.until.Store(&future)
	if !leader.IsLeader() {
		t.Fatal("valid lease rejected")
	}
	past := time.Now().Add(-time.Second)
	leader.until.Store(&past)
	if leader.IsLeader() {
		t.Fatal("stalled process still leading past its deadline")
	}
}

func TestRenewErrorDemotesLeader(t *testing.T) {
	cfg := LoadConfig()
	cfg.RedisAddr = "127.0.0.1:1"
	store := NewStore(cfg)
	store.Close()
	leader := NewLeader(store, cfg, slog.Default())
	future := time.Now().Add(time.Hour)
	leader.until.Store(&future)
	leader.tryAcquire(context.Background())
	if leader.IsLeader() {
		t.Fatal("closed Redis connection left leader active")
	}
}
