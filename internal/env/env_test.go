package env

import (
	"testing"
	"time"
)

func TestProductionClockMatchesWallTime(t *testing.T) {
	e := Production(1)
	before := time.Now()
	now := e.Clock.Now()
	after := time.Now()
	if now.Before(before) || now.After(after) {
		t.Fatalf("clock %v outside [%v, %v]", now, before, after)
	}
}

func TestLockedRandIsSeeded(t *testing.T) {
	a := NewLockedRand(7)
	b := NewLockedRand(7)
	for i := 0; i < 8; i++ {
		if a.IntN(1000) != b.IntN(1000) {
			t.Fatal("same seed produced different draws")
		}
	}
}
