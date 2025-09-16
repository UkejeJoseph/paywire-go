package paywire_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/UkejeJoseph/paywire-go"
)

func TestCorrelationResolvesOutOfOrderAndRejectsDuplicates(t *testing.T) {
	c, err := wire.NewCorrelator[string](2)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a, _ := c.Register("bank-a:one")
	b, _ := c.Register("bank-b:two")
	if _, err := c.Register("bank-a:one"); !errors.Is(err, wire.ErrDuplicate) {
		t.Fatal(err)
	}
	if _, err := c.Register("full"); !errors.Is(err, wire.ErrCapacity) {
		t.Fatal(err)
	}
	if !c.Resolve("bank-b:two", "second") || !c.Resolve("bank-a:one", "first") {
		t.Fatal("did not correlate")
	}
	for ticket, want := range map[*wire.Pending[string]]string{a: "first", b: "second"} {
		got, err := ticket.Wait(context.Background())
		if err != nil || got != want {
			t.Fatalf("%q %v", got, err)
		}
	}
	if c.Resolve("bank-a:one", "duplicate") {
		t.Fatal("resolved twice")
	}
	if c.Len() != 0 {
		t.Fatal("leaked pending requests")
	}
}

func TestCanceledTicketCannotRemoveReusedID(t *testing.T) {
	c, _ := wire.NewCorrelator[int](1)
	defer c.Close()
	old, _ := c.Register("id")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := old.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	current, err := c.Register("id")
	if err != nil {
		t.Fatal(err)
	}
	old.Cancel()
	if !c.Resolve("id", 42) {
		t.Fatal("stale ticket removed current registration")
	}
	if got, err := current.Wait(context.Background()); err != nil || got != 42 {
		t.Fatalf("%d %v", got, err)
	}
}

func TestConcurrentResolveHasOneWinnerAndCloseWakesWaiters(t *testing.T) {
	c, _ := wire.NewCorrelator[int](4)
	p, _ := c.Register("race")
	var won atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			if c.Resolve("race", n) {
				won.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatal(won.Load())
	}
	if _, err := p.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	q, _ := c.Register("close")
	c.Close()
	if _, err := q.Wait(context.Background()); !errors.Is(err, wire.ErrClosed) {
		t.Fatal(err)
	}
	if _, err := c.Register("late"); !errors.Is(err, wire.ErrClosed) {
		t.Fatal(err)
	}
	c.Close()
}

func TestDeadlineCleansUpWithoutBackgroundTimers(t *testing.T) {
	c, _ := wire.NewCorrelator[int](1)
	defer c.Close()
	p, _ := c.Register("timeout")
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := p.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if c.Len() != 0 {
		t.Fatal("expired entry leaked")
	}
	if _, err := wire.NewCorrelator[int](0); !errors.Is(err, wire.ErrCapacity) {
		t.Fatal(err)
	}
}
