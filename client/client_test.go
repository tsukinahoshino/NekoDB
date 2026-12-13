package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

func TestConcurrentRequestLimitRejectsOverflowBeforeAdmission(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 2)}
	for range 2 {
		if err := client.reserveRequest(); err != nil {
			t.Fatalf("reserve within limit: %v", err)
		}
	}
	if err := client.reserveRequest(); !errors.Is(err, ErrClientBusy) {
		t.Fatalf("overflow error=%v, want ErrClientBusy", err)
	}
	client.releaseRequest()
	if err := client.reserveRequest(); err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	client.releaseRequest()
	client.releaseRequest()
}

func TestDoRejectsOverLimitRequestBeforeNetworkIO(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 1)}
	client.requestSlots <- struct{}{}
	request := v1.Request{Version: v1.Version, RequestID: "request-1", Operation: "health"}
	if _, err := client.Do(context.Background(), request); !errors.Is(err, ErrClientBusy) {
		t.Fatalf("over-limit Do error=%v, want ErrClientBusy before network access", err)
	}
}

func TestDoHonorsCancellationBeforeAdmission(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 1)}
	client.requestSlots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := v1.Request{Version: v1.Version, RequestID: "request-1", Operation: "health"}
	if _, err := client.Do(ctx, request); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Do error=%v, want context.Canceled", err)
	}
}

func TestConcurrentRequestLimitRemainsBoundedUnderContention(t *testing.T) {
	const limit = 8
	client := &Client{requestSlots: make(chan struct{}, limit)}
	for range limit {
		if err := client.reserveRequest(); err != nil {
			t.Fatal("initial reservation:", err)
		}
	}

	const contenders = 64
	var wait sync.WaitGroup
	var successes, rejected int
	var resultMu sync.Mutex
	for range contenders {
		wait.Add(1)
		go func() {
			defer wait.Done()
			err := client.reserveRequest()
			resultMu.Lock()
			defer resultMu.Unlock()
			if errors.Is(err, ErrClientBusy) {
				rejected++
				return
			}
			if err != nil {
				t.Errorf("unexpected reservation error: %v", err)
				return
			}
			successes++
			client.releaseRequest()
		}()
	}
	wait.Wait()
	if successes != 0 || rejected != contenders {
		t.Fatalf("contenders admitted=%d rejected=%d, want admitted=0 rejected=%d", successes, rejected, contenders)
	}
	for range limit {
		client.releaseRequest()
	}
	if len(client.requestSlots) != 0 {
		t.Fatalf("request slots left occupied: %d", len(client.requestSlots))
	}
}

func TestConcurrentRequestLimitRejectsRequestsAfterClose(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 1)}
	if err := client.Close(); err != nil {
		t.Fatal("close client:", err)
	}
	if err := client.reserveRequest(); err == nil || err.Error() != "NekoDB client is closed" {
		t.Fatalf("closed client reservation error=%v", err)
	}
}

func TestWriteRejectedDistinguishesTransactionConflict(t *testing.T) {
	for _, tt := range []struct {
		code     string
		ok, want bool
	}{
		{code: v1.CodeTransactionConflict, want: true},
		{code: v1.CodeTransactionConflict, ok: true},
		{code: "COUNTER_CONFLICT"},
		{code: "COMMIT_UNKNOWN"},
		{code: "UNAVAILABLE"},
	} {
		err := writeRejected("counter add", v1.Response{Code: tt.code, OK: tt.ok})
		if got := errors.Is(err, ErrTransactionConflict); got != tt.want {
			t.Errorf("OK=%v code=%s: conflict=%v, want %v", tt.ok, tt.code, got, tt.want)
		}
	}
}

func TestDataTypeWritesExposeConflictFromWire(t *testing.T) {
	ctx := context.Background()
	const ns, guild, key, member, request, idem = "test", "guild-1", "key", "member", "request-1", "idem-1"
	for _, tt := range []struct {
		operation string
		write     func(*Client) error
	}{
		{"hash-write", func(c *Client) error {
			_, _, err := c.HashSet(ctx, ns, guild, key, member, []byte("value"), request, idem)
			return err
		}},
		{"set-write", func(c *Client) error {
			_, _, _, err := c.SetAdd(ctx, ns, guild, key, member, request, idem)
			return err
		}},
		{"list-write", func(c *Client) error {
			_, _, err := c.ListPushBack(ctx, ns, guild, key, []byte("value"), request, idem)
			return err
		}},
		{"counter-write", func(c *Client) error {
			_, _, _, err := c.CounterAdd(ctx, ns, guild, key, 1, request, idem)
			return err
		}},
		{"sorted-set-write", func(c *Client) error {
			_, _, _, err := c.SortedSetAdd(ctx, ns, guild, key, member, 1, request, idem)
			return err
		}},
	} {
		t.Run(tt.operation, func(t *testing.T) {
			conn, peer := net.Pipe()
			defer peer.Close()
			c := &Client{
				timeout:      time.Second,
				requestSlots: make(chan struct{}, 1),
				idle:         []pooledConnection{{conn: conn}},
			}
			defer c.Close()
			written := make(chan error, 1)
			go func() {
				got, err := v1.ReadRequest(peer)
				if err != nil {
					written <- err
					return
				}
				if got.Operation != tt.operation || got.IdempotencyKey != idem {
					written <- fmt.Errorf("unexpected operation or idempotency key: %s %s", got.Operation, got.IdempotencyKey)
					_ = peer.Close()
					return
				}
				written <- v1.WriteResponse(peer, v1.Response{
					Version: v1.Version, RequestID: got.RequestID, Code: v1.CodeTransactionConflict,
				})
			}()
			err := tt.write(c)
			select {
			case wireErr := <-written:
				if wireErr != nil {
					t.Fatalf("wire fixture: %v", wireErr)
				}
			default:
				_ = conn.Close()
				if wireErr := <-written; wireErr != nil {
					t.Fatalf("wire fixture: %v", wireErr)
				}
			}
			if !errors.Is(err, ErrTransactionConflict) {
				t.Fatalf("got %v, want ErrTransactionConflict", err)
			}
		})
	}
}
