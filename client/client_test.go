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

func TestDataTypeWritesReportRejectionFromWire(t *testing.T) {
	ctx := context.Background()
	const ns, guild, key, member, request, idem = "test", "guild-1", "key", "member", "request-1", "idem-1"
	value := []byte("value")
	yes, counter := true, int64(1)
	receipt := &v1.Receipt{Sequence: 1, Digest: fmt.Sprintf("%064x", 1)}
	changedOK := v1.Response{OK: true, Changed: &yes, Receipt: receipt}
	listPopOK := v1.Response{OK: true, Found: true, Value: value, Receipt: receipt}
	counterOK := v1.Response{OK: true, Counter: &counter, CounterExists: &yes, Receipt: receipt}
	sortedOK := v1.Response{OK: true, SetChanged: &yes, Receipt: receipt}
	for _, tc := range []struct {
		name, operation, action, errorOperation string
		success                                 v1.Response
		write                                   func(*Client) error
	}{
		{"HashSet", "hash-write", "set", "hash set", changedOK, func(c *Client) error {
			_, _, err := c.HashSet(ctx, ns, guild, key, member, value, request, idem)
			return err
		}},
		{"HashDelete", "hash-write", "delete", "hash delete", changedOK, func(c *Client) error {
			_, _, _, err := c.HashDelete(ctx, ns, guild, key, member, request, idem)
			return err
		}},
		{"SetAdd", "set-write", "add", "set add", changedOK, func(c *Client) error {
			_, _, _, err := c.SetAdd(ctx, ns, guild, key, member, request, idem)
			return err
		}},
		{"SetRemove", "set-write", "remove", "set remove", changedOK, func(c *Client) error {
			_, _, _, err := c.SetRemove(ctx, ns, guild, key, member, request, idem)
			return err
		}},
		{"ListPushFront", "list-write", "push-front", "list push", changedOK, func(c *Client) error {
			_, _, err := c.ListPushFront(ctx, ns, guild, key, value, request, idem)
			return err
		}},
		{"ListPopFront", "list-write", "pop-front", "list pop", listPopOK, func(c *Client) error {
			_, _, _, _, err := c.ListPopFront(ctx, ns, guild, key, request, idem)
			return err
		}},
		{"ListPushBack", "list-write", "push-back", "list push", changedOK, func(c *Client) error {
			_, _, err := c.ListPushBack(ctx, ns, guild, key, value, request, idem)
			return err
		}},
		{"ListPopBack", "list-write", "pop-back", "list pop", listPopOK, func(c *Client) error {
			_, _, _, _, err := c.ListPopBack(ctx, ns, guild, key, request, idem)
			return err
		}},
		{"CounterAdd", "counter-write", "", "counter add", counterOK, func(c *Client) error {
			_, _, _, err := c.CounterAdd(ctx, ns, guild, key, 1, request, idem)
			return err
		}},
		{"CounterCompareAndSwap", "counter-write", "", "counter compare-and-swap", counterOK, func(c *Client) error {
			_, _, _, err := c.CounterCompareAndSwap(ctx, ns, guild, key, 0, false, 1, request, idem)
			return err
		}},
		{"SortedSetAdd", "sorted-set-write", "add", "sorted-set add", sortedOK, func(c *Client) error {
			_, _, _, err := c.SortedSetAdd(ctx, ns, guild, key, member, 1, request, idem)
			return err
		}},
		{"SortedSetRemove", "sorted-set-write", "remove", "sorted-set remove", sortedOK, func(c *Client) error {
			_, _, _, err := c.SortedSetRemove(ctx, ns, guild, key, member, request, idem)
			return err
		}},
	} {
		incomplete := tc.success
		incomplete.Receipt = nil
		for _, scenario := range []struct {
			name         string
			response     v1.Response
			wantConflict bool
		}{
			{"conflict", v1.Response{Code: v1.CodeTransactionConflict}, true},
			{"unavailable", v1.Response{Code: "UNAVAILABLE"}, false},
			{"ok-without-receipt", incomplete, false},
			{"ok-with-receipt", tc.success, false},
		} {
			t.Run(tc.name+"/"+scenario.name, func(t *testing.T) {
				err := dataTypeWriteRoundTrip(t, tc.operation, tc.action, idem, tc.write, scenario.response)
				if scenario.name == "ok-with-receipt" {
					if err != nil {
						t.Fatalf("valid success returned %v", err)
					}
					return
				}
				var rejection *RejectionError
				if !errors.As(err, &rejection) {
					t.Fatalf("got %v, want RejectionError", err)
				}
				if rejection.Operation != tc.errorOperation || rejection.Code != scenario.response.Code || rejection.OK != scenario.response.OK {
					t.Fatalf("unexpected rejection: %+v", rejection)
				}
				if got := errors.Is(err, ErrTransactionConflict); got != scenario.wantConflict {
					t.Fatalf("errors.Is(conflict)=%v, want %v", got, scenario.wantConflict)
				}
			})
		}
	}
}

func dataTypeWriteRoundTrip(t *testing.T, operation, action, idem string, write func(*Client) error, response v1.Response) error {
	t.Helper()
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	c := &Client{
		timeout:      2 * time.Second,
		requestSlots: make(chan struct{}, 1),
		idle:         []pooledConnection{{conn: conn}},
	}
	defer c.Close()
	written := make(chan error, 1)
	go func() {
		defer peer.Close()
		req, err := v1.ReadRequest(peer)
		if err != nil {
			written <- err
			return
		}
		if req.Operation != operation || req.DataTypeAction != action || req.IdempotencyKey != idem {
			written <- fmt.Errorf("unexpected operation, action or idempotency key: %s %s %s", req.Operation, req.DataTypeAction, req.IdempotencyKey)
			return
		}
		response.Version, response.RequestID = req.Version, req.RequestID
		written <- v1.WriteResponse(peer, response)
	}()
	err := write(c)
	_ = conn.Close()
	if wireErr := <-written; wireErr != nil {
		t.Fatalf("wire fixture: %v", wireErr)
	}
	return err
}
