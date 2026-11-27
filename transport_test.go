package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/createtopics"
	"github.com/segmentio/kafka-go/protocol/deletegroups"
	"github.com/segmentio/kafka-go/protocol/findcoordinator"
	heartbeatAPI "github.com/segmentio/kafka-go/protocol/heartbeat"
	meta "github.com/segmentio/kafka-go/protocol/metadata"
)

func TestIssue477(t *testing.T) {
	// This test verifies that a connection attempt with a minimal TLS
	// configuration does not panic.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	cg := connGroup{
		addr: l.Addr(),
		pool: &connPool{
			dial: defaultDialer.DialContext,
			tls:  &tls.Config{},
		},
	}

	if _, err := cg.connect(context.Background(), cg.addr); err != nil {
		// An error is expected here because we are not actually establishing
		// a TLS connection to a kafka broker.
		t.Log(err)
	} else {
		t.Error("no error was reported when attempting to establish a TLS connection to a non-TLS endpoint")
	}
}

func TestIssue672(t *testing.T) {
	// ensure the test times out if the bug is re-introduced
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	// we'll simulate a situation with one good topic and one bad topic (bad configuration)
	const brokenTopicName = "bad-topic"
	const okTopicName = "good-topic"

	// make the connection pool think it's immediately ready to send
	ready := make(chan struct{})
	close(ready)

	// allow the system to wake as much as it wants
	wake := make(chan event)
	defer close(wake)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case e := <-wake:
				if e == nil {
					return
				}
				e.trigger()
			}
		}
	}()

	// handle requests by immediately resolving them with a create topics response,
	// the "bad topic" will have an error value
	requests := make(chan connRequest, 1)
	defer close(requests)
	go func() {
		request := <-requests
		request.res.resolve(&createtopics.Response{
			ThrottleTimeMs: 0,
			Topics: []createtopics.ResponseTopic{
				{
					Name:         brokenTopicName,
					ErrorCode:    int16(InvalidPartitionNumber),
					ErrorMessage: InvalidPartitionNumber.Description(),
				},
				{
					Name:              okTopicName,
					NumPartitions:     1,
					ReplicationFactor: 1,
				},
			},
		})
	}()

	pool := &connPool{
		ready: ready,
		wake:  wake,
		conns: map[int32]*connGroup{},
	}

	// configure the state so it can find the good topic, but not the one that fails to create
	pool.setState(connPoolState{
		layout: protocol.Cluster{
			Topics: map[string]protocol.Topic{
				okTopicName: {
					Name: okTopicName,
					Partitions: map[int32]protocol.Partition{
						0: {},
					},
				},
			},
		},
	})

	// trick the connection pool into thinking it has a valid connection to a broker
	pool.conns[0] = &connGroup{
		pool:   pool,
		broker: Broker{},
		idleConns: []*conn{
			{
				reqs: requests,
			},
		},
	}

	// perform the round trip:
	// - if the issue is presenting this will hang waiting for metadata to arrive that will
	//   never arrive, causing a deadline timeout.
	// - if the issue is fixed this will resolve almost instantaneously
	r, err := pool.roundTrip(ctx, &createtopics.Request{
		Topics: []createtopics.RequestTopic{
			{
				Name:              brokenTopicName,
				NumPartitions:     0,
				ReplicationFactor: 1,
			},
			{
				Name:              okTopicName,
				NumPartitions:     1,
				ReplicationFactor: 1,
			},
		},
	})
	// detect if the issue is presenting using the context timeout (note that checking the err return value
	// isn't good enough as the original implementation didn't return the context cancellation error due to
	// being run in a defer)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("issue 672 is presenting! roundTrip should not have timed out")
	}

	// ancillary assertions as general house-keeping, not directly related to the issue:

	// we're not expecting any errors in this test
	if err != nil {
		t.Fatalf("unexpected error provoking connection pool roundTrip: %v", err)
	}

	// we expect a response containing the errors from the broker
	if r == nil {
		t.Fatal("expected a non-nil response")
	}

	// we expect to have the create topic response with created earlier
	_, ok := r.(*createtopics.Response)
	if !ok {
		t.Fatalf("expected a createtopics.Response but got %T", r)
	}
}

func TestIssue806(t *testing.T) {
	// ensure the test times out if the bug is re-introduced
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	// simulate unknown topic want auto create with unknownTopicName,
	const unknownTopicName = "unknown-topic"
	const okTopicName = "good-topic"

	// make the connection pool think it's immediately ready to send
	ready := make(chan struct{})
	close(ready)

	// allow the system to wake as much as it wants
	wake := make(chan event)
	defer close(wake)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case e := <-wake:
				if e == nil {
					return
				}
				e.trigger()
			}
		}
	}()

	// handle requests by immediately resolving them with a create topics response,
	// the "unknown topic" will have err UNKNOWN_TOPIC_OR_PARTITION
	requests := make(chan connRequest, 1)
	defer close(requests)
	go func() {
		request := <-requests
		request.res.resolve(&meta.Response{
			Topics: []meta.ResponseTopic{
				{
					Name:      unknownTopicName,
					ErrorCode: int16(UnknownTopicOrPartition),
				},
				{
					Name: okTopicName,
					Partitions: []meta.ResponsePartition{
						{
							PartitionIndex: 0,
						},
					},
				},
			},
		})
	}()

	pool := &connPool{
		ready: ready,
		wake:  wake,
		conns: map[int32]*connGroup{},
	}

	// configure the state,
	//
	// set cached metadata only have good topic,
	// so it need to request metadata,
	// caused by unknown topic cannot find in cached metadata
	//
	// set layout only have good topic,
	// so it can find the good topic, but not the one that fails to create
	pool.setState(connPoolState{
		metadata: &meta.Response{
			Topics: []meta.ResponseTopic{
				{
					Name: okTopicName,
					Partitions: []meta.ResponsePartition{
						{
							PartitionIndex: 0,
						},
					},
				},
			},
		},
		layout: protocol.Cluster{
			Topics: map[string]protocol.Topic{
				okTopicName: {
					Name: okTopicName,
					Partitions: map[int32]protocol.Partition{
						0: {},
					},
				},
			},
		},
	})

	// trick the connection pool into thinking it has a valid connection to request metadata
	pool.ctrl = &connGroup{
		pool:   pool,
		broker: Broker{},
		idleConns: []*conn{
			{
				reqs: requests,
			},
		},
	}

	// perform the round trip:
	// - if the issue is presenting this will hang waiting for metadata to arrive that will
	//   never arrive, causing a deadline timeout.
	// - if the issue is fixed this will resolve almost instantaneously
	r, err := pool.roundTrip(ctx, &meta.Request{
		TopicNames:             []string{unknownTopicName},
		AllowAutoTopicCreation: true,
	})
	// detect if the issue is presenting using the context timeout (note that checking the err return value
	// isn't good enough as the original implementation didn't return the context cancellation error due to
	// being run in a defer)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("issue 806 is presenting! roundTrip should not have timed out")
	}

	// ancillary assertions as general house-keeping, not directly related to the issue:

	// we're not expecting any errors in this test
	if err != nil {
		t.Fatalf("unexpected error provoking connection pool roundTrip: %v", err)
	}

	// we expect a response containing the errors from the broker
	if r == nil {
		t.Fatal("expected a non-nil response")
	}

	// we expect to have the create topic response with created earlier
	_, ok := r.(*meta.Response)
	if !ok {
		t.Fatalf("expected a meta.Response but got %T", r)
	}
}

// fakeConnPool builds a connPool whose control connection and broker
// connections are served by test handlers instead of real kafka brokers.
// The findCoordinator handler is invoked for each FindCoordinator request
// (sent on the control connection), and the broker handler is invoked for
// each request sent to the broker it is registered for.
type fakeConnPool struct {
	pool *connPool
}

func newFakeConnPool() *fakeConnPool {
	ready := make(chan struct{})
	close(ready)

	return &fakeConnPool{
		pool: &connPool{
			ready: ready,
			wake:  make(chan event),
			conns: map[int32]*connGroup{},
		},
	}
}

// addConn registers a connection served by handle on the given connection
// group. Each handled request is recycled back into the group's idle
// connections so the group can serve subsequent requests.
func (f *fakeConnPool) serve(g *connGroup, handle func(connRequest)) {
	reqs := make(chan connRequest)
	c := &conn{reqs: reqs, group: g}
	g.idleConns = []*conn{c}

	go func() {
		for cr := range reqs {
			handle(cr)
			g.mutex.Lock()
			g.idleConns = append(g.idleConns, c)
			g.mutex.Unlock()
		}
	}()
}

func (f *fakeConnPool) setCtrl(handle func(connRequest)) {
	g := &connGroup{pool: f.pool, addr: TCP("localhost:9092")}
	f.serve(g, handle)
	f.pool.ctrl = g
}

func (f *fakeConnPool) setBroker(brokerID int32, handle func(connRequest)) {
	g := &connGroup{pool: f.pool, broker: Broker{ID: int(brokerID)}}
	f.serve(g, handle)
	f.pool.conns[brokerID] = g
}

func TestTransportCachesCoordinators(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var findCoordinatorCalls int32
	var heartbeatCalls int32

	f := newFakeConnPool()

	f.setCtrl(func(cr connRequest) {
		if _, ok := cr.req.(*findcoordinator.Request); !ok {
			cr.res.reject(fmt.Errorf("unexpected request on control connection: %T", cr.req))
			return
		}
		atomic.AddInt32(&findCoordinatorCalls, 1)
		cr.res.resolve(&findcoordinator.Response{NodeID: 1})
	})

	f.setBroker(1, func(cr connRequest) {
		atomic.AddInt32(&heartbeatCalls, 1)
		cr.res.resolve(&heartbeatAPI.Response{})
	})

	// Multiple requests to the same group must only resolve the coordinator
	// once, subsequent requests reuse the cached broker id.
	for i := 0; i < 3; i++ {
		r, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"})
		if err != nil {
			t.Fatalf("heartbeat round trip failed: %v", err)
		}
		if res := r.(*heartbeatAPI.Response); res.ErrorCode != 0 {
			t.Fatalf("unexpected heartbeat error code: %d", res.ErrorCode)
		}
	}

	if n := atomic.LoadInt32(&findCoordinatorCalls); n != 1 {
		t.Errorf("expected 1 FindCoordinator request, got %d", n)
	}
	if n := atomic.LoadInt32(&heartbeatCalls); n != 3 {
		t.Errorf("expected 3 Heartbeat requests, got %d", n)
	}
}

func TestTransportRefreshesStaleCoordinator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var findCoordinatorCalls int32
	var broker1Calls int32
	var broker2Calls int32

	f := newFakeConnPool()

	// The coordinator moves from broker 1 to broker 2: the first lookup
	// returns broker 1, the second one returns broker 2.
	f.setCtrl(func(cr connRequest) {
		n := atomic.AddInt32(&findCoordinatorCalls, 1)
		if n == 1 {
			cr.res.resolve(&findcoordinator.Response{NodeID: 1})
		} else {
			cr.res.resolve(&findcoordinator.Response{NodeID: 2})
		}
	})

	// Broker 1 stops being the coordinator after the first heartbeat.
	f.setBroker(1, func(cr connRequest) {
		if n := atomic.AddInt32(&broker1Calls, 1); n == 1 {
			cr.res.resolve(&heartbeatAPI.Response{})
		} else {
			cr.res.resolve(&heartbeatAPI.Response{
				ErrorCode: int16(NotCoordinatorForGroup),
			})
		}
	})

	f.setBroker(2, func(cr connRequest) {
		atomic.AddInt32(&broker2Calls, 1)
		cr.res.resolve(&heartbeatAPI.Response{})
	})

	// First heartbeat populates the cache with broker 1.
	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err != nil {
		t.Fatalf("first heartbeat round trip failed: %v", err)
	}

	// The second heartbeat hits the cached (stale) coordinator, gets
	// NOT_COORDINATOR, and must transparently refresh the cache and retry
	// against the new coordinator instead of failing or retrying in place.
	r, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"})
	if err != nil {
		t.Fatalf("second heartbeat round trip failed: %v", err)
	}
	if res := r.(*heartbeatAPI.Response); res.ErrorCode != 0 {
		t.Fatalf("unexpected heartbeat error code after coordinator refresh: %d", res.ErrorCode)
	}

	if n := atomic.LoadInt32(&findCoordinatorCalls); n != 2 {
		t.Errorf("expected 2 FindCoordinator requests, got %d", n)
	}
	if n := atomic.LoadInt32(&broker1Calls); n != 2 {
		t.Errorf("expected 2 Heartbeat requests on broker 1, got %d", n)
	}
	if n := atomic.LoadInt32(&broker2Calls); n != 1 {
		t.Errorf("expected 1 Heartbeat request on broker 2, got %d", n)
	}

	// The cache now points at broker 2, no further lookup is needed.
	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err != nil {
		t.Fatalf("third heartbeat round trip failed: %v", err)
	}
	if n := atomic.LoadInt32(&findCoordinatorCalls); n != 2 {
		t.Errorf("expected still 2 FindCoordinator requests, got %d", n)
	}
	if n := atomic.LoadInt32(&broker2Calls); n != 2 {
		t.Errorf("expected 2 Heartbeat requests on broker 2, got %d", n)
	}
}

func TestTransportEvictsCoordinatorOnTransportError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var findCoordinatorCalls int32

	f := newFakeConnPool()

	f.setCtrl(func(cr connRequest) {
		n := atomic.AddInt32(&findCoordinatorCalls, 1)
		if n == 1 {
			cr.res.resolve(&findcoordinator.Response{NodeID: 1})
		} else {
			cr.res.resolve(&findcoordinator.Response{NodeID: 2})
		}
	})

	// Broker 1 is unreachable (e.g. it was restarted).
	f.setBroker(1, func(cr connRequest) {
		cr.res.reject(errors.New("connection reset by peer"))
	})

	f.setBroker(2, func(cr connRequest) {
		cr.res.resolve(&heartbeatAPI.Response{})
	})

	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err == nil {
		t.Fatal("expected an error when the coordinator is unreachable")
	}

	// The failed request must have evicted the cache entry, so the next
	// request resolves the coordinator again instead of retrying against
	// the dead broker.
	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err != nil {
		t.Fatalf("heartbeat round trip after eviction failed: %v", err)
	}

	if n := atomic.LoadInt32(&findCoordinatorCalls); n != 2 {
		t.Errorf("expected 2 FindCoordinator requests, got %d", n)
	}
}

func TestTransportDoesNotCacheFailedCoordinatorLookup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var findCoordinatorCalls int32

	f := newFakeConnPool()

	// The first lookup fails (the coordinator is still loading), the second
	// one succeeds.
	f.setCtrl(func(cr connRequest) {
		n := atomic.AddInt32(&findCoordinatorCalls, 1)
		if n == 1 {
			cr.res.resolve(&findcoordinator.Response{
				ErrorCode: int16(GroupCoordinatorNotAvailable),
			})
		} else {
			cr.res.resolve(&findcoordinator.Response{NodeID: 1})
		}
	})

	f.setBroker(1, func(cr connRequest) {
		cr.res.resolve(&heartbeatAPI.Response{})
	})

	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); !errors.Is(err, GroupCoordinatorNotAvailable) {
		t.Fatalf("expected GroupCoordinatorNotAvailable, got %v", err)
	}

	// The failed lookup must not have been cached: the next request
	// resolves the coordinator again and succeeds.
	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err != nil {
		t.Fatalf("heartbeat round trip after failed lookup failed: %v", err)
	}

	if n := atomic.LoadInt32(&findCoordinatorCalls); n != 2 {
		t.Errorf("expected 2 FindCoordinator requests, got %d", n)
	}
}

func TestTransportEvictsDeletedGroups(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var findCoordinatorCalls int32

	f := newFakeConnPool()

	f.setCtrl(func(cr connRequest) {
		atomic.AddInt32(&findCoordinatorCalls, 1)
		cr.res.resolve(&findcoordinator.Response{NodeID: 1})
	})

	f.setBroker(1, func(cr connRequest) {
		switch cr.req.(type) {
		case *deletegroups.Request:
			cr.res.resolve(&deletegroups.Response{
				Responses: []deletegroups.ResponseGroup{
					{GroupID: "test-group"},
				},
			})
		default:
			cr.res.resolve(&heartbeatAPI.Response{})
		}
	})

	// Populate the cache.
	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err != nil {
		t.Fatalf("heartbeat round trip failed: %v", err)
	}

	// Deleting the group must evict the cached coordinator: if the group is
	// recreated it may be assigned to a different broker.
	req := &deletegroups.Request{GroupIDs: []string{"test-group"}}
	if _, err := f.pool.roundTrip(ctx, req); err != nil {
		t.Fatalf("delete groups round trip failed: %v", err)
	}

	if _, err := f.pool.roundTrip(ctx, &heartbeatAPI.Request{GroupID: "test-group"}); err != nil {
		t.Fatalf("heartbeat round trip after delete failed: %v", err)
	}

	if n := atomic.LoadInt32(&findCoordinatorCalls); n != 2 {
		t.Errorf("expected 2 FindCoordinator requests, got %d", n)
	}
}
