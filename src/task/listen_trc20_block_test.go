package task

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GMWalletApp/epusdt/internal/testutil"
	"github.com/GMWalletApp/epusdt/model/dao"
	"github.com/GMWalletApp/epusdt/model/data"
	"github.com/GMWalletApp/epusdt/model/mdb"
)

func TestTronScannerSwitchesNodeAfterFailureThreshold(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	data.ResetRpcFailoverForTest()
	t.Cleanup(data.ResetRpcFailoverForTest)

	primary := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Url:     "https://primary-tron.example.com",
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  100,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	backup := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Url:     "https://backup-tron.example.com",
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  1,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	if err := dao.Mdb.Create(primary).Error; err != nil {
		t.Fatalf("seed primary rpc_node: %v", err)
	}
	if err := dao.Mdb.Create(backup).Error; err != nil {
		t.Fatalf("seed backup rpc_node: %v", err)
	}

	scanner := NewScanner()
	scanner.useRpcNode(primary)
	for i := 0; i < data.RpcFailoverThreshold-1; i++ {
		scanner.recordRpcFailure("test")
		if scanner.nodeID != primary.ID {
			t.Fatalf("node switched before threshold to id=%d", scanner.nodeID)
		}
	}

	scanner.recordRpcFailure("test")
	if scanner.nodeID != backup.ID {
		t.Fatalf("scanner node id = %d, want backup id=%d", scanner.nodeID, backup.ID)
	}
	if scanner.baseURL != backup.Url {
		t.Fatalf("scanner baseURL = %q, want %q", scanner.baseURL, backup.Url)
	}
}

func TestTronScannerStopsOnHistoricalBlockFetchError(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	data.ResetRpcFailoverForTest()
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcFailoverForTest)
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	node := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  1,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	if err := dao.Mdb.Create(node).Error; err != nil {
		t.Fatalf("seed rpc_node: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/wallet/getnowblock":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"block_header": map[string]interface{}{
					"raw_data": map[string]interface{}{
						"number":    3,
						"timestamp": int64(1000),
					},
				},
				"transactions": []interface{}{},
			})
		case "/wallet/getblockbynum":
			http.Error(w, "temporary", http.StatusBadGateway)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	node.Url = server.URL
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)
	seedWaitingTronOrder(t, "hist-fail-1", time.Now().Add(-time.Minute))

	scanner := NewScanner()
	scanner.useRpcNode(node)
	scanner.lastBlock = 1
	scanner.scanning = true

	scanner.poll()
	if scanner.lastBlock != 1 {
		t.Fatalf("lastBlock = %d, want 1 so failed block is retried", scanner.lastBlock)
	}
	tron := data.SnapshotRpcRuntimeStats()[mdb.NetworkTron]
	if tron.LatestBlockHeight != 3 {
		t.Fatalf("latest block height = %d, want 3 from getnowblock", tron.LatestBlockHeight)
	}
	if tron.LastProcessedBlock != 0 || tron.ProcessedBlockCount != 0 || !tron.LastProcessedAt.IsZero() {
		t.Fatalf("failed poll recorded processing progress: %+v", tron)
	}
}

func TestTronProcessingProgressAdvancesOnlyAfterSuccessfulProcess(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	data.ResetRpcFailoverForTest()
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcFailoverForTest)
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/wallet/getnowblock":
			writeTronBlock(w, 5)
		case "/wallet/getblockbynum":
			var req struct {
				Num int64 `json:"num"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			writeTronBlock(w, req.Num)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	node := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Url:     server.URL,
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  1,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	if err := dao.Mdb.Create(node).Error; err != nil {
		t.Fatalf("seed rpc_node: %v", err)
	}

	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)

	scanner := NewScanner()
	if err := scanner.Init(); err != nil {
		t.Fatalf("Init(): %v", err)
	}
	if scanner.lastBlock != 0 || scanner.scanning {
		t.Fatalf("Init() started scanning: lastBlock=%d scanning=%v", scanner.lastBlock, scanner.scanning)
	}
	tip := data.SnapshotRpcRuntimeStats()[mdb.NetworkTron]
	if tip.LatestBlockHeight != 0 || !tip.LastSyncAt.IsZero() || tip.SuccessCount != 0 {
		t.Fatalf("Init() contacted RPC: %+v", tip)
	}

	seedWaitingTronOrder(t, "progress-1", time.Now().Add(-time.Minute))

	before := time.Now()
	scanner.poll()
	if scanner.lastBlock != 5 {
		t.Fatalf("lastBlock after processing = %d, want 5", scanner.lastBlock)
	}
	if !scanner.scanning {
		t.Fatal("scanner is not scanning after pending order poll")
	}
	processed := data.SnapshotRpcRuntimeStats()[mdb.NetworkTron]
	if processed.LastProcessedBlock != 5 {
		t.Fatalf("last processed block = %d, want 5", processed.LastProcessedBlock)
	}
	// Resume from created_at with margin starts at block 1, so blocks 1-5 are processed.
	if processed.ProcessedBlockCount != 5 {
		t.Fatalf("processed block count = %d, want 5", processed.ProcessedBlockCount)
	}
	if processed.LastProcessedAt.Before(before) {
		t.Fatalf("last processed at = %s, want after %s", processed.LastProcessedAt, before)
	}
	if processed.LatestBlockHeight != 5 {
		t.Fatalf("latest block height = %d, want 5", processed.LatestBlockHeight)
	}

	scanner.poll()
	caughtUp := data.SnapshotRpcRuntimeStats()[mdb.NetworkTron]
	if scanner.lastBlock != 5 {
		t.Fatalf("lastBlock after caught-up poll = %d, want 5", scanner.lastBlock)
	}
	if caughtUp.ProcessedBlockCount != 5 || caughtUp.LastProcessedBlock != 5 {
		t.Fatalf("caught-up poll recorded extra progress: %+v", caughtUp)
	}

	scanner.lastBlock = 3
	before = time.Now()
	scanner.poll()
	if scanner.lastBlock != 5 {
		t.Fatalf("lastBlock after catch-up processing = %d, want 5", scanner.lastBlock)
	}
	again := data.SnapshotRpcRuntimeStats()[mdb.NetworkTron]
	if again.LastProcessedBlock != 5 {
		t.Fatalf("last processed block = %d, want 5", again.LastProcessedBlock)
	}
	if again.ProcessedBlockCount != 7 {
		t.Fatalf("processed block count = %d, want 7", again.ProcessedBlockCount)
	}
	if again.LastProcessedAt.Before(before) {
		t.Fatalf("last processed at = %s, want after %s", again.LastProcessedAt, before)
	}
}

func writeTronBlock(w http.ResponseWriter, number int64) {
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"block_header": map[string]interface{}{
			"raw_data": map[string]interface{}{
				"number":    number,
				"timestamp": int64(1000),
			},
		},
		"transactions": []interface{}{},
	})
}

func TestTronRPCRecordsRuntimeStats(t *testing.T) {
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/wallet/getnowblock":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"block_header": map[string]interface{}{
					"raw_data": map[string]interface{}{
						"number":    10,
						"timestamp": int64(1000),
					},
				},
				"transactions": []interface{}{},
			})
		case "/wallet/getblockbynum":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"block_header": map[string]interface{}{
					"raw_data": map[string]interface{}{
						"number":    9,
						"timestamp": int64(1000),
					},
				},
				"transactions": []interface{}{},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	if _, err := GetNowBlock(server.URL, ""); err != nil {
		t.Fatalf("GetNowBlock(): %v", err)
	}
	if _, err := GetBlockByNum(server.URL, "", 9); err != nil {
		t.Fatalf("GetBlockByNum(): %v", err)
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "temporary", http.StatusBadGateway)
	}))
	defer failing.Close()
	if _, err := GetBlockByNum(failing.URL, "", 8); err == nil {
		t.Fatal("GetBlockByNum() error = nil, want failure")
	}

	stats := data.SnapshotRpcRuntimeStats()
	tron := stats[mdb.NetworkTron]
	if tron.SuccessCount != 2 {
		t.Fatalf("tron success_count = %d, want 2", tron.SuccessCount)
	}
	if tron.FailureCount != 1 {
		t.Fatalf("tron failure_count = %d, want 1", tron.FailureCount)
	}
	if tron.LatestBlockHeight != 10 {
		t.Fatalf("tron latest_block_height = %d, want 10", tron.LatestBlockHeight)
	}
	if tron.LastSyncAt.IsZero() {
		t.Fatal("tron last_sync_at is zero")
	}
}

func TestTronPollIdleDoesNotCallRPC(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	rpcCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rpcCalls++
		http.Error(w, "should not be called", http.StatusInternalServerError)
	}))
	defer server.Close()

	node := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Url:     server.URL,
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  1,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	if err := dao.Mdb.Create(node).Error; err != nil {
		t.Fatalf("seed rpc_node: %v", err)
	}

	scanner := NewScanner()
	if err := scanner.Init(); err != nil {
		t.Fatalf("Init(): %v", err)
	}
	if rpcCalls != 0 {
		t.Fatalf("Init() RPC calls = %d, want 0", rpcCalls)
	}

	paid := seedWaitingTronOrder(t, "idle-paid", time.Now())
	if err := dao.Mdb.Model(paid).Update("status", mdb.StatusPaySuccess).Error; err != nil {
		t.Fatalf("mark paid: %v", err)
	}
	expired := seedWaitingTronOrder(t, "idle-expired", time.Now())
	if err := dao.Mdb.Model(expired).Update("status", mdb.StatusExpired).Error; err != nil {
		t.Fatalf("mark expired: %v", err)
	}
	closed := seedWaitingTronOrder(t, "idle-closed", time.Now())
	if err := dao.Mdb.Model(closed).Update("status", mdb.StatusClosed).Error; err != nil {
		t.Fatalf("mark closed: %v", err)
	}
	otherNet := seedWaitingTronOrder(t, "idle-bsc", time.Now())
	if err := dao.Mdb.Model(otherNet).Update("network", mdb.NetworkBsc).Error; err != nil {
		t.Fatalf("mark bsc: %v", err)
	}

	scanner.poll()
	if rpcCalls != 0 {
		t.Fatalf("poll() RPC calls without a pending TRON order = %d, want 0", rpcCalls)
	}
	if scanner.scanning || scanner.lastBlock != 0 {
		t.Fatalf("idle poll started scanning: lastBlock=%d scanning=%v", scanner.lastBlock, scanner.scanning)
	}
	stats := data.SnapshotRpcRuntimeStats()[mdb.NetworkTron]
	if stats.SuccessCount != 0 || stats.FailureCount != 0 {
		t.Fatalf("idle poll recorded RPC stats: %+v", stats)
	}
}

func TestTronPollStartsFromPendingOrderWithoutCheckStatus(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	now := time.Date(2026, 12, 1, 3, 0, 0, 0, time.UTC)
	tronScanNow = func() time.Time { return now }
	createdAt := now.Add(-9 * time.Second)
	latest := int64(1000)
	wantStart := tronResumeStartBlock(latest, createdAt, now)
	if wantStart != 1000-3-tronResumeBlockMargin {
		t.Fatalf("wantStart = %d, unexpected fixture", wantStart)
	}

	var requested []int64
	getNow := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/wallet/getnowblock":
			getNow++
			writeTronBlock(w, latest)
		case "/wallet/getblockbynum":
			var req struct {
				Num int64 `json:"num"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			requested = append(requested, req.Num)
			writeTronBlock(w, req.Num)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	node := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Url:     server.URL,
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  1,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	if err := dao.Mdb.Create(node).Error; err != nil {
		t.Fatalf("seed rpc_node: %v", err)
	}

	seedWaitingTronOrder(t, "resume-1", createdAt)

	scanner := NewScanner()
	if err := scanner.Init(); err != nil {
		t.Fatalf("Init(): %v", err)
	}
	scanner.poll()
	if getNow != 1 {
		t.Fatalf("getnowblock calls = %d, want 1", getNow)
	}
	if len(requested) == 0 || requested[0] != wantStart {
		t.Fatalf("first getblockbynum = %v, want start %d", requested, wantStart)
	}
	if requested[len(requested)-1] != latest-1 {
		t.Fatalf("last getblockbynum = %d, want %d", requested[len(requested)-1], latest-1)
	}
	if scanner.lastBlock != latest {
		t.Fatalf("lastBlock = %d, want %d", scanner.lastBlock, latest)
	}
}

func TestTronPollStopsWhenNoPendingOrders(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	rpcCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rpcCalls++
		w.Header().Set("Content-Type", "application/json")
		writeTronBlock(w, 20)
	}))
	defer server.Close()

	node := &mdb.RpcNode{
		Network: mdb.NetworkTron,
		Url:     server.URL,
		Type:    mdb.RpcNodeTypeHttp,
		Weight:  1,
		Enabled: true,
		Purpose: mdb.RpcNodePurposeGeneral,
		Status:  mdb.RpcNodeStatusOk,
	}
	if err := dao.Mdb.Create(node).Error; err != nil {
		t.Fatalf("seed rpc_node: %v", err)
	}

	order := seedWaitingTronOrder(t, "end-1", time.Now().Add(-time.Minute))

	scanner := NewScanner()
	if err := scanner.Init(); err != nil {
		t.Fatalf("Init(): %v", err)
	}
	scanner.poll()
	if rpcCalls == 0 {
		t.Fatal("pending poll made no RPC calls")
	}
	if !scanner.scanning {
		t.Fatal("scanner is not scanning after pending order poll")
	}

	if err := dao.Mdb.Model(order).Update("status", mdb.StatusExpired).Error; err != nil {
		t.Fatalf("expire order: %v", err)
	}
	before := rpcCalls
	scanner.poll()
	if rpcCalls != before {
		t.Fatalf("poll after expire made %d more RPC calls", rpcCalls-before)
	}
	if scanner.scanning || scanner.lastBlock != 0 {
		t.Fatalf("scanner did not return to idle: lastBlock=%d scanning=%v", scanner.lastBlock, scanner.scanning)
	}
}
