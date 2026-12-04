package task

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GMWalletApp/epusdt/config"
	"github.com/GMWalletApp/epusdt/internal/testutil"
	"github.com/GMWalletApp/epusdt/model/dao"
	"github.com/GMWalletApp/epusdt/model/data"
	"github.com/GMWalletApp/epusdt/model/mdb"
	"github.com/GMWalletApp/epusdt/model/request"
	"github.com/GMWalletApp/epusdt/model/response"
	"github.com/GMWalletApp/epusdt/model/service"
	"github.com/GMWalletApp/epusdt/util/constant"
	"github.com/dromara/carbon/v2"
)

func TestTronResumeStartBlock(t *testing.T) {
	now := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		latest    int64
		createdAt time.Time
		want      int64
	}{
		{
			name:      "nine seconds is three blocks plus margin",
			latest:    1000,
			createdAt: now.Add(-9 * time.Second),
			want:      1000 - 3 - tronResumeBlockMargin,
		},
		{
			name:      "exact three seconds is one block plus margin",
			latest:    1000,
			createdAt: now.Add(-3 * time.Second),
			want:      1000 - 1 - tronResumeBlockMargin,
		},
		{
			name:      "just created only subtracts margin",
			latest:    1000,
			createdAt: now,
			want:      1000 - tronResumeBlockMargin,
		},
		{
			name:      "future created_at treated as zero elapsed",
			latest:    1000,
			createdAt: now.Add(time.Minute),
			want:      1000 - tronResumeBlockMargin,
		},
		{
			name:      "clamps to block 1",
			latest:    10,
			createdAt: now.Add(-time.Hour),
			want:      1,
		},
		{
			name:      "ceil partial block",
			latest:    1000,
			createdAt: now.Add(-3*time.Second - time.Nanosecond),
			want:      1000 - 2 - tronResumeBlockMargin,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tronResumeStartBlock(tt.latest, tt.createdAt, now)
			if got != tt.want {
				t.Fatalf("tronResumeStartBlock() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestListPendingTronOrdersReturnsOnlyWaiting(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()

	waiting := seedWaitingTronOrder(t, "wait-1", time.Now().Add(-time.Minute))
	paid := seedWaitingTronOrder(t, "paid-1", time.Now().Add(-time.Minute))
	if err := dao.Mdb.Model(paid).Update("status", mdb.StatusPaySuccess).Error; err != nil {
		t.Fatalf("mark paid: %v", err)
	}
	closed := seedWaitingTronOrder(t, "closed-1", time.Now().Add(-time.Minute))
	if err := dao.Mdb.Model(closed).Update("status", mdb.StatusClosed).Error; err != nil {
		t.Fatalf("mark closed: %v", err)
	}

	orders, err := listPendingTronOrders()
	if err != nil {
		t.Fatalf("listPendingTronOrders(): %v", err)
	}
	if len(orders) != 1 || orders[0].TradeId != waiting.TradeId {
		t.Fatalf("pending = %+v, want only %s", orders, waiting.TradeId)
	}
}

func TestCloseOrderReleasesLockAndStopsScan(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)
	data.ResetRpcRuntimeStatsForTest()
	t.Cleanup(data.ResetRpcRuntimeStatsForTest)

	now := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	tronScanNow = func() time.Time { return now }

	rpcCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rpcCalls++
		w.Header().Set("Content-Type", "application/json")
		writeTronBlock(w, 1)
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
	key := &mdb.ApiKey{
		Name:      "close-scan",
		Pid:       "close-scan-pid",
		SecretKey: "close-scan-secret",
		Status:    mdb.ApiKeyStatusEnable,
	}
	if err := dao.Mdb.Create(key).Error; err != nil {
		t.Fatalf("seed api key: %v", err)
	}

	order := seedWaitingTronOrder(t, "close-scan-1", now)
	if err := dao.Mdb.Model(order).Update("api_key_id", key.ID).Error; err != nil {
		t.Fatalf("set api key: %v", err)
	}
	if err := data.LockTransaction(mdb.NetworkTron, order.ReceiveAddress, order.Token, order.TradeId, order.ActualAmount, config.GetOrderExpirationTimeDuration()); err != nil {
		t.Fatalf("lock: %v", err)
	}

	scanner := NewScanner()
	if err := scanner.Init(); err != nil {
		t.Fatalf("Init(): %v", err)
	}
	scanner.poll()
	if rpcCalls == 0 || !scanner.scanning {
		t.Fatalf("pending order did not start scan: calls=%d scanning=%v", rpcCalls, scanner.scanning)
	}

	resp, err := service.CloseMerchantOrder(&request.CloseOrderRequest{TradeId: order.TradeId}, key)
	if err != nil {
		t.Fatalf("CloseMerchantOrder(): %v", err)
	}
	if resp.Result != response.CloseResultClosed || resp.Status != mdb.StatusClosed {
		t.Fatalf("close response = %+v", resp)
	}
	lockTradeID, err := data.GetTradeIdByWalletAddressAndAmountAndToken(mdb.NetworkTron, order.ReceiveAddress, order.Token, order.ActualAmount)
	if err != nil {
		t.Fatalf("lock lookup: %v", err)
	}
	if lockTradeID != "" {
		t.Fatalf("lock still held by %s", lockTradeID)
	}

	before := rpcCalls
	scanner.poll()
	if rpcCalls != before {
		t.Fatalf("poll after close made %d more RPC calls", rpcCalls-before)
	}
	if scanner.scanning || scanner.lastBlock != 0 {
		t.Fatalf("scanner did not stop: lastBlock=%d scanning=%v", scanner.lastBlock, scanner.scanning)
	}

	err = service.OrderProcessing(&request.OrderProcessingRequest{
		ReceiveAddress:     order.ReceiveAddress,
		Token:              order.Token,
		Network:            order.Network,
		TradeId:            order.TradeId,
		Amount:             order.ActualAmount,
		BlockTransactionId: "tx-after-close",
	})
	if !errors.Is(err, constant.OrderStatusConflict) {
		t.Fatalf("OrderProcessing(closed) = %v, want status conflict", err)
	}
	reloaded, err := data.GetOrderInfoByTradeId(order.TradeId)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.Status != mdb.StatusClosed || reloaded.BlockTransactionId != "" {
		t.Fatalf("closed order changed after payment attempt: %+v", reloaded)
	}
}

func TestPaidOrderCannotBeClosed(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()

	key := &mdb.ApiKey{
		Name:      "paid-close",
		Pid:       "paid-close-pid",
		SecretKey: "paid-close-secret",
		Status:    mdb.ApiKeyStatusEnable,
	}
	if err := dao.Mdb.Create(key).Error; err != nil {
		t.Fatalf("seed api key: %v", err)
	}
	order := seedWaitingTronOrder(t, "paid-close-1", time.Now())
	if err := dao.Mdb.Model(order).Updates(map[string]interface{}{
		"api_key_id": key.ID,
		"status":     mdb.StatusPaySuccess,
	}).Error; err != nil {
		t.Fatalf("mark paid: %v", err)
	}
	if err := data.LockTransaction(mdb.NetworkTron, order.ReceiveAddress, order.Token, order.TradeId, order.ActualAmount, config.GetOrderExpirationTimeDuration()); err != nil {
		t.Fatalf("lock: %v", err)
	}

	_, err := service.CloseMerchantOrder(&request.CloseOrderRequest{TradeId: order.TradeId}, key)
	if !errors.Is(err, constant.OrderAlreadyPaid) {
		t.Fatalf("CloseMerchantOrder(paid) = %v, want already paid", err)
	}
	reloaded, err := data.GetOrderInfoByTradeId(order.TradeId)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.Status != mdb.StatusPaySuccess {
		t.Fatalf("status = %d, want paid", reloaded.Status)
	}
	lockTradeID, err := data.GetTradeIdByWalletAddressAndAmountAndToken(mdb.NetworkTron, order.ReceiveAddress, order.Token, order.ActualAmount)
	if err != nil {
		t.Fatalf("lock lookup: %v", err)
	}
	if lockTradeID != order.TradeId {
		t.Fatalf("lock trade_id = %q, want %s", lockTradeID, order.TradeId)
	}
}

func seedWaitingTronOrder(t *testing.T, tradeID string, createdAt time.Time) *mdb.Orders {
	t.Helper()
	order := &mdb.Orders{
		TradeId:        tradeID,
		OrderId:        tradeID,
		Amount:         1,
		ActualAmount:   1,
		Token:          "USDT",
		Network:        mdb.NetworkTron,
		Status:         mdb.StatusWaitPay,
		ReceiveAddress: "TTestTronAddress001",
		BaseModel: mdb.BaseModel{
			CreatedAt: *carbon.NewTime(carbon.CreateFromTimestampMilli(createdAt.UnixMilli())),
		},
	}
	if err := dao.Mdb.Create(order).Error; err != nil {
		t.Fatalf("seed order %s: %v", tradeID, err)
	}
	return order
}
