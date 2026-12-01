package task

import (
	"testing"
	"time"

	"github.com/GMWalletApp/epusdt/internal/testutil"
	"github.com/GMWalletApp/epusdt/model/dao"
	"github.com/GMWalletApp/epusdt/model/mdb"
	"github.com/dromara/carbon/v2"
)

func TestNoteTronCheckoutHeartbeatFirstQueryDoesNotArm(t *testing.T) {
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)

	now := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	tronScanNow = func() time.Time { return now }

	NoteTronCheckoutHeartbeat("trade-1", mdb.NetworkTron, mdb.StatusWaitPay)
	if !tronTradeWatchedForTest("trade-1") {
		t.Fatal("first query did not record trade")
	}
	if tronTradeArmedForTest("trade-1") {
		t.Fatal("first query armed the trade")
	}
}

func TestNoteTronCheckoutHeartbeatArmsAfterFiveSeconds(t *testing.T) {
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)

	now := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	tronScanNow = func() time.Time { return now }

	NoteTronCheckoutHeartbeat("trade-1", mdb.NetworkTron, mdb.StatusWaitPay)

	now = now.Add(tronScanArmAfter - time.Nanosecond)
	NoteTronCheckoutHeartbeat("trade-1", mdb.NetworkTron, mdb.StatusWaitPay)
	if tronTradeArmedForTest("trade-1") {
		t.Fatal("armed before 5 seconds")
	}

	now = now.Add(time.Nanosecond)
	NoteTronCheckoutHeartbeat("trade-1", mdb.NetworkTron, mdb.StatusWaitPay)
	if !tronTradeArmedForTest("trade-1") {
		t.Fatal("not armed at exactly 5 seconds")
	}
}

func TestNoteTronCheckoutHeartbeatIgnoresNonTronAndNonWaiting(t *testing.T) {
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)

	now := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	tronScanNow = func() time.Time { return now }

	NoteTronCheckoutHeartbeat("bsc-1", mdb.NetworkBsc, mdb.StatusWaitPay)
	NoteTronCheckoutHeartbeat("arb-1", mdb.NetworkArbitrum, mdb.StatusWaitPay)
	NoteTronCheckoutHeartbeat("paid-1", mdb.NetworkTron, mdb.StatusPaySuccess)
	NoteTronCheckoutHeartbeat("exp-1", mdb.NetworkTron, mdb.StatusExpired)
	NoteTronCheckoutHeartbeat("sel-1", mdb.NetworkTron, mdb.StatusWaitSelect)

	now = now.Add(tronScanArmAfter)
	NoteTronCheckoutHeartbeat("bsc-1", mdb.NetworkBsc, mdb.StatusWaitPay)
	NoteTronCheckoutHeartbeat("arb-1", mdb.NetworkArbitrum, mdb.StatusWaitPay)
	NoteTronCheckoutHeartbeat("paid-1", mdb.NetworkTron, mdb.StatusPaySuccess)
	NoteTronCheckoutHeartbeat("exp-1", mdb.NetworkTron, mdb.StatusExpired)
	NoteTronCheckoutHeartbeat("sel-1", mdb.NetworkTron, mdb.StatusWaitSelect)

	for _, id := range []string{"bsc-1", "arb-1", "paid-1", "exp-1", "sel-1"} {
		if tronTradeWatchedForTest(id) || tronTradeArmedForTest(id) {
			t.Fatalf("non-TRON or non-waiting trade %s was recorded", id)
		}
	}
}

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

func TestSyncArmedWaitingTronOrdersRemovesFinishedMarks(t *testing.T) {
	cleanup := testutil.SetupTestDatabases(t)
	defer cleanup()
	ResetTronScanStateForTest()
	t.Cleanup(ResetTronScanStateForTest)

	waiting := seedWaitingTronOrder(t, "wait-1", time.Now().Add(-time.Minute))
	paid := seedWaitingTronOrder(t, "paid-1", time.Now().Add(-time.Minute))
	if err := dao.Mdb.Model(paid).Update("status", mdb.StatusPaySuccess).Error; err != nil {
		t.Fatalf("mark paid: %v", err)
	}
	armTronTradeForTest(waiting.TradeId)
	armTronTradeForTest(paid.TradeId)

	orders, err := syncArmedWaitingTronOrders()
	if err != nil {
		t.Fatalf("syncArmedWaitingTronOrders(): %v", err)
	}
	if len(orders) != 1 || orders[0].TradeId != waiting.TradeId {
		t.Fatalf("armed waiting = %+v, want only %s", orders, waiting.TradeId)
	}
	if !tronTradeArmedForTest(waiting.TradeId) {
		t.Fatal("waiting trade mark was removed")
	}
	if tronTradeWatchedForTest(paid.TradeId) {
		t.Fatal("paid trade mark was not removed")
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
