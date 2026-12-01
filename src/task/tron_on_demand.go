package task

import (
	"strings"
	"sync"
	"time"

	"github.com/GMWalletApp/epusdt/model/dao"
	"github.com/GMWalletApp/epusdt/model/mdb"
)

const (
	tronScanArmAfter = 5 * time.Second
	// 30 blocks (~90s at 3s/block) covers typical TRON block-time variance over a 15-minute order window.
	tronResumeBlockMargin int64 = 30
)

type tronScanWatch struct {
	firstSeen time.Time
	armed     bool
}

var (
	tronScanMu      sync.Mutex
	tronScanWatches = map[string]*tronScanWatch{}
	tronScanNow     = time.Now
)

// NoteTronCheckoutHeartbeat records cashier check-status traffic for a waiting
// TRON order. The first call stores the first-seen time; a later call at least
// 5 seconds after that marks the trade as needing a TRON block scan.
// Non-TRON and non-waiting orders are ignored.
func NoteTronCheckoutHeartbeat(tradeID, network string, status int) {
	if status != mdb.StatusWaitPay || !strings.EqualFold(strings.TrimSpace(network), mdb.NetworkTron) {
		return
	}
	tradeID = strings.TrimSpace(tradeID)
	if tradeID == "" {
		return
	}
	now := tronScanNow()
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	w, ok := tronScanWatches[tradeID]
	if !ok {
		tronScanWatches[tradeID] = &tronScanWatch{firstSeen: now}
		return
	}
	if !w.armed && !now.Before(w.firstSeen.Add(tronScanArmAfter)) {
		w.armed = true
	}
}

func tronResumeStartBlock(latestNum int64, createdAt, now time.Time) int64 {
	elapsed := now.Sub(createdAt)
	if elapsed < 0 {
		elapsed = 0
	}
	blocks := int64((elapsed + PollInterval - 1) / PollInterval)
	start := latestNum - blocks - tronResumeBlockMargin
	if start < 1 {
		return 1
	}
	return start
}

func syncArmedWaitingTronOrders() ([]mdb.Orders, error) {
	ids := watchedTradeIDs()
	if len(ids) == 0 {
		return nil, nil
	}
	var orders []mdb.Orders
	err := dao.Mdb.Where("trade_id IN ? AND network = ? AND status = ?", ids, mdb.NetworkTron, mdb.StatusWaitPay).
		Find(&orders).Error
	if err != nil {
		return nil, err
	}
	keep := make(map[string]struct{}, len(orders))
	var armed []mdb.Orders
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	for _, order := range orders {
		keep[order.TradeId] = struct{}{}
		if w, ok := tronScanWatches[order.TradeId]; ok && w.armed {
			armed = append(armed, order)
		}
	}
	for id := range tronScanWatches {
		if _, ok := keep[id]; !ok {
			delete(tronScanWatches, id)
		}
	}
	return armed, nil
}

func watchedTradeIDs() []string {
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	ids := make([]string, 0, len(tronScanWatches))
	for id := range tronScanWatches {
		ids = append(ids, id)
	}
	return ids
}

func ResetTronScanStateForTest() {
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	tronScanWatches = map[string]*tronScanWatch{}
	tronScanNow = time.Now
}

func tronTradeArmedForTest(tradeID string) bool {
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	w, ok := tronScanWatches[tradeID]
	return ok && w.armed
}

func tronTradeWatchedForTest(tradeID string) bool {
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	_, ok := tronScanWatches[tradeID]
	return ok
}

func armTronTradeForTest(tradeID string) {
	tronScanMu.Lock()
	defer tronScanMu.Unlock()
	tronScanWatches[tradeID] = &tronScanWatch{firstSeen: tronScanNow().Add(-tronScanArmAfter), armed: true}
}
