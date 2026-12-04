package task

import (
	"time"

	"github.com/GMWalletApp/epusdt/model/dao"
	"github.com/GMWalletApp/epusdt/model/mdb"
)

const (
	// 30 blocks (~90s at 3s/block) covers typical TRON block-time variance over a 15-minute order window.
	tronResumeBlockMargin int64 = 30
)

var tronScanNow = time.Now

// tronResumeStartBlock estimates the chain height at createdAt from the current
// tip, using the 3s block interval, then steps back an extra margin.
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

func listPendingTronOrders() ([]mdb.Orders, error) {
	var orders []mdb.Orders
	err := dao.Mdb.Where("network = ? AND status = ?", mdb.NetworkTron, mdb.StatusWaitPay).Find(&orders).Error
	return orders, err
}

func ResetTronScanStateForTest() {
	tronScanNow = time.Now
}
