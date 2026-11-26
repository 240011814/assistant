package learning

import (
	"fmt"
	"testing"
	"time"

	"backend/model"
)

// seedTrimSource 建一个源并写入 n 条条目 (发布时间从旧到新: id=1 最旧), 返回 source id
func seedTrimSource(t *testing.T, userID uint, n int) uint {
	t.Helper()
	src := model.RSSSource{UserID: userID, Title: fmt.Sprintf("src-%d", userID), URL: fmt.Sprintf("https://example.com/feed-%d-%d", userID, time.Now().UnixNano()), Enabled: true}
	if err := DB.Create(&src).Error; err != nil {
		t.Fatalf("seed source: %v", err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.Local)
	// 分批插入: SQLite 单条语句的绑定变量有上限 (999), 整批 2001 行会超
	const chunk = 500
	for start := 0; start < n; start += chunk {
		end := start + chunk
		if end > n {
			end = n
		}
		items := make([]model.RSSItem, 0, end-start)
		for i := start; i < end; i++ {
			pub := base.Add(time.Duration(i) * time.Hour)
			items = append(items, model.RSSItem{
				UserID:      userID,
				SourceID:    src.ID,
				GUID:        fmt.Sprintf("g-%d-%d-%d", userID, src.ID, i),
				Title:       fmt.Sprintf("item %d", i),
				Link:        fmt.Sprintf("https://example.com/%d/%d/%d", userID, src.ID, i),
				Status:      "unread",
				PublishedAt: &pub,
			})
		}
		if err := DB.Create(&items).Error; err != nil {
			t.Fatalf("seed items: %v", err)
		}
	}
	return src.ID
}
// TestTrimItems 超出上限的源按时间从旧到新删, 未超上限的源不动, 其他用户的源不受影响
func TestTrimItems(t *testing.T) {
	setupRSSTestDB(t)
	const me = uint(2)
	big := seedTrimSource(t, me, 12)
	small := seedTrimSource(t, me, 5)
	other := seedTrimSource(t, 999, 9)

	svc := NewRSSService(nil)
	sources, deleted, err := svc.TrimItems(10)
	if err != nil {
		t.Fatalf("TrimItems: %v", err)
	}
	if sources != 1 || deleted != 2 {
		t.Fatalf("统计异常: sources=%d deleted=%d (期望 1/2)", sources, deleted)
	}

	var cnt int64
	DB.Model(&model.RSSItem{}).Where("source_id = ?", big).Count(&cnt)
	if cnt != 10 {
		t.Fatalf("超限源应剩 10 条, 实际 %d", cnt)
	}
	// 删的是最旧两条: 保留的应是 item 2..11 (发布时间最新)
	var oldest model.RSSItem
	if err := DB.Where("source_id = ?", big).Order("COALESCE(published_at, created_at) ASC").First(&oldest).Error; err != nil {
		t.Fatalf("查询剩余最旧条目: %v", err)
	}
	if oldest.Title != "item 2" {
		t.Fatalf("应保留最新的 10 条, 最旧剩余 %q (期望 item 2)", oldest.Title)
	}
	DB.Model(&model.RSSItem{}).Where("source_id = ?", small).Count(&cnt)
	if cnt != 5 {
		t.Fatalf("未超限的源不应被删 (剩余 %d)", cnt)
	}
	DB.Model(&model.RSSItem{}).Where("user_id = ? AND source_id = ?", 999, other).Count(&cnt)
	if cnt != 9 {
		t.Fatalf("其他用户的源不应被删 (剩余 %d)", cnt)
	}
}

// TestTrimItemsDefaultLimit limit<=0 走默认上限 2000
func TestTrimItemsDefaultLimit(t *testing.T) {
	setupRSSTestDB(t)
	const me = uint(2)
	srcID := seedTrimSource(t, me, 2001)

	svc := NewRSSService(nil)
	if _, deleted, err := svc.TrimItems(0); err != nil {
		t.Fatalf("TrimItems: %v", err)
	} else if deleted != 1 {
		t.Fatalf("默认上限 2000 应删 1 条, 实际 %d", deleted)
	}

	var cnt int64
	DB.Model(&model.RSSItem{}).Where("source_id = ?", srcID).Count(&cnt)
	if cnt != 2000 {
		t.Fatalf("默认上限后应剩 2000 条, 实际 %d", cnt)
	}
}
