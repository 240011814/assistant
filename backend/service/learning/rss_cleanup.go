package learning

import (
	"log"

	"backend/model"
)

// RSS 条目保留上限 (定时任务 rss.cleanup_items): 单个订阅源最多保留的条目数, 超出的从旧到新删除
const (
	// RSSItemRetentionDefault 默认保留条目数 (任务 params.limit 未配置时生效)
	RSSItemRetentionDefault = 2000
	// rssTrimBatch 单批删除的条目 id 上限 (分批删, 避免大事务锁表)
	rssTrimBatch = 1000
)

// TrimItems 清理超出单源保留上限的条目: 每个订阅源最多保留 limit 条, 超出的按时间从旧到新删除
// (发布时间缺失用创建时间兜底, 与列表默认排序同口径)。limit <= 0 用默认 RSSItemRetentionDefault。
// 返回 (有条目被删除的源数, 删除条目数); 单源失败记日志不中断, 汇总首个错误返回。
func (s *RSSService) TrimItems(limit int) (int, int64, error) {
	if limit <= 0 {
		limit = RSSItemRetentionDefault
	}

	// 字段必须导出, 否则 GORM Scan 映射不到列
	type itemRef struct {
		UserID   uint
		SourceID uint
	}
	var refs []itemRef
	if err := DB.Model(&model.RSSItem{}).
		Select("DISTINCT user_id, source_id").
		Order("user_id, source_id").
		Scan(&refs).Error; err != nil {
		return 0, 0, err
	}

	var (
		total          int64
		trimmedSources int
		firstErr       error
	)
	for _, ref := range refs {
		n, err := trimSourceItems(ref.UserID, ref.SourceID, limit)
		if err != nil {
			log.Printf("[rss.cleanup] 源 %d (用户 %d) 清理失败: %v", ref.SourceID, ref.UserID, err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if n > 0 {
			trimmedSources++
		}
		total += n
	}
	if total > 0 {
		log.Printf("[rss.cleanup] 完成: %d 个源超出上限, 共删除 %d 条 (上限 %d)", trimmedSources, total, limit)
	}
	return trimmedSources, total, firstErr
}

// trimSourceItems 单个源裁剪到最多 limit 条, 返回删除条数
func trimSourceItems(userID, sourceID uint, limit int) (int64, error) {
	maxKeep := int64(limit)
	var count int64
	if err := DB.Model(&model.RSSItem{}).
		Where("user_id = ? AND source_id = ?", userID, sourceID).
		Count(&count).Error; err != nil {
		return 0, err
	}
	if count <= maxKeep {
		return 0, nil
	}
	excess := count - maxKeep

	var total int64
	for total < excess {
		n := excess - total
		if n > rssTrimBatch {
			n = rssTrimBatch
		}
		// 先取最旧的 n 条 id 再按 id 删: MySQL 不允许 DELETE 的子查询直接引用被删表,
		// 分批也保证单事务规模可控
		var ids []uint
		if err := DB.Model(&model.RSSItem{}).
			Where("user_id = ? AND source_id = ?", userID, sourceID).
			Order("COALESCE(published_at, created_at) ASC, id ASC").
			Limit(int(n)).
			Pluck("id", &ids).Error; err != nil {
			return total, err
		}
		if len(ids) == 0 {
			break
		}
		res := DB.Where("id IN ?", ids).Delete(&model.RSSItem{})
		if res.Error != nil {
			return total, res.Error
		}
		total += res.RowsAffected
		if len(ids) < int(n) {
			// 并发下已取不到足额可删条目 (抓取/删除同时进行), 重新统计会在下轮收敛
			break
		}
	}
	return total, nil
}
