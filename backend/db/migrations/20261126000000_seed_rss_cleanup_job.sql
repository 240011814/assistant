-- +goose Up

-- +goose StatementBegin
-- 默认创建 RSS 条目保留上限清理任务: 每日凌晨 4:30 清理, 单个订阅源最多保留 2000 条 (超出的旧条目删除)
-- (保留上限可在定时任务管理页通过 params.limit 调整, 手动"执行一次"也可用)
INSERT IGNORE INTO `job_definitions` (`name`, `task_name`, `cron_expr`, `params`, `enabled`, `max_retries`, `remark`)
VALUES ('rss-item-cleanup', 'rss.cleanup_items', '30 4 * * *', '{"limit":2000}', 1, 0, 'RSS 条目保留上限清理(每日4:30, 单源最多2000条, 自动创建)');
-- +goose StatementEnd

-- +goose Down

-- +goose StatementBegin
DELETE FROM `job_definitions` WHERE `name` = 'rss-item-cleanup' AND `task_name` = 'rss.cleanup_items';
-- +goose StatementEnd
