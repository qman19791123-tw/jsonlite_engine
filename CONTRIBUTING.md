# Contributing

感謝願意一起完善 JSONLite Engine！

## 開發流程
1. Fork / 建立 branch
2. `cargo test --release`（需要時也跑 `cargo build --release`）
3. 保持引擎通用：不要在核心加入特定產品、業務表名、欄位名或私有資料
4. 提交 PR 說明動機、行為變更、測試方式

## 貢獻範圍歡迎
- 文檔 / 範例 / benchmark
- CLI、HTTP client、管理工具
- 測試、fuzz / 崩潰恢復測試
- 效能分析與索引優化
- 語言綁定（透過穩定 HTTP API 或獨立 adapter）

## 授權
提交即表示你同意以 Apache-2.0 授權你的貢獻。
