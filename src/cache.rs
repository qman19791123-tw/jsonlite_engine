//! 有界 LRU 缓存。
//!
//! 只缓存解码后的文档，不缓存整张表；超过预算立即淘汰。
//! 用 `BTreeMap<序号, key>` 维护访问顺序，避免 O(n) 扫描。

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;

use crate::value::Value;

/// 缓存键：Segment 记录位置（与 Python 版一致）。
pub type CacheKey = (String, u64, u64);

#[derive(Clone, Debug, Default, Serialize)]
pub struct CacheStats {
    pub bytes: usize,
    pub max_bytes: usize,
    pub entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub rejected: u64,
    pub hit_rate: f64,
}

struct CacheItem {
    value: Value,
    size: usize,
    tick: u64,
}

/// 有界 LRU 文档缓存。
pub struct BlockCache {
    max_bytes: usize,
    items: HashMap<CacheKey, CacheItem>,
    order: BTreeMap<u64, CacheKey>,
    tick: u64,
    bytes: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
    rejected: u64,
}

impl BlockCache {
    pub fn new(max_bytes: usize) -> Self {
        BlockCache {
            max_bytes,
            items: HashMap::new(),
            order: BTreeMap::new(),
            tick: 0,
            bytes: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
            rejected: 0,
        }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn get(&mut self, key: &CacheKey) -> Option<&Value> {
        if !self.items.contains_key(key) {
            self.misses += 1;
            return None;
        }
        self.hits += 1;
        self.tick += 1;
        let tick = self.tick;
        let old_tick = self.items.get(key).map(|item| item.tick)?;
        self.order.remove(&old_tick);
        self.order.insert(tick, key.clone());
        if let Some(item) = self.items.get_mut(key) {
            item.tick = tick;
        }
        self.items.get(key).map(|item| &item.value)
    }

    pub fn put(&mut self, key: CacheKey, value: Value, size: usize) {
        let size = size.max(1);
        if self.max_bytes == 0 || size > self.max_bytes {
            // 超大文档不进入缓存，避免一次读取把整个缓存挤空。
            self.rejected += 1;
            return;
        }
        if let Some(old) = self.items.remove(&key) {
            self.bytes = self.bytes.saturating_sub(old.size);
            self.order.remove(&old.tick);
        }
        while let Some((&oldest_tick, _)) = self.order.iter().next() {
            if self.bytes + size <= self.max_bytes {
                break;
            }
            if let Some(old_key) = self.order.remove(&oldest_tick) {
                if let Some(old) = self.items.remove(&old_key) {
                    self.bytes = self.bytes.saturating_sub(old.size);
                    self.evictions += 1;
                }
            }
        }
        self.tick += 1;
        self.order.insert(self.tick, key.clone());
        self.items.insert(
            key,
            CacheItem {
                value,
                size,
                tick: self.tick,
            },
        );
        self.bytes += size;
    }

    pub fn clear(&mut self) {
        self.items.clear();
        self.order.clear();
        self.bytes = 0;
    }

    pub fn stats(&self) -> CacheStats {
        let total = self.hits + self.misses;
        CacheStats {
            bytes: self.bytes,
            max_bytes: self.max_bytes,
            entries: self.items.len(),
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
            rejected: self.rejected,
            hit_rate: if total > 0 {
                self.hits as f64 / total as f64
            } else {
                0.0
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> CacheKey {
        (name.to_string(), 0, 0)
    }

    #[test]
    fn 命中与淘汰() {
        let mut cache = BlockCache::new(100);
        cache.put(key("a"), Value::str("x"), 60);
        cache.put(key("b"), Value::str("y"), 60);
        // 总大小 120 > 100，最早插入的 a 被淘汰。
        assert!(cache.get(&key("a")).is_none());
        assert!(cache.get(&key("b")).is_some());
        let stats = cache.stats();
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.rejected, 0);
    }

    #[test]
    fn 超大对象被拒绝() {
        let mut cache = BlockCache::new(10);
        cache.put(key("big"), Value::str("x"), 11);
        assert!(cache.get(&key("big")).is_none());
        assert_eq!(cache.stats().rejected, 1);
    }
}
