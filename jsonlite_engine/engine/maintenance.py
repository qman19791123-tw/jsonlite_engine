"""启动自检与离线修复：fsck / repair。

这些函数直接读取 manifest 和 segment，不通过 JsonEngine 打开，
因此 manifest 引用缺失 segment 时也能检查和修复。
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .engine import FORMAT_NAME, FORMAT_VERSION, MANIFEST_FILE, SEGMENTS_DIR, WAL_DIR
from .errors import EngineError, EngineLockedError
from .files import ProcessLock, atomic_write_text
from .segment import Segment
from .wal import WALWriter, read_wal


def _read_manifest(root: Path) -> dict:
    path = root / MANIFEST_FILE
    if not path.is_file():
        raise EngineError(f"manifest.json 不存在：{path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as error:
        raise EngineError(f"manifest.json 无法解析：{error}") from error
    if data.get("format") != FORMAT_NAME:
        raise EngineError(f"不是 jsonlite-engine 数据库：{data.get('format')!r}")
    if int(data.get("version", 0)) != FORMAT_VERSION:
        raise EngineError(f"不支持的 manifest 版本：{data.get('version')!r}")
    return data


def _lock(root: Path) -> ProcessLock:
    lock = ProcessLock(root / ".lock")
    try:
        lock.acquire()
    except OSError as error:
        raise EngineLockedError(f"数据库正在被其他进程使用：{root}") from error
    return lock


def fsck(root: str | Path) -> dict:
    root = Path(root).expanduser().resolve()
    lock = _lock(root)
    try:
        manifest = _read_manifest(root)
        issues: list[str] = []
        warnings: list[str] = []
        segments: list[dict] = []
        valid_segments: list[str] = []
        max_seq = 0
        for relative in manifest.get("segments", []):
            path = root / relative
            if not path.is_file():
                issues.append(f"segment 缺失：{relative}")
                segments.append({"file": relative, "ok": False})
                continue
            try:
                segment = Segment(path)
                count = len(segment.entries)
                max_entry_seq = max((e.seq for e in segment.entries.values()), default=0)
                max_seq = max(max_seq, max_entry_seq)
                segment.close()
                valid_segments.append(relative)
                segments.append(
                    {
                        "file": relative,
                        "ok": True,
                        "records": count,
                        "max_seq": max_entry_seq,
                    }
                )
            except Exception as error:
                issues.append(f"segment 损坏：{relative}：{error}")
                segments.append({"file": relative, "ok": False})

        known = set(manifest.get("segments", []))
        segments_dir = root / SEGMENTS_DIR
        orphans = []
        if segments_dir.is_dir():
            for path in sorted(segments_dir.glob("*.jdb")):
                relative = f"{SEGMENTS_DIR}/{path.name}"
                if relative not in known:
                    orphans.append(relative)
        if orphans:
            warnings.append(f"存在未引用的 segment：{len(orphans)} 个")

        checkpoint = int(manifest.get("checkpoint_lsn", 0))
        if checkpoint < max_seq:
            warnings.append(f"checkpoint_lsn={checkpoint} 小于 segment 最大序号 {max_seq}")
        if checkpoint > max_seq + 1:
            warnings.append("checkpoint_lsn 大于当前 segment 最大序号，可能引用缺失段")

        wal_file = manifest.get("wal_file", "")
        wal_path = root / wal_file if wal_file else None
        wal_info: dict[str, Any] = {"file": wal_file, "ok": False}
        if wal_path is None or not wal_path.is_file():
            issues.append(f"WAL 缺失：{wal_file}")
        else:
            try:
                transactions, max_txid, valid_end = read_wal(wal_path)
                wal_info = {
                    "file": wal_file,
                    "ok": True,
                    "transactions": len(transactions),
                    "max_txid": max_txid,
                    "valid_end": valid_end,
                    "size": wal_path.stat().st_size,
                }
                if valid_end < wal_path.stat().st_size:
                    warnings.append("WAL 尾部存在不完整记录，打开时会截断")
            except Exception as error:
                issues.append(f"WAL 损坏：{error}")

        return {
            "ok": not issues,
            "root": str(root),
            "issues": issues,
            "warnings": warnings,
            "segments": segments,
            "orphan_segments": orphans,
            "wal": wal_info,
            "checkpoint_lsn": checkpoint,
            "manifest_next_lsn": manifest.get("next_lsn"),
            "manifest_segments": list(manifest.get("segments", [])),
            "valid_segments": valid_segments,
            "max_segment_seq": max_seq,
        }
    finally:
        lock.release()


def repair(root: str | Path) -> dict:
    root = Path(root).expanduser().resolve()
    lock = _lock(root)
    try:
        manifest = _read_manifest(root)
        actions: list[str] = []
        warnings: list[str] = []
        valid: list[str] = []
        max_seq = 0
        for relative in list(manifest.get("segments", [])):
            path = root / relative
            if not path.is_file():
                actions.append(f"移除缺失 segment 引用：{relative}")
                continue
            try:
                segment = Segment(path)
                max_seq = max(
                    max_seq,
                    max((entry.seq for entry in segment.entries.values()), default=0),
                )
                segment.close()
                valid.append(relative)
            except Exception as error:
                actions.append(f"移除损坏 segment 引用：{relative}（{error}）")

        checkpoint = max_seq
        old_checkpoint = int(manifest.get("checkpoint_lsn", 0))
        if old_checkpoint != checkpoint:
            actions.append(f"checkpoint_lsn：{old_checkpoint} -> {checkpoint}")
        manifest["segments"] = valid
        manifest["checkpoint_lsn"] = checkpoint
        manifest["next_lsn"] = max(int(manifest.get("next_lsn", 1)), checkpoint + 1, 1)

        wal_rel = manifest.get("wal_file", "")
        wal_path = root / wal_rel if wal_rel else None
        if not wal_rel or wal_path is None or not wal_path.is_file():
            new_rel = f"{WAL_DIR}/wal-{checkpoint:020d}-{os.urandom(6).hex()}.wal"
            WALWriter.create(root / new_rel).close()
            manifest["wal_file"] = new_rel
            actions.append(f"创建新的空 WAL：{new_rel}")
            if old_checkpoint > checkpoint:
                warnings.append("旧 WAL 缺失，部分未归档事务可能无法恢复")
        else:
            try:
                read_wal(wal_path)
            except Exception as error:
                bad = wal_path.with_suffix(wal_path.suffix + ".bad")
                try:
                    wal_path.replace(bad)
                except OSError:
                    pass
                new_rel = f"{WAL_DIR}/wal-{checkpoint:020d}-{os.urandom(6).hex()}.wal"
                WALWriter.create(root / new_rel).close()
                manifest["wal_file"] = new_rel
                actions.append(f"隔离损坏 WAL 为 {bad.name}，创建新 WAL")
                warnings.append(f"损坏 WAL 原因为：{error}")

        text = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        atomic_write_text(root / MANIFEST_FILE, text)
        actions.append("manifest.json 已原子更新")
        return {
            "ok": True,
            "root": str(root),
            "actions": actions,
            "warnings": warnings,
            "segments": valid,
            "checkpoint_lsn": checkpoint,
            "next_lsn": manifest["next_lsn"],
            "wal_file": manifest["wal_file"],
        }
    finally:
        lock.release()
