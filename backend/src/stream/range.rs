//! HTTP Range 解析（单区间、后缀区间、开放区间）

/// 解析后的请求区间
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeSpec {
    /// 无 Range 或无法按单区间处理（多区间 / 语法不合法）：200 返回全量
    Full,
    /// 闭区间 `[start, end]`：206
    Partial { start: u64, end: u64 },
    /// 区间不可满足：416
    Unsatisfiable,
}

/// 按 RFC 9110 解析 `Range` 头
///
/// - `bytes=N-`、`bytes=N-M`（M 截断到 `size-1`）、`bytes=-K`（最后 K 字节）
/// - 多区间、非 bytes 单位、语法不合法：忽略 Range，按全量处理
/// - 起点越界、`bytes=-0`、`size == 0` 时带 Range：416
pub fn parse_range(header: Option<&str>, size: u64) -> RangeSpec {
    let Some(header) = header else {
        return RangeSpec::Full;
    };
    let Some(spec) = header.trim().strip_prefix("bytes=") else {
        return RangeSpec::Full;
    };
    if spec.contains(',') {
        return RangeSpec::Full;
    }
    let Some((first, last)) = spec.trim().split_once('-') else {
        return RangeSpec::Full;
    };
    let (first, last) = (first.trim(), last.trim());

    if first.is_empty() {
        // 后缀区间：最后 K 字节
        let Ok(suffix) = last.parse::<u64>() else {
            return RangeSpec::Full;
        };
        if suffix == 0 || size == 0 {
            return RangeSpec::Unsatisfiable;
        }
        return RangeSpec::Partial {
            start: size - suffix.min(size),
            end: size - 1,
        };
    }

    let Ok(start) = first.parse::<u64>() else {
        return RangeSpec::Full;
    };
    let end = if last.is_empty() {
        u64::MAX
    } else {
        match last.parse::<u64>() {
            Ok(end) if end >= start => end,
            _ => return RangeSpec::Full,
        }
    };
    if start >= size {
        return RangeSpec::Unsatisfiable;
    }
    RangeSpec::Partial {
        start,
        end: end.min(size - 1),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_no_range_is_full() {
        assert_eq!(parse_range(None, 100), RangeSpec::Full);
    }

    #[test]
    fn test_open_and_closed_range() {
        assert_eq!(
            parse_range(Some("bytes=10-"), 100),
            RangeSpec::Partial { start: 10, end: 99 }
        );
        assert_eq!(
            parse_range(Some("bytes=10-19"), 100),
            RangeSpec::Partial { start: 10, end: 19 }
        );
        // 终点越界截断到 size-1
        assert_eq!(
            parse_range(Some("bytes=90-500"), 100),
            RangeSpec::Partial { start: 90, end: 99 }
        );
    }

    #[test]
    fn test_suffix_range() {
        assert_eq!(
            parse_range(Some("bytes=-10"), 100),
            RangeSpec::Partial { start: 90, end: 99 }
        );
        // 后缀超过文件大小：返回整个文件
        assert_eq!(
            parse_range(Some("bytes=-500"), 100),
            RangeSpec::Partial { start: 0, end: 99 }
        );
        assert_eq!(parse_range(Some("bytes=-0"), 100), RangeSpec::Unsatisfiable);
    }

    #[test]
    fn test_unsatisfiable() {
        assert_eq!(
            parse_range(Some("bytes=100-"), 100),
            RangeSpec::Unsatisfiable
        );
        assert_eq!(parse_range(Some("bytes=0-"), 0), RangeSpec::Unsatisfiable);
        assert_eq!(parse_range(Some("bytes=-5"), 0), RangeSpec::Unsatisfiable);
    }

    #[test]
    fn test_ignored_ranges_fall_back_to_full() {
        for h in [
            "bytes=0-1,5-6",
            "items=0-1",
            "bytes=abc-",
            "bytes=5-2",
            "bytes=",
            "bytes=-x",
        ] {
            assert_eq!(parse_range(Some(h), 100), RangeSpec::Full, "{h}");
        }
    }
}
