//! 播放票据：签发 / 校验（滑动续期）/ 过期清理
//!
//! `<video src>`、外部播放器等无法携带 `Authorization` 头，也不能把 JWT 放进 URL，
//! 所以先用 Bearer 换一个短期、只能读单个文件的不透明票据，再把它放进媒体 URL。

use std::path::PathBuf;
use std::time::{Duration, Instant};

use base64::Engine;
use dashmap::DashMap;
use rand::RngCore;
use serde::Deserialize;

use crate::auth::Uid;

/// 票据用途，决定 TTL
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TicketPurpose {
    /// 浏览器内播放 / 预览
    #[default]
    InBrowser,
    /// 外部播放器：无法重新申请票据，有效期更长
    ExternalPlayer,
}

impl TicketPurpose {
    pub fn ttl(self) -> Duration {
        match self {
            TicketPurpose::InBrowser => Duration::from_secs(30 * 60),
            TicketPurpose::ExternalPlayer => Duration::from_secs(6 * 3600),
        }
    }
}

/// 票据指向的网盘文件（签发时已按 uid 校验过 fs_id 与 path 对应）
#[derive(Debug, Clone)]
pub struct RemoteSource {
    /// 文件所属账号，签发时确定，之后不再变
    pub uid: Uid,
    pub fs_id: u64,
    pub path: String,
    /// 对外提供的大小：加密文件为明文大小
    pub size: u64,
    /// 加密文件才有：播放时解密输出
    pub encryption: Option<RemoteEncryption>,
}

#[derive(Debug, Clone)]
pub struct RemoteEncryption {
    /// 网盘上密文文件的大小
    pub cipher_size: u64,
    /// snapshot 记录的密钥版本；没有 snapshot 时为 None（按 当前 → 历史 密钥盲试）
    pub key_version: Option<u32>,
}

/// 票据指向的下载目录内的本地文件（签发时已规范化并校验在下载目录内）
#[derive(Debug, Clone)]
pub struct LocalSource {
    pub path: PathBuf,
}

#[derive(Debug, Clone)]
pub enum TicketSource {
    Remote(RemoteSource),
    Local(LocalSource),
}

#[derive(Debug, Clone)]
pub struct StreamTicket {
    pub source: TicketSource,
    /// 预先算好的 Content-Type
    pub mime: String,
    pub display_name: String,
    pub purpose: TicketPurpose,
    /// 滑动过期：每次流请求续到 `now + ttl`
    pub expires_at: Instant,
}

#[derive(Default)]
pub struct TicketStore {
    tickets: DashMap<String, StreamTicket>,
}

impl TicketStore {
    /// 签发票据，返回票据 ID。顺带清理已过期的票据
    pub fn issue(
        &self,
        source: TicketSource,
        mime: String,
        display_name: String,
        purpose: TicketPurpose,
    ) -> String {
        let now = Instant::now();
        self.tickets.retain(|_, t| t.expires_at > now);

        let mut raw = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut raw);
        let id = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
        self.tickets.insert(
            id.clone(),
            StreamTicket {
                source,
                mime,
                display_name,
                purpose,
                expires_at: now + purpose.ttl(),
            },
        );
        id
    }

    /// 取有效票据并续期；过期的顺手删除
    pub fn get_and_touch(&self, id: &str) -> Option<StreamTicket> {
        let now = Instant::now();
        let mut entry = self.tickets.get_mut(id)?;
        if entry.expires_at <= now {
            drop(entry);
            self.tickets.remove_if(id, |_, t| t.expires_at <= now);
            return None;
        }
        entry.expires_at = now + entry.purpose.ttl();
        Some(entry.clone())
    }

    /// 吊销某账号的全部网盘文件票据（账号删除时调用）；本地文件票据不属于任何账号
    pub fn revoke_uid(&self, uid: Uid) {
        self.tickets
            .retain(|_, t| !matches!(&t.source, TicketSource::Remote(r) if r.uid == uid));
    }
}

/// 日志里只打印票据前 6 位
pub fn redact(id: &str) -> &str {
    id.get(..6).unwrap_or(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(uid: u64) -> TicketSource {
        TicketSource::Remote(RemoteSource {
            uid: Uid::new(uid),
            fs_id: 1,
            path: "/a.mp4".into(),
            size: 10,
            encryption: None,
        })
    }

    #[test]
    fn test_issue_and_get() {
        let store = TicketStore::default();
        let id = store.issue(
            source(7),
            "video/mp4".into(),
            "a.mp4".into(),
            TicketPurpose::InBrowser,
        );
        assert_eq!(id.len(), 43);
        let t = store.get_and_touch(&id).unwrap();
        assert!(matches!(t.source, TicketSource::Remote(r) if r.uid == Uid::new(7)));
        assert!(store.get_and_touch("nope").is_none());
    }

    #[test]
    fn test_expired_ticket_is_rejected_and_removed() {
        let store = TicketStore::default();
        let id = store.issue(
            source(7),
            "video/mp4".into(),
            "a.mp4".into(),
            TicketPurpose::InBrowser,
        );
        store.tickets.get_mut(&id).unwrap().expires_at = Instant::now();
        assert!(store.get_and_touch(&id).is_none());
        assert!(store.tickets.get(&id).is_none());
    }

    #[test]
    fn test_revoke_uid() {
        let store = TicketStore::default();
        let a = store.issue(source(1), "x".into(), "a".into(), TicketPurpose::InBrowser);
        let b = store.issue(
            source(2),
            "x".into(),
            "b".into(),
            TicketPurpose::ExternalPlayer,
        );
        let local = store.issue(
            TicketSource::Local(LocalSource {
                path: PathBuf::from("/downloads/a.mp4"),
            }),
            "x".into(),
            "c".into(),
            TicketPurpose::InBrowser,
        );
        store.revoke_uid(Uid::new(1));
        assert!(store.get_and_touch(&a).is_none());
        assert!(store.get_and_touch(&b).is_some());
        assert!(store.get_and_touch(&local).is_some());
    }
}
