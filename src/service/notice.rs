//! The notice insert and collapse that a settle and a reap share (plan, "The
//! notice"; D47).
//!
//! - **Below the cap, every refusal is its own notice**, with its own key and
//!   summary.
//! - **At the cap, like refusals collapse.** When the project holds
//!   `notices.perProjectCap` pending notices or more, a refusal raises
//!   `collapsed_count` on the newest pending notice of the same
//!   `(user, project, collapse_key)` and inserts no row. With no such notice,
//!   the count rises on the overflow notice of the same `(user, project)`,
//!   inserted if absent. The cap counts the project; the notice stays
//!   addressed to its user.
//! - **The cap is soft.** The count is a plain `COUNT`, with no lock: a
//!   locking read on a missing row and the shared-to-exclusive upgrade after
//!   it cycle into 1213 (`the-audit-module.md:460-470`). Concurrent settles can
//!   pass the cap by the number of settling `write` replicas, and can insert
//!   one overflow notice each.
//! - **Updates run in ascending `seq`.** [`write`] first decides where every
//!   refusal goes, then updates the existing notices in `seq` order, so two
//!   transactions that collapse into the same notices lock them in one order.
//!   Inserts come after the updates.
//! - **A collapse never lands on a delivered notice.** A delivered notice is
//!   deleted (ADR-1701 QQ4, stage QU4). If a collapse `UPDATE` changes no row,
//!   the refusals it carried are inserted as a notice of their own.
//!
//! THE COLLAPSE KEY is `SHA2('<kind>|<target>|<reason>', 256)`, with `kind`
//! and `target` as their decimal enum numbers (`1|1|FAILED_PRECONDITION` for a
//! refused memory create), and `SHA2('overflow', 256)` for the overflow
//! notice. The engine computes it, so no hash crate is linked for it.
//!
//! The caller of [`write`] holds the job rows it settles or reaps, locked, so
//! each statement here runs after the transaction's first locking statement
//! (ADR-1852). The transaction is READ COMMITTED, so each plain read sees the
//! newest committed notice set.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;

use sqlx::MySqlConnection;

use super::handlers::Fail;
use super::Hooks;

/// `queue.v1.NoticeKind.WRITE_FAILED`, the only kind `queue-db` stores.
const KIND_WRITE_FAILED: u8 = 1;

/// The reason of a job that reached its attempts (plan, "The notice").
pub const GAVE_UP: &str = "GAVE_UP";

/// The most bytes a notice's `detail` holds (the column's width).
pub const DETAIL_BYTES: usize = 1024; // ADR-0569-EXCEPTION(CB): the schema's column width, not a knob.

/// The collapse key's text for the overflow notice.
const OVERFLOW: &str = "overflow";

/// One refusal to record: what the job row says, and why it failed.
#[derive(Debug, Clone)]
pub struct Refusal {
    pub user_id: String,
    pub project_id: String,
    pub origin_instance_id: Option<String>,
    pub target: u8,
    pub summary: String,
    pub idem_key: String,
    pub reason: String,
    pub detail: String,
    pub target_urn: Option<String>,
}

impl Refusal {
    fn collapse_text(&self) -> String {
        format!("{KIND_WRITE_FAILED}|{}|{}", self.target, self.reason)
    }
}

/// Cut `text` to at most `max` bytes, on a character boundary.
pub fn cap(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// A notice this call inserts: the first refusal it carries, its collapse
/// text and how many refusals it counts.
struct Fresh {
    first: usize,
    key: String,
    count: u32,
}

/// Where one refusal goes.
#[derive(Clone, Copy)]
enum Dest {
    Existing(u64),
    Fresh(usize),
}

/// The newest stored notice of each `(user, project, collapse text)` looked
/// up so far.
type Newest = HashMap<(String, String, String), Option<u64>>;

/// Record `refusals` as notices, collapsing at `per_project_cap`. Returns how
/// many refusals were recorded, inserted or collapsed: all of them.
pub async fn write(
    conn: &mut MySqlConnection,
    per_project_cap: u64,
    hooks: &Hooks,
    refusals: &[Refusal],
) -> Result<u32, Fail> {
    let mut pending: HashMap<String, u64> = HashMap::new();
    let mut newest: Newest = HashMap::new();
    let mut fresh: Vec<Fresh> = Vec::new();
    let mut raise: BTreeMap<u64, (usize, u32)> = BTreeMap::new();

    for (i, r) in refusals.iter().enumerate() {
        let count = match pending.get(&r.project_id) {
            Some(n) => *n,
            None => {
                let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM notice WHERE project_id = ?")
                    .bind(&r.project_id)
                    .fetch_one(&mut *conn)
                    .await?;
                let n = n.max(0) as u64;
                pending.insert(r.project_id.clone(), n);
                n
            }
        };
        let dest = if count < per_project_cap {
            None
        } else {
            match find(conn, &mut newest, &fresh, refusals, r, r.collapse_text()).await? {
                Some(d) => Some(d),
                None => find(conn, &mut newest, &fresh, refusals, r, OVERFLOW.into()).await?,
            }
        };
        match dest {
            Some(Dest::Fresh(f)) => fresh[f].count += 1,
            Some(Dest::Existing(seq)) => raise.entry(seq).or_insert((i, 0)).1 += 1,
            None => {
                let key = if count < per_project_cap {
                    r.collapse_text()
                } else {
                    OVERFLOW.into()
                };
                fresh.push(Fresh {
                    first: i,
                    key,
                    count: 1,
                });
                *pending.entry(r.project_id.clone()).or_default() += 1;
            }
        }
    }

    // Ascending `seq`: one lock order for every settle and reap.
    for (seq, (first, count)) in raise {
        let changed =
            sqlx::query("UPDATE notice SET collapsed_count = collapsed_count + ? WHERE seq = ?")
                .bind(count)
                .bind(seq)
                .execute(&mut *conn)
                .await?
                .rows_affected();
        if hooks.record_notice_updates.load(Ordering::Relaxed) {
            hooks
                .notice_updates
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(seq);
        }
        if changed == 0 {
            // Delivered meanwhile: the refusals become a notice of their own.
            let key = refusals[first].collapse_text();
            insert(conn, &refusals[first], &key, count).await?;
        }
    }
    for f in &fresh {
        insert(conn, &refusals[f.first], &f.key, f.count).await?;
    }
    Ok(refusals.len() as u32)
}

/// The newest notice of `(r.user_id, r.project_id, key)`: one this call
/// inserts (always newer than a stored one), else the stored one.
async fn find(
    conn: &mut MySqlConnection,
    newest: &mut Newest,
    fresh: &[Fresh],
    refusals: &[Refusal],
    r: &Refusal,
    key: String,
) -> Result<Option<Dest>, Fail> {
    if let Some(f) = fresh.iter().rposition(|f| {
        let o = &refusals[f.first];
        f.key == key && o.user_id == r.user_id && o.project_id == r.project_id
    }) {
        return Ok(Some(Dest::Fresh(f)));
    }
    let slot = (r.user_id.clone(), r.project_id.clone(), key);
    if let Some(found) = newest.get(&slot) {
        return Ok(found.map(Dest::Existing));
    }
    let found: Option<u64> = sqlx::query_scalar(
        "SELECT seq FROM notice
          WHERE user_id = ? AND project_id = ? AND collapse_key = UNHEX(SHA2(?, 256))
          ORDER BY seq DESC LIMIT 1",
    )
    .bind(&slot.0)
    .bind(&slot.1)
    .bind(&slot.2)
    .fetch_optional(&mut *conn)
    .await?;
    newest.insert(slot, found);
    Ok(found.map(Dest::Existing))
}

async fn insert(
    conn: &mut MySqlConnection,
    r: &Refusal,
    key: &str,
    count: u32,
) -> Result<(), Fail> {
    sqlx::query(
        "INSERT INTO notice (id, kind, user_id, project_id, origin_instance_id, target, summary,
                             reason, detail, idem_key, target_urn, collapse_key,
                             collapsed_count, created_at)
         VALUES (CONCAT('yadgar:notice:', UUID_v7()), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                 UNHEX(SHA2(?, 256)), ?, NOW(6))",
    )
    .bind(KIND_WRITE_FAILED)
    .bind(&r.user_id)
    .bind(&r.project_id)
    .bind(&r.origin_instance_id)
    .bind(r.target)
    .bind(&r.summary)
    .bind(&r.reason)
    .bind(cap(&r.detail, DETAIL_BYTES))
    .bind(&r.idem_key)
    .bind(&r.target_urn)
    .bind(key)
    .bind(count)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Whether the hook asks a `REFUSED` settle to fail before its delete.
pub(crate) fn fail_before_delete(hooks: &Hooks) -> bool {
    hooks.fail_refused_delete.load(Ordering::SeqCst)
}

#[cfg(test)]
mod tests {
    use super::cap;

    #[test]
    fn cap_cuts_on_a_character_boundary() {
        assert_eq!(cap("abc", 5), "abc");
        assert_eq!(cap("abcdef", 3), "abc");
        assert_eq!(cap("éé", 3), "é");
        assert_eq!(cap("", 0), "");
    }
}
