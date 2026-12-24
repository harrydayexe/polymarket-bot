//! Resolution poll: asks Data API `/v2/resolutions` what became of markets with a pending
//! resolution mark, on the `data_bulk` budget (D12). The engine asks once an hour, so whatever
//! fails here is asked for again then.

use anyhow::Result;
use marcasite::{
    data::{DataClient, ResolutionSelector},
    types::ConditionId,
};
use pm_core::clock::SharedClock;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::event::{Event, ResolutionRow, Stamped};

/// Conditions per `/v2/resolutions` request (the API's limit).
pub const CONDITIONS_PER_REQUEST: usize = 20;

/// Whether the API takes `id`: it refuses a whole request for one malformed id.
fn well_formed(id: &ConditionId) -> bool {
    id.as_str()
        .strip_prefix("0x")
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// The state of `conditions` (at most [CONDITIONS_PER_REQUEST]); one with no row is left out.
async fn fetch(client: &DataClient, conditions: &[ConditionId]) -> Result<Vec<ResolutionRow>> {
    let selector = ResolutionSelector::conditions(conditions.iter().cloned());
    let rows = client.get_resolutions(selector).await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            Some(ResolutionRow {
                condition_id: row.condition_id?,
                status: row.status,
                payouts: row.payouts.unwrap_or_default(),
                resolved_at: row.resolved_at,
            })
        })
        .collect())
}

/// Serves polls until cancelled or the engine is gone, one request at a time.
///
/// # Errors
///
/// Never in practice; the result type matches the other tasks'.
pub async fn resolutions_task(
    client: DataClient,
    clock: SharedClock,
    out: mpsc::Sender<Stamped>,
    mut polls: mpsc::UnboundedReceiver<Vec<ConditionId>>,
    token: CancellationToken,
) -> Result<()> {
    loop {
        let conditions = tokio::select! {
            () = token.cancelled() => return Ok(()),
            poll = polls.recv() => match poll {
                Some(conditions) => conditions,
                None => return Ok(()),
            },
        };
        let (valid, malformed): (Vec<_>, Vec<_>) = conditions.into_iter().partition(well_formed);
        if !malformed.is_empty() {
            tracing::warn!(conditions = ?malformed, "cannot ask for the resolution of malformed ids");
        }
        for chunk in valid.chunks(CONDITIONS_PER_REQUEST) {
            let fetched = tokio::select! {
                () = token.cancelled() => return Ok(()),
                fetched = fetch(&client, chunk) => fetched,
            };
            let rows = match fetched {
                Ok(rows) => rows,
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), conditions = chunk.len(), "resolution poll failed; asking again at the next");
                    continue;
                }
            };
            tracing::debug!(
                asked = chunk.len(),
                rows = rows.len(),
                "resolution poll done"
            );
            if rows.is_empty() {
                continue;
            }
            tokio::select! {
                () = token.cancelled() => return Ok(()),
                sent = out.send(Stamped::at(clock.now(), Event::Resolutions { rows })) => {
                    // The queue closes only when the run is stopping.
                    if sent.is_err() {
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use marcasite::data::ResolutionStatus;
    use pm_core::{clock::SystemClock, test_util::t};
    use serde_json::{Value, json};
    use wiremock::{
        Mock, MockServer, Request, ResponseTemplate,
        matchers::{method, path},
    };

    use super::*;

    fn id(n: usize) -> ConditionId {
        ConditionId::new(format!("0x{n:064x}"))
    }

    fn row(condition: &str, status: &str, payouts: Option<[i64; 2]>) -> Value {
        json!({
            "condition_id": condition,
            "status": status,
            "extended_review": false,
            "was_disputed": false,
            "new_version_q": false,
            "transaction_hash": "",
            "log_index": "",
            "last_update_timestamp": "1970-01-01T00:00:05Z",
            "payouts": payouts,
            "resolved_at": payouts.map(|_| "1970-01-01T00:00:05Z"),
        })
    }

    /// Answers each request with a row per condition asked for; fails one that includes 21.
    async fn server() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v2/resolutions"))
            .respond_with(|request: &Request| {
                let asked = request
                    .url
                    .query_pairs()
                    .find(|(key, _)| key == "condition")
                    .map(|(_, ids)| ids.into_owned())
                    .unwrap();
                if asked.contains(id(21).as_str()) {
                    return ResponseTemplate::new(400);
                }
                let rows: Vec<Value> = asked
                    .split(',')
                    .map(|asked| {
                        if asked == id(1).as_str() {
                            row(asked, "resolved", Some([500_000, 500_000]))
                        } else {
                            row(asked, "active", None)
                        }
                    })
                    .collect();
                ResponseTemplate::new(200).set_body_json(json!({ "data": rows }))
            })
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn polls_go_out_twenty_at_a_time_and_a_failure_does_not_stop_the_rest() {
        let server = server().await;
        let client = DataClient::builder()
            .base_url(server.uri())
            .build()
            .unwrap();
        let (out, mut events) = mpsc::channel(8);
        let (polls_tx, polls) = mpsc::unbounded_channel();
        let token = CancellationToken::new();
        let task = tokio::spawn(resolutions_task(
            client,
            Arc::new(SystemClock),
            out,
            polls,
            token.clone(),
        ));
        // 45 ids and a malformed one: 1-20, 21-40 (which fails) and 41-45.
        let mut conditions: Vec<ConditionId> = (1..=45).map(id).collect();
        conditions.insert(3, ConditionId::new("0xbad"));
        polls_tx.send(conditions).unwrap();
        let mut answers = Vec::new();
        for _ in 0..2 {
            let Event::Resolutions { rows } = events.recv().await.unwrap().event else {
                panic!("only resolutions are sent");
            };
            answers.push(rows);
        }
        assert_eq!((answers[0].len(), answers[1].len()), (20, 5));
        assert_eq!(
            answers[0][0],
            ResolutionRow {
                condition_id: id(1),
                status: ResolutionStatus::Resolved,
                payouts: vec![500_000, 500_000],
                resolved_at: Some(t(5000)),
            }
        );
        assert_eq!(answers[0][1].status, ResolutionStatus::Active);
        assert!(answers[0][1].payouts.is_empty());
        assert_eq!(answers[1][4].condition_id, id(45));
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 3);
        token.cancel();
        task.await.unwrap().unwrap();
    }
}
