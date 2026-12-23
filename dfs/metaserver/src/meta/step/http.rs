//! Steps between nodes over HTTP: POST `<url of the node>/raft/step`, with the
//! step in the body and its outcome in the response. The caller secures both
//! ends, as for the messages of the Raft groups (`HttpTransport`).

use super::*;
use std::collections::HashMap;

/// For the whole request. The step may be done although this has passed; the
/// router then sends it again.
const TIMEOUT: Duration = Duration::from_secs(10);

type Outcome = std::result::Result<Done, KvError>;

pub struct HttpPeers {
    client: reqwest::Client,
    urls: std::sync::RwLock<HashMap<NodeId, String>>,
}

impl HttpPeers {
    /// `client` authenticates both ends.
    pub fn new(client: reqwest::Client, urls: HashMap<NodeId, String>) -> Self {
        let urls = std::sync::RwLock::new(urls);
        HttpPeers { client, urls }
    }

    pub fn set_url(&self, node: NodeId, url: String) {
        self.urls.write().expect("Lock poisoned").insert(node, url);
    }

    /// Has the node `to` do a step wherever it is to be done. For a node that
    /// does not know all the others yet.
    pub async fn ask(&self, to: NodeId, step: &Step) -> Result<Outcome> {
        self.post(to, "/raft/ask", step).await
    }

    async fn post(&self, to: NodeId, path: &str, step: &Step) -> Result<Outcome> {
        let url = self.urls.read().expect("Lock poisoned").get(&to).cloned();
        let url = url.context("an unknown node")?;
        let request = self.client.post(format!("{url}{path}"));
        let request = request.timeout(TIMEOUT).body(postcard::to_stdvec(step)?);
        let response = request.send().await?.error_for_status()?.bytes().await?;
        postcard::from_bytes(&response).context("the outcome of a step")
    }
}

impl Peers for HttpPeers {
    async fn send(&self, to: NodeId, step: &Step) -> Outcome {
        let outcome = self.post(to, "/raft/step", step).await;
        outcome.unwrap_or_else(|e| Err(KvError::Other(format!("node {to}: {e:#}"))))
    }
}

/// Answers the body of a POST to `/raft/step`, with the `Local` of this node, or
/// to `/raft/ask`, with its `Router`. An error is one of the request.
pub async fn serve(local: &impl Steps, body: &[u8]) -> Result<Vec<u8>> {
    let step: Step = postcard::from_bytes(body).context("a step")?;
    Ok(postcard::to_stdvec(&local.run(step).await)?)
}
