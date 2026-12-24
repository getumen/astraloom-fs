//! Steps between nodes over HTTP: POST `<url of the node>/raft/step`, with the
//! step in the body and its outcome in the response. The caller secures both
//! ends, as for the messages of the Raft groups (`HttpTransport`).

use super::*;

/// For the whole request. The step may be done although this has passed; the
/// router then sends it again.
const TIMEOUT: Duration = Duration::from_secs(10);

pub type Outcome = std::result::Result<Done, KvError>;

/// Of a node that was asked for a step.
#[derive(Serialize, Deserialize)]
struct Response {
    outcome: Outcome,
    /// If another one leads, where that one is reached: who asks may be the
    /// older of the two, and not know it.
    leader: Option<(NodeId, String)>,
}

pub struct HttpPeers {
    client: reqwest::Client,
    contacts: Arc<Contacts>,
}

impl HttpPeers {
    /// `client` authenticates both ends.
    pub fn new(client: reqwest::Client, contacts: Arc<Contacts>) -> Self {
        HttpPeers { client, contacts }
    }

    /// Has the node `to` do a step wherever it is to be done. For a node that
    /// does not know all the others yet.
    pub async fn ask(&self, to: NodeId, step: &Step) -> Result<Outcome> {
        self.post(to, "/raft/ask", step).await
    }

    async fn post(&self, to: NodeId, path: &str, step: &Step) -> Result<Outcome> {
        let url = self.contacts.url(to).context("an unknown node")?;
        let request = self.client.post(format!("{url}{path}"));
        let request = request.timeout(TIMEOUT).body(postcard::to_stdvec(step)?);
        let response = request.send().await?.error_for_status()?.bytes().await?;
        outcome(&self.contacts, &response)
    }
}

/// Reads what `serve` has answered.
pub fn outcome(contacts: &Contacts, response: &[u8]) -> Result<Outcome> {
    let response: Response = postcard::from_bytes(response).context("the outcome of a step")?;
    if let Some((leader, url)) = response.leader {
        contacts.learn(leader, &url);
    }
    Ok(response.outcome)
}

impl Peers for HttpPeers {
    async fn send(&self, to: NodeId, step: &Step) -> Outcome {
        let outcome = self.post(to, "/raft/step", step).await;
        outcome.unwrap_or_else(|e| Err(KvError::Other(format!("node {to}: {e:#}"))))
    }
}

/// Answers the body of a POST to `/raft/step`, with the `Local` of this node, or
/// to `/raft/ask`, with its `Router`. An error is one of the request.
pub async fn serve(steps: &impl Steps, contacts: &Contacts, body: &[u8]) -> Result<Vec<u8>> {
    let step: Step = postcard::from_bytes(body).context("a step")?;
    let outcome = steps.run(step).await;
    let leader = outcome.as_ref().err().and_then(leads);
    let leader = leader.and_then(|node| Some((node, contacts.url(node)?)));
    Ok(postcard::to_stdvec(&Response { outcome, leader })?)
}
