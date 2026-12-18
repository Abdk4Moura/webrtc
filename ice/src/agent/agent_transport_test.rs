use util::vnet::*;
use util::Conn;
use waitgroup::WaitGroup;

use super::agent_vnet_test::*;
use super::*;
use crate::agent::agent_transport::AgentConn;

pub(crate) async fn pipe(
    default_config0: Option<AgentConfig>,
    default_config1: Option<AgentConfig>,
) -> Result<(Arc<impl Conn>, Arc<impl Conn>, Arc<Agent>, Arc<Agent>)> {
    let (a_notifier, mut a_connected) = on_connected();
    let (b_notifier, mut b_connected) = on_connected();

    let mut cfg0 = default_config0.unwrap_or_default();
    cfg0.urls = vec![];
    cfg0.network_types = supported_network_types();

    let a_agent = Arc::new(Agent::new(cfg0).await?);
    a_agent.on_connection_state_change(a_notifier);

    let mut cfg1 = default_config1.unwrap_or_default();
    cfg1.urls = vec![];
    cfg1.network_types = supported_network_types();

    let b_agent = Arc::new(Agent::new(cfg1).await?);
    b_agent.on_connection_state_change(b_notifier);

    let (a_conn, b_conn) = connect_with_vnet(&a_agent, &b_agent).await?;

    // Ensure pair selected
    // Note: this assumes ConnectionStateConnected is thrown after selecting the final pair
    let _ = a_connected.recv().await;
    let _ = b_connected.recv().await;

    Ok((a_conn, b_conn, a_agent, b_agent))
}

#[tokio::test]
async fn test_remote_local_addr() -> Result<()> {
    // Agent0 is behind 1:1 NAT
    let nat_type0 = nat::NatType {
        mode: nat::NatMode::Nat1To1,
        ..Default::default()
    };
    // Agent1 is behind 1:1 NAT
    let nat_type1 = nat::NatType {
        mode: nat::NatMode::Nat1To1,
        ..Default::default()
    };

    let v = build_vnet(nat_type0, nat_type1).await?;

    let stun_server_url = Url {
        scheme: SchemeType::Stun,
        host: VNET_STUN_SERVER_IP.to_owned(),
        port: VNET_STUN_SERVER_PORT,
        proto: ProtoType::Udp,
        ..Default::default()
    };

    //"Disconnected Returns nil"
    {
        let disconnected_conn = AgentConn::new();
        let result = disconnected_conn.local_addr();
        assert!(result.is_err(), "Disconnected Returns nil");
    }

    //"Remote/Local Pair Match between Agents"
    {
        let (ca, cb) = pipe_with_vnet(
            &v,
            AgentTestConfig {
                urls: vec![stun_server_url.clone()],
                ..Default::default()
            },
            AgentTestConfig {
                urls: vec![stun_server_url],
                ..Default::default()
            },
        )
        .await?;

        let a_laddr = ca.local_addr()?;
        let b_laddr = cb.local_addr()?;

        // Assert addresses
        assert_eq!(a_laddr.ip().to_string(), VNET_LOCAL_IPA.to_string());
        assert_eq!(b_laddr.ip().to_string(), VNET_LOCAL_IPB.to_string());

        // Close
        //ca.close().await?;
        //cb.close().await?;
    }

    v.close().await?;

    Ok(())
}

#[tokio::test]
async fn test_conn_stats() -> Result<()> {
    let (ca, cb, _, _) = pipe(None, None).await?;
    let na = ca.send(&[0u8; 10]).await?;

    let wg = WaitGroup::new();

    let w = wg.worker();
    tokio::spawn(async move {
        let _d = w;

        let mut buf = vec![0u8; 10];
        let nb = cb.recv(&mut buf).await?;
        assert_eq!(nb, 10, "bytes received don't match");

        Result::<()>::Ok(())
    });

    wg.wait().await;

    assert_eq!(na, 10, "bytes sent don't match");

    Ok(())
}

#[tokio::test]
async fn test_send_without_selected_pair_never_uses_unvalidated_pair() -> Result<()> {
    use std::time::UNIX_EPOCH;

    use crate::candidate::candidate_base::CandidateBaseConfig;
    use crate::candidate::candidate_host::CandidateHostConfig;

    let a = Agent::new(AgentConfig::default()).await?;
    let host = |address: &str, port: u16| -> Result<Arc<dyn Candidate + Send + Sync>> {
        Ok(Arc::new(
            CandidateHostConfig {
                base_config: CandidateBaseConfig {
                    network: "udp".to_owned(),
                    address: address.to_owned(),
                    port,
                    component: 1,
                    ..Default::default()
                },
                ..Default::default()
            }
            .new_candidate_host()?,
        ))
    };
    let local = host("192.168.1.1", 19216)?;
    let remote = host("192.168.1.2", 19217)?;
    // A checklist pair that has not passed connectivity checks, as right after
    // an ICE restart cleared the selected pair.
    a.internal.add_pair(local.clone(), remote).await;
    assert!(a.internal.agent_conn.get_selected_pair().is_none());

    let n = a.internal.agent_conn.send(&[0x17, 0xfe, 0xfd, 0, 1]).await?;
    assert_eq!(n, 0, "a packet with no selected pair is dropped");
    assert_eq!(
        local.last_sent(),
        UNIX_EPOCH,
        "the unvalidated pair must not carry application data"
    );

    a.close().await?;
    Ok(())
}

/// Sends `msg` on `from` and reads it on `to` within two seconds.
async fn carries(from: &Arc<impl Conn>, to: &Arc<impl Conn>, msg: &[u8]) -> bool {
    if from.send(msg).await.unwrap_or(0) != msg.len() {
        return false;
    }
    let mut buf = vec![0u8; 1500];
    match tokio::time::timeout(Duration::from_secs(2), to.recv(&mut buf)).await {
        Ok(Ok(n)) => &buf[..n] == msg,
        r => {
                    false
        }
    }
}

/// An ICE restart keeps the pair it had carrying data both ways until the
/// restart selects a new one (make before break). A restart that dropped the
/// selected pair at once left the link carrying nothing for the whole
/// re-gathering and re-checking (seconds over a TURN relay reached by TCP),
/// and SCTP's retransmission timer backed off through that silence, so the
/// link stayed silent several times longer still: the TURN stream gates saw
/// 14 to 23 s without a byte after a browser's restartIce().
#[tokio::test]
async fn test_restart_keeps_the_selected_pair_carrying_data_until_a_new_one_is_selected() -> Result<()> {
    let (a_conn, b_conn, a_agent, b_agent) = pipe(None, None).await?;
    let before = a_agent.get_selected_candidate_pair().expect("a selected pair");

    // Both ends restart, as a renegotiation with new credentials does; the
    // new candidates are not gathered or exchanged yet.
    a_agent.restart("".to_owned(), "".to_owned()).await?;
    b_agent.restart("".to_owned(), "".to_owned()).await?;
    let (ufrag, pwd) = b_agent.get_local_user_credentials().await;
    a_agent.set_remote_credentials(ufrag, pwd).await?;
    let (ufrag, pwd) = a_agent.get_local_user_credentials().await;
    b_agent.set_remote_credentials(ufrag, pwd).await?;
    assert!(a_agent.get_selected_candidate_pair().is_none(), "the restart is still converging");

    assert!(carries(&a_conn, &b_conn, b"a to b while restarting").await, "a to b went silent during the restart");
    assert!(carries(&b_conn, &a_conn, b"b to a while restarting").await, "b to a went silent during the restart");

    // A second restart before the first converged keeps the same pair.
    a_agent.restart("".to_owned(), "".to_owned()).await?;
    let (ufrag, pwd) = a_agent.get_local_user_credentials().await;
    b_agent.set_remote_credentials(ufrag, pwd).await?;
    let (ufrag, pwd) = b_agent.get_local_user_credentials().await;
    a_agent.set_remote_credentials(ufrag, pwd).await?;
    assert!(carries(&a_conn, &b_conn, b"a to b, second restart").await, "a second restart dropped the pair");

    // The restart converges on a new pair, and the old one retires.
    let (a_notifier, mut a_connected) = on_connected();
    a_agent.on_connection_state_change(a_notifier);
    let (b_notifier, mut b_connected) = on_connected();
    b_agent.on_connection_state_change(b_notifier);
    gather_and_exchange_candidates(&a_agent, &b_agent).await?;
    let _ = a_connected.recv().await;
    let _ = b_connected.recv().await;
    let after = a_agent.get_selected_candidate_pair().expect("a new selected pair");
    assert!(!after.local.equal(&*before.local), "the restart selected a pair on its new candidates");
    assert!(carries(&a_conn, &b_conn, b"a to b after the restart").await);
    assert!(carries(&b_conn, &a_conn, b"b to a after the restart").await);

    a_agent.close().await?;
    b_agent.close().await?;
    Ok(())
}

/// The pair kept through a restart retires (its candidates close) once the
/// restart selects a new pair, and a failed or closed agent releases it too.
#[tokio::test]
async fn test_restart_previous_pair_retires_when_a_new_pair_is_selected() -> Result<()> {
    let (_a_conn, _b_conn, a_agent, b_agent) = pipe(None, None).await?;
    let before = a_agent.get_selected_candidate_pair().expect("a selected pair");

    a_agent.restart("".to_owned(), "".to_owned()).await?;
    b_agent.restart("".to_owned(), "".to_owned()).await?;
    assert!(a_agent.internal.agent_conn.previous_pair.load().is_some(), "the old pair serves the restart");
    let (ufrag, pwd) = b_agent.get_local_user_credentials().await;
    a_agent.set_remote_credentials(ufrag, pwd).await?;
    let (ufrag, pwd) = a_agent.get_local_user_credentials().await;
    b_agent.set_remote_credentials(ufrag, pwd).await?;

    let (a_notifier, mut a_connected) = on_connected();
    a_agent.on_connection_state_change(a_notifier);
    let (b_notifier, mut b_connected) = on_connected();
    b_agent.on_connection_state_change(b_notifier);
    gather_and_exchange_candidates(&a_agent, &b_agent).await?;
    let _ = a_connected.recv().await;
    let _ = b_connected.recv().await;

    assert!(a_agent.internal.agent_conn.previous_pair.load().is_none(), "the old pair retired");
    assert!(b_agent.internal.agent_conn.previous_pair.load().is_none(), "the old pair retired");
    // Its candidate closed: a second close reports it already was.
    let mut closed = false;
    for _ in 0..50 {
        if before.local.close().await.is_err() {
            closed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(closed, "the old pair's local candidate was closed");

    a_agent.close().await?;
    b_agent.close().await?;
    Ok(())
}

/// The two ends' selected pairs need not be the same pair: a browser may
/// send from its host candidate to our relay while we send from our relay to
/// its relay. Through a restart, packets from any remote candidate of the old
/// generation on any of its local candidates are still accepted, and data
/// follows the pair the peer sends on. Keeping only our own selected pair
/// dropped everything such a peer sent until the restart converged.
#[tokio::test]
async fn test_restart_accepts_the_whole_old_generation_and_follows_the_peer() -> Result<()> {
    use crate::candidate::candidate_base::CandidateBaseConfig;
    use crate::candidate::candidate_host::CandidateHostConfig;

    let (_a_conn, _b_conn, a_agent, b_agent) = pipe(None, None).await?;
    let selected = a_agent.get_selected_candidate_pair().expect("a selected pair");

    // Another remote candidate of the same generation, as the address a peer
    // whose own selected pair differs from ours sends from.
    let other: Arc<dyn Candidate + Send + Sync> = Arc::new(
        CandidateHostConfig {
            base_config: CandidateBaseConfig {
                network: "udp".to_owned(),
                address: selected.remote.address(),
                port: 9,
                component: 1,
                ..Default::default()
            },
            ..Default::default()
        }
        .new_candidate_host()?,
    );
    a_agent.internal.add_remote_candidate(&other).await;
    assert!(a_agent.internal.validate_non_stun_traffic(&selected.local, other.addr()).await);

    a_agent.restart("".to_owned(), "".to_owned()).await?;
    b_agent.restart("".to_owned(), "".to_owned()).await?;

    assert!(
        a_agent.internal.validate_non_stun_traffic(&selected.local, selected.remote.addr()).await,
        "the selected pair's peer is heard through the restart"
    );
    assert!(
        a_agent.internal.validate_non_stun_traffic(&selected.local, other.addr()).await,
        "a packet from another remote of the old generation is accepted through the restart"
    );
    let follows = a_agent.internal.agent_conn.previous_pair.load_full().expect("a pair serves the restart");
    assert_eq!(follows.remote.addr(), other.addr(), "data follows the pair the peer sends on");
    assert!(
        !a_agent
            .internal
            .validate_non_stun_traffic(&selected.local, std::net::SocketAddr::new(other.addr().ip(), 7))
            .await,
        "an address that was never a remote candidate is not"
    );

    a_agent.close().await?;
    b_agent.close().await?;
    Ok(())
}
