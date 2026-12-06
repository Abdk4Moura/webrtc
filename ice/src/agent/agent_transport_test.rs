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

    a.internal.agent_conn.send(&[0x17, 0xfe, 0xfd, 0, 1]).await?;
    assert_eq!(
        local.last_sent(),
        UNIX_EPOCH,
        "the unvalidated pair must not carry application data"
    );

    a.close().await?;
    Ok(())
}

async fn queue_test_pair(a: &Agent) -> Result<(Arc<dyn Candidate + Send + Sync>, Arc<dyn Candidate + Send + Sync>)> {
    use crate::candidate::candidate_base::CandidateBaseConfig;
    use crate::candidate::candidate_host::CandidateHostConfig;
    let _ = a;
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
    Ok((host("192.168.1.1", 19216)?, host("192.168.1.2", 19217)?))
}

/// While no pair is selected (an ICE restart re-converging) a packet is not
/// lost: the caller sees it accepted, nothing goes out, and it leaves on the
/// pair once one is selected.
#[tokio::test]
async fn test_packets_without_a_selected_pair_are_sent_on_selection() -> Result<()> {
    use std::time::UNIX_EPOCH;

    use crate::candidate::CandidatePair;

    let a = Agent::new(AgentConfig::default()).await?;
    let (local, remote) = queue_test_pair(&a).await?;
    let conn = &a.internal.agent_conn;
    for i in 0..3u8 {
        let n = conn.send(&[0x17, 0xfe, 0xfd, 0, i]).await?;
        assert_eq!(n, 5, "a packet sent with no selected pair is accepted whole, not dropped");
    }
    assert_eq!(local.last_sent(), UNIX_EPOCH, "nothing is sent before a pair is selected");

    let pair = Arc::new(CandidatePair::new(local.clone(), remote, true));
    a.internal.set_selected_pair(Some(pair)).await;
    assert_ne!(local.last_sent(), UNIX_EPOCH, "the held packets leave on the selected pair");

    a.close().await?;
    Ok(())
}

/// The hold is bounded: past the cap the oldest packet is dropped, and counted.
#[tokio::test]
async fn test_the_unselected_queue_is_bounded() -> Result<()> {
    use super::agent_transport::PENDING_MAX_PACKETS;

    let a = Agent::new(AgentConfig::default()).await?;
    let conn = &a.internal.agent_conn;
    for i in 0..(PENDING_MAX_PACKETS + 5) {
        conn.send(&[0x17, 0xfe, 0xfd, 1, (i % 251) as u8]).await?;
    }
    assert_eq!(conn.pending.lock().unwrap().len(), PENDING_MAX_PACKETS);
    assert_eq!(conn.pending_dropped.load(std::sync::atomic::Ordering::SeqCst), 5);
    // The oldest went first: the queue now starts at packet 5.
    assert_eq!(conn.pending.lock().unwrap().front().unwrap()[4], 5);

    a.close().await?;
    Ok(())
}

/// Before nomination a pair that passed its connectivity check may carry data
/// (and an unvalidated one never does): queued packets go first, in order.
#[tokio::test]
async fn test_a_succeeded_pair_carries_data_before_selection() -> Result<()> {
    use std::time::UNIX_EPOCH;

    use crate::candidate::CandidatePairState;

    let a = Agent::new(AgentConfig::default()).await?;
    let (local, remote) = queue_test_pair(&a).await?;
    let conn = &a.internal.agent_conn;
    a.internal.add_pair(local.clone(), remote.clone()).await;
    conn.send(&[0x17, 0xfe, 0xfd, 0, 0]).await?;
    assert_eq!(local.last_sent(), UNIX_EPOCH, "a waiting pair carries nothing");
    assert_eq!(conn.pending.lock().unwrap().len(), 1);

    let p = a.internal.find_pair(&local, &remote).await.expect("pair");
    p.state.store(CandidatePairState::Succeeded as u8, std::sync::atomic::Ordering::SeqCst);
    conn.send(&[0x17, 0xfe, 0xfd, 0, 1]).await?;
    assert_ne!(local.last_sent(), UNIX_EPOCH, "the succeeded pair carries data");
    assert!(conn.pending.lock().unwrap().is_empty(), "queued packets went first");

    a.close().await?;
    Ok(())
}
