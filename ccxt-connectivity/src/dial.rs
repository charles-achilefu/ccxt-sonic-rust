use crate::{
    cache::AddressCandidate,
    config::HappyEyeballsConfig,
    error::{ConnectError, FailureClass},
};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{net::TcpStream, sync::Semaphore, task::JoinSet, time::Instant};

#[derive(Debug)]
pub struct TcpConnection {
    pub stream: TcpStream,
    pub candidate: AddressCandidate,
    pub elapsed: Duration,
}

/// RFC-8305-style staggered dual-stack race. Cached ranking is retained within each family while
/// families are interleaved. Losing tasks are aborted as soon as one TCP connection succeeds.
pub async fn dial_direct(
    candidates: Vec<AddressCandidate>,
    happy_eyeballs: &HappyEyeballsConfig,
    connect_timeout: Duration,
    reconnect: bool,
) -> Result<TcpConnection, ConnectError> {
    if candidates.is_empty() {
        return Err(ConnectError::new(
            FailureClass::CacheMiss,
            "no address candidates available",
        ));
    }

    let ordered = interleave_families(candidates, happy_eyeballs.prefer_last_successful_family);
    let stagger = Duration::from_millis(if reconnect {
        happy_eyeballs.reconnect_stagger_ms
    } else {
        happy_eyeballs.cold_stagger_ms
    });
    let semaphore = Arc::new(Semaphore::new(happy_eyeballs.max_parallel_attempts));
    let mut tasks = JoinSet::new();

    for (index, candidate) in ordered.into_iter().enumerate() {
        let semaphore = Arc::clone(&semaphore);
        tasks.spawn(async move {
            if index > 0 {
                let multiplier = u32::try_from(index).unwrap_or(u32::MAX);
                tokio::time::sleep(stagger.saturating_mul(multiplier)).await;
            }
            let _permit = semaphore
                .acquire_owned()
                .await
                .map_err(|_| ConnectError::new(FailureClass::Cancelled, "dial semaphore closed"))?;
            let started = Instant::now();
            match tokio::time::timeout(connect_timeout, TcpStream::connect(candidate.socket_addr))
                .await
            {
                Ok(Ok(stream)) => {
                    stream
                        .set_nodelay(true)
                        .map_err(|error| ConnectError::from_io(&error, false))?;
                    Ok(TcpConnection {
                        stream,
                        candidate,
                        elapsed: started.elapsed(),
                    })
                }
                Ok(Err(error)) => Err(ConnectError::from_io(&error, false)),
                Err(_) => Err(ConnectError::new(
                    FailureClass::TcpTimeout,
                    format!("TCP timeout connecting to {}", candidate.socket_addr),
                )),
            }
        });
    }

    let mut last_error = None;
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(connection)) => {
                tasks.abort_all();
                return Ok(connection);
            }
            Ok(Err(error)) => last_error = Some(error),
            Err(join_error) if join_error.is_cancelled() => {}
            Err(join_error) => {
                last_error = Some(ConnectError::new(
                    FailureClass::Internal,
                    format!("dial task failed: {join_error}"),
                ));
            }
        }
    }

    Err(last_error.unwrap_or_else(|| {
        ConnectError::new(FailureClass::NetworkUnreachable, "all TCP attempts failed")
    }))
}

fn interleave_families(
    candidates: Vec<AddressCandidate>,
    prefer_last_successful_family: bool,
) -> Vec<AddressCandidate> {
    let preferred_v6 = prefer_last_successful_family
        && candidates
            .first()
            .is_some_and(|candidate| candidate.socket_addr.is_ipv6());
    let mut v4 = candidates
        .iter()
        .filter(|candidate| candidate.socket_addr.is_ipv4())
        .cloned()
        .collect::<VecDeque<_>>();
    let mut v6 = candidates
        .into_iter()
        .filter(|candidate| candidate.socket_addr.is_ipv6())
        .collect::<VecDeque<_>>();
    let mut output = Vec::with_capacity(v4.len() + v6.len());
    let mut take_v6 = if v4.is_empty() {
        true
    } else if v6.is_empty() {
        false
    } else {
        preferred_v6
    };

    while !v4.is_empty() || !v6.is_empty() {
        let candidate = if take_v6 {
            v6.pop_front().or_else(|| v4.pop_front())
        } else {
            v4.pop_front().or_else(|| v6.pop_front())
        };
        if let Some(candidate) = candidate {
            output.push(candidate);
        }
        take_v6 = !take_v6;
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cache::CacheFreshness, resolver::ResolutionSource};
    use std::net::SocketAddr;

    fn candidate(address: &str, score: f64) -> AddressCandidate {
        AddressCandidate {
            socket_addr: address.parse::<SocketAddr>().expect("address"),
            source: ResolutionSource::System,
            freshness: CacheFreshness::Fresh,
            score,
            last_protocol_success_ms: None,
        }
    }

    #[test]
    fn interleaves_address_families() {
        let output = interleave_families(
            vec![
                candidate("[2001:db8::1]:443", 100.0),
                candidate("192.0.2.1:443", 90.0),
                candidate("[2001:db8::2]:443", 80.0),
                candidate("192.0.2.2:443", 70.0),
            ],
            true,
        );
        assert!(output[0].socket_addr.is_ipv6());
        assert!(output[1].socket_addr.is_ipv4());
        assert!(output[2].socket_addr.is_ipv6());
        assert!(output[3].socket_addr.is_ipv4());
    }
}
