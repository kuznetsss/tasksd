use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct ClientsConnectedNumber(pub usize);

#[derive(Debug, Clone)]
pub(in crate::application) struct ClientCounter {
    stream: watch::Sender<ClientsConnectedNumber>,
}

impl ClientCounter {
    pub(in crate::application) fn new() -> Self {
        let (stream, _) = watch::channel(ClientsConnectedNumber(0));
        Self { stream }
    }

    pub(in crate::application) fn stream(&self) -> watch::Receiver<ClientsConnectedNumber> {
        self.stream.subscribe()
    }

    pub(in crate::application) fn increment(&self) {
        self.stream.send_modify(|v| {
            v.0 += 1;
        });
    }

    pub(in crate::application) fn decrement(&self) {
        self.stream.send_modify(|v| {
            assert!(v.0 > 0, "Trying to decrement ClientCounter which is 0");
            v.0 -= 1;
        });
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn read(stream: &mut watch::Receiver<ClientsConnectedNumber>) -> usize {
        tokio::time::timeout(Duration::from_secs(1), stream.changed())
            .await
            .unwrap()
            .unwrap();
        stream.borrow().0
    }

    #[tokio::test]
    async fn client_counter_sends_updates() {
        let c = ClientCounter::new();
        let mut stream = c.stream();

        c.increment();
        assert_eq!(read(&mut stream).await, 1);

        c.decrement();
        assert_eq!(read(&mut stream).await, 0);
    }

    #[tokio::test]
    async fn client_counter_survives_dropped_receiver() {
        let c = ClientCounter::new();
        let _ = c.stream();
        c.increment();
        c.decrement();
    }

    #[tokio::test]
    #[should_panic]
    async fn client_counter_panics_when_decrementing_zero() {
        let c = ClientCounter::new();
        let _stream = c.stream();
        c.decrement();
    }
}
