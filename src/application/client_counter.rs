use tokio::sync::broadcast;
use tracing::warn;

#[derive(Debug, Clone)]
pub struct ClientsConnectedNumber(pub usize);

#[derive(Debug)]
pub(in crate::application) struct ClientCounter {
    counter: usize,
    stream: broadcast::Sender<ClientsConnectedNumber>,
}

impl ClientCounter {
    pub(in crate::application) fn new() -> Self {
        const CHANNEL_CAPACITY: usize = 10;
        let (stream, _) = broadcast::channel(CHANNEL_CAPACITY);
        Self { counter: 0, stream }
    }

    pub(in crate::application) fn stream(&self) -> broadcast::Receiver<ClientsConnectedNumber> {
        self.stream.subscribe()
    }

    pub(in crate::application) fn increment(&mut self) {
        self.counter += 1;
        self.send();
    }

    pub(in crate::application) fn decrement(&mut self) {
        assert!(
            self.counter > 0,
            "Trying to decrement ClientCounter which is 0"
        );
        self.counter -= 1;
        self.send();
    }

    fn send(&self) {
        if let Err(e) = self.stream.send(ClientsConnectedNumber(self.counter)) {
            warn!("error sending client counter value {e}");
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn read(stream: &mut broadcast::Receiver<ClientsConnectedNumber>) -> usize {
        tokio::time::timeout(Duration::from_secs(1), stream.recv())
            .await
            .unwrap()
            .unwrap()
            .0
    }

    #[tokio::test]
    async fn client_counter_sends_updates() {
        let mut c = ClientCounter::new();
        let mut stream = c.stream();

        c.increment();
        assert_eq!(read(&mut stream).await, 1);

        c.decrement();
        assert_eq!(read(&mut stream).await, 0);
    }

    #[tokio::test]
    async fn client_counter_survives_dropped_receiver() {
        let mut c = ClientCounter::new();
        let _ = c.stream();
        c.increment();
        c.decrement();
    }

    #[tokio::test]
    #[should_panic]
    async fn client_counter_panics_when_decrementing_zero() {
        let mut c = ClientCounter::new();
        let _stream = c.stream();
        c.decrement();
    }
}
