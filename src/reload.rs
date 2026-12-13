// In-process reload signal (SIGHUP): listeners drop their backends so the
// next request respawns them from current configuration.
use tokio::sync::broadcast;

static TX: std::sync::OnceLock<broadcast::Sender<u32>> = std::sync::OnceLock::new();

pub fn subscribe() -> broadcast::Receiver<u32> {
    TX.get_or_init(|| broadcast::channel(4).0).subscribe()
}

pub fn trigger() {
    let _ = TX.get_or_init(|| broadcast::channel(4).0).send(1);
}
