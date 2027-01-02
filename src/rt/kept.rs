//! A pod as the API last gave it. All of it is looked at while it starts, and next to nothing once
//! it runs: its text alone is kept from then on, a tenth of what is made of it, and read again by
//! who asks.
use super::*;

pub(super) struct Kept {
    pub uid: String,
    /// It ended, or was over when it came: nothing is left to do for it.
    pub over: AtomicBool,
    held: Mutex<Held>,
}

enum Held {
    Whole(Arc<Value>),
    Text(Box<[u8]>),
}

impl Kept {
    pub fn new(pod: Value) -> Arc<Kept> {
        Arc::new(Kept { uid: s(&pod["metadata"]["uid"]).to_string(), over: AtomicBool::new(false), held: Mutex::new(Held::Whole(Arc::new(pod))) })
    }

    pub fn read(&self) -> Arc<Value> {
        match &*lock(&self.held) {
            Held::Whole(pod) => pod.clone(),
            Held::Text(text) => Arc::new(serde_json::from_slice(text).expect("a pod's own text")),
        }
    }

    /// Nothing happens to it any more: who reads it does so now and then.
    pub fn rest(&self) {
        let mut held = lock(&self.held);
        if let Held::Whole(pod) = &*held {
            if let Ok(text) = serde_json::to_vec(&**pod) {
                // A copy, of its size: the one written into grew by doubling.
                *held = Held::Text(text.as_slice().into());
            }
        }
    }
}
